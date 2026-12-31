// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// raftTrio is a three-replica raft cluster's addresses and node identities.
// A raft backup is a shard snapshot, and a snapshot carries its membership:
// the restore (service.NewHostShardSnapshotProvider's RestoreShard, which
// imports without a replacement membership) lands on replicas at the
// addresses and identities the source had. start brings up the trio's hosts
// on fresh data directories, so a second start, after the first trio is
// closed, is a fresh cluster the backup restores onto.
type raftTrio struct {
	caPEM      []byte
	certs      []*qrdbdharness.KeyPair
	addrs      []string
	identities map[uint64]string
}

// newRaftTrio issues the trio's node certificates and reserves its ports,
// as raftharness.NewCluster does.
func newRaftTrio(t *testing.T) *raftTrio {
	t.Helper()
	pki := t.TempDir()
	ca, err := qrdbdharness.NewCA(pki)
	if err != nil {
		t.Fatalf("NewCA: %v", err)
	}
	caPEM, err := os.ReadFile(ca.CertPath)
	if err != nil {
		t.Fatalf("read CA: %v", err)
	}
	ports, err := qrdbdharness.ReserveUDPPorts(3)
	if err != nil {
		t.Fatalf("ReserveUDPPorts: %v", err)
	}
	r := &raftTrio{caPEM: caPEM, identities: map[uint64]string{}}
	for i := range 3 {
		name := "node-" + strconv.Itoa(i+1)
		kp, err := ca.Issue(filepath.Join(pki, name), qrdbdharness.WithSubject(name, "raft"), qrdbdharness.WithServerAuth())
		if err != nil {
			t.Fatalf("Issue: %v", err)
		}
		r.certs = append(r.certs, kp)
		r.addrs = append(r.addrs, "127.0.0.1:"+strconv.Itoa(ports[i]))
		if r.identities[uint64(i+1)], err = cluster.MemberIdentityFromPEM(kp.CertPEM); err != nil {
			t.Fatalf("MemberIdentityFromPEM: %v", err)
		}
	}
	return r
}

// members is the trio's replica-to-address map.
func (r *raftTrio) members() map[uint64]string {
	m := make(map[uint64]string, len(r.addrs))
	for i, a := range r.addrs {
		m[uint64(i+1)] = a
	}
	return m
}

// raftTrioHosts is one running incarnation of a raftTrio.
type raftTrioHosts struct {
	hosts []*quicraft.Host
	// gates is each host's cluster feature gate, the one a node composes
	// over a host with a transport (raftbackend.NewFeatureGate), with
	// prefix compaction activated as the cluster records it.
	gates  []*featuregate.Gate
	closes []func()
	once   sync.Once
}

// prefixCompactionActivated is an ActivationKV whose cluster has activated
// prefix compaction and nothing else.
type prefixCompactionActivated struct{}

func (prefixCompactionActivated) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, nil
}

func (prefixCompactionActivated) ListAll(context.Context, string) ([]string, error) {
	return []string{featuregate.ActivationPrefix + string(featuregate.PrefixCompaction)}, nil
}

func (k prefixCompactionActivated) ListStale(ctx context.Context, prefix string) ([]string, error) {
	return k.ListAll(ctx, prefix)
}

func (prefixCompactionActivated) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, nil
}

func (prefixCompactionActivated) Get(context.Context, string) ([]byte, error) {
	return nil, nil
}

func (prefixCompactionActivated) Delete(context.Context, string) error {
	return nil
}

// activatedGate returns host's feature gate, keeping its activation ledger
// under dataDir, with prefix compaction activated cluster-wide: every
// member of the trio runs this binary.
func activatedGate(t *testing.T, host *quicraft.Host, replicaID uint64, dataDir string) *featuregate.Gate {
	t.Helper()
	gate, err := raftbackend.NewFeatureGate(host, replicaID, shard.ShardKV, dataDir, nil)
	if err != nil || gate == nil {
		t.Fatalf("NewFeatureGate(%d) = %v, %v; want a gate over a host with a transport", replicaID, gate, err)
	}
	if err := gate.CheckActivated(context.Background(), prefixCompactionActivated{}); err != nil {
		t.Fatalf("CheckActivated(%d): %v", replicaID, err)
	}
	return gate
}

// start starts the trio's three hosts on fresh data directories with the
// system shard (a memory state machine, as raftharness), and returns once
// every host reads the system shard's membership.
func (r *raftTrio) start(t *testing.T) *raftTrioHosts {
	t.Helper()
	createFn, err := statemachine.ResolveTyped("memory", "")
	if err != nil {
		t.Fatalf("ResolveTyped(memory): %v", err)
	}
	h := &raftTrioHosts{}
	t.Cleanup(h.close)
	for i := range 3 {
		dir := t.TempDir()
		cfg := quicraftconfig.HostConfig{
			WALDir:        filepath.Join(dir, "wal"),
			NodeHostDir:   filepath.Join(dir, "nodehost"),
			RaftAddress:   r.addrs[i],
			ListenAddress: r.addrs[i],
			DeploymentID:  1,
		}
		cfg.TransportConfig.MTLSConfig = &quicraftconfig.MTLSConfig{CACert: r.caPEM, Cert: r.certs[i].CertPEM, Key: r.certs[i].KeyPEM}
		host, err := quicraft.NewHost(cfg, quicraft.WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost %d: %v", i+1, err)
		}
		h.hosts = append(h.hosts, host)
		h.closes = append(h.closes, func() { _ = host.Close() })
		h.gates = append(h.gates, activatedGate(t, host, uint64(i+1), dir))
		if err := host.StartShard(r.members(), false, createFn, quicraftconfig.Config{
			ShardID: shard.ShardKV, ReplicaID: uint64(i + 1), MemberIdentities: r.identities,
		}); err != nil {
			t.Fatalf("StartShard(system) %d: %v", i+1, err)
		}
	}
	(&raftharness.Cluster{}).WaitReadable(t, shard.ShardKV, h.hosts...)
	return h
}

// onClose runs fn before the hosts close: the factories and shards on them.
func (h *raftTrioHosts) onClose(fn func()) {
	h.closes = append([]func(){fn}, h.closes...)
}

// close closes everything on the trio and its hosts, freeing their
// addresses for the next incarnation.
func (h *raftTrioHosts) close() {
	h.once.Do(func() {
		for _, c := range h.closes {
			c()
		}
	})
}

// eachConcurrently runs fn for every replica at once: a founding or a
// restart waits for a leader, which needs a quorum of them.
func eachConcurrently(n int, fn func(i int) error) error {
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = fn(i)
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// onAnyReplica runs op on each replica's services in turn until one
// succeeds (the leader, or a replica once it serves), within
// raftharness.Bound.
func onAnyReplica[S any](t *testing.T, what string, svcs []S, op func(S) error) {
	t.Helper()
	deadline := time.Now().Add(raftharness.Bound)
	for {
		var lastErr error
		for _, s := range svcs {
			if lastErr = op(s); lastErr == nil {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: no replica succeeded: %v", what, lastErr)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// raftVolumeTenant is a volume tenant's dedicated database shard, founded
// on the trio's three replicas through RaftBackendFactory, the raft tenant
// host.
type raftVolumeTenant struct {
	hosts     *raftTrioHosts
	factories []*RaftBackendFactory
	svcs      []*DatabaseServices
	shardID   uint64
	tenantID  string
	db        string
}

// foundRaftVolumeTenant registers tenantID as a volume tenant on each
// replica's own barrier registry and founds its database db as shardID on
// the three replicas together.
func foundRaftVolumeTenant(t *testing.T, trio *raftTrio, hosts *raftTrioHosts, tenantID, db string, shardID uint64) *raftVolumeTenant {
	t.Helper()
	p := &placement.Placement{TenantID: tenantID, Database: db, ShardID: shardID}
	for i, addr := range trio.addrs {
		p.Replicas = append(p.Replicas, placement.Replica{ReplicaID: uint64(i + 1), NodeID: addr, RaftAddr: addr})
	}
	vt := &raftVolumeTenant{hosts: hosts, shardID: shardID, tenantID: tenantID, db: db}
	for i, host := range hosts.hosts {
		reg := newVolumePooledRegistry(t)
		dataRoot, _ := registerVolumeTenant(t, reg, tenantID)
		src := newFakeRaftInfoSource()
		src.add(tenantID, db, shardID, dataRoot)
		src.placements = map[raftShardKey]*placement.Placement{{tenantID: tenantID, database: db}: p}
		f := NewRaftBackendFactory(host, uint64(i+1), trio.addrs[i], reg, src, volTestLogger(), WithFeatureGate(hosts.gates[i]))
		vt.factories = append(vt.factories, f)
		hosts.onClose(func() { _ = f.CloseAll() })
	}
	vt.svcs = make([]*DatabaseServices, len(vt.factories))
	if err := eachConcurrently(len(vt.factories), func(i int) error {
		var err error
		vt.svcs[i], err = vt.factories[i].Services(context.Background(), tenantID, db)
		return err
	}); err != nil {
		t.Fatalf("Services on the founders: %v", err)
	}
	return vt
}

// restore installs a shard backup onto every replica the way the offline
// raft restore does, through each host's shard snapshot provider, with the
// factory stopping and restarting its shard around the import; the shard
// is restarted on the three replicas together.
func (vt *raftVolumeTenant) restore(t *testing.T, data []byte) {
	t.Helper()
	ctx := context.Background()
	for i, f := range vt.factories {
		if err := f.StopForRestore(vt.shardID); err != nil {
			t.Fatalf("StopForRestore on replica %d: %v", i+1, err)
		}
	}
	for i, host := range vt.hosts.hosts {
		if err := service.NewHostShardSnapshotProvider(raftbackend.New(host)).RestoreShard(ctx, vt.shardID, data); err != nil {
			t.Fatalf("RestoreShard on replica %d: %v", i+1, err)
		}
	}
	if err := eachConcurrently(len(vt.factories), func(i int) error {
		return vt.factories[i].RestartAfterRestore(ctx, vt.shardID)
	}); err != nil {
		t.Fatalf("RestartAfterRestore: %v", err)
	}
	for i, f := range vt.factories {
		s, err := f.Services(ctx, vt.tenantID, vt.db)
		if err != nil {
			t.Fatalf("Services on replica %d after the restore: %v", i+1, err)
		}
		vt.svcs[i] = s
	}
}

// raftSharedStore is a three-replica MVCC shard on the trio holding a
// barrier tenant's records under its namespace prefixes, as a raft node's
// shared state machine does: the same MVCC state machine, each replica with
// its own lessor, served by the same data-plane service set.
type raftSharedStore struct {
	trio    *raftTrio
	hosts   *raftTrioHosts
	shardID uint64
	lessors []*lease.Lessor
	svcs    []*DatabaseServices
}

// startRaftSharedStore starts shardID on the trio's three replicas.
func startRaftSharedStore(t *testing.T, trio *raftTrio, hosts *raftTrioHosts, shardID uint64) *raftSharedStore {
	t.Helper()
	s := &raftSharedStore{trio: trio, hosts: hosts, shardID: shardID}
	s.start(t)
	for _, host := range hosts.hosts {
		hosts.onClose(func() { _ = host.StopShard(shardID) })
	}
	return s
}

// start (re)starts the shard on every replica with a fresh lessor and
// binds each replica's services.
func (s *raftSharedStore) start(t *testing.T) {
	t.Helper()
	s.lessors = make([]*lease.Lessor, len(s.hosts.hosts))
	s.svcs = make([]*DatabaseServices, len(s.hosts.hosts))
	if err := eachConcurrently(len(s.hosts.hosts), func(i int) error {
		host := s.hosts.hosts[i]
		lr := lease.NewLessor()
		hub := watch.NewHub()
		createFn := store.NewMVCCCreateFuncWith(nil, store.WithLessor(lr), store.WithLogs(), store.WithWatchHub(hub))
		if err := host.StartShard(s.trio.members(), false, createFn, quicraftconfig.Config{
			ShardID: s.shardID, ReplicaID: uint64(i + 1), MemberIdentities: s.trio.identities,
		}); err != nil {
			return err
		}
		s.lessors[i] = lr
		s.svcs[i] = buildDataPlaneServices(raftbackend.New(host, raftbackend.WithFeatureGate(s.hosts.gates[i])), s.shardID, hub,
			qrdbconfig.ImportSessionConfig{}, qrdbconfig.IndexConfig{}, qrdbconfig.TimeSeriesConfig{})
		return nil
	}); err != nil {
		t.Fatalf("StartShard(%d): %v", s.shardID, err)
	}
	(&raftharness.Cluster{}).WaitReadable(t, s.shardID, s.hosts.hosts...)
}

// restore installs a shard backup onto every replica as the offline raft
// restore does: stop the shard, import through the host's shard snapshot
// provider, start it again.
func (s *raftSharedStore) restore(t *testing.T, data []byte) {
	t.Helper()
	ctx := context.Background()
	for i, host := range s.hosts.hosts {
		if err := host.StopShard(s.shardID); err != nil {
			t.Fatalf("StopShard on replica %d: %v", i+1, err)
		}
	}
	for i, host := range s.hosts.hosts {
		if err := service.NewHostShardSnapshotProvider(raftbackend.New(host)).RestoreShard(ctx, s.shardID, data); err != nil {
			t.Fatalf("RestoreShard on replica %d: %v", i+1, err)
		}
	}
	s.start(t)
}

// snapshotShard captures shardID from replica 1 through the raft backup's
// shard snapshot provider, once a linearizable read shows that replica 1 has
// applied every write acknowledged so far, through whichever replica.
func snapshotShard(t *testing.T, hosts *raftTrioHosts, shardID uint64) []byte {
	t.Helper()
	(&raftharness.Cluster{}).WaitReadable(t, shardID, hosts.hosts[0])
	data, err := service.NewHostShardSnapshotProvider(raftbackend.New(hosts.hosts[0])).SnapshotShard(context.Background(), shardID)
	if err != nil {
		t.Fatalf("SnapshotShard(%d): %v", shardID, err)
	}
	return data
}
