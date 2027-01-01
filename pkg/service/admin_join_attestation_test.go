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

package service

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// joinNode is one host of the rejoin fixture: a data directory and the
// address and certificate it serves Raft with, reopenable across closes.
type joinNode struct {
	dir      string
	addr     string
	caPEM    []byte
	cert     *qrdbdharness.KeyPair
	identity string
	host     *quicraft.Host
}

func (n *joinNode) open(t *testing.T) *quicraft.Host {
	t.Helper()
	cfg := quicraftconfig.HostConfig{
		WALDir:        filepath.Join(n.dir, "wal"),
		NodeHostDir:   filepath.Join(n.dir, "nodehost"),
		RaftAddress:   n.addr,
		ListenAddress: n.addr,
		DeploymentID:  1,
	}
	cfg.TransportConfig.MTLSConfig = &quicraftconfig.MTLSConfig{CACert: n.caPEM, Cert: n.cert.CertPEM, Key: n.cert.KeyPEM}
	h, err := quicraft.NewHost(cfg, quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost(%s): %v", n.addr, err)
	}
	n.host = h
	t.Cleanup(func() { n.close() })
	return h
}

func (n *joinNode) close() {
	if n.host != nil {
		_ = n.host.Close()
		n.host = nil
	}
}

type joinFixture struct {
	nodes      []*joinNode
	identities map[uint64]string
	createFn   sm.CreateFunc
	gate       *cluster.JoinAttestationGate
	// ledger is the join ledger of the leader's AdminService.
	ledger *clusterenroll.MemberLedger
	// reissue gives node i a new key and certificate from the CA: the
	// fresh identity an ephemeral replica rejoins with.
	reissue func(t *testing.T, n *joinNode)
}

// newJoinFixture starts a three-voter system group on nodes 1-3 and prepares
// a fourth node, not yet a member, with a certificate from the same CA.
func newJoinFixture(t *testing.T) *joinFixture {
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
	const total = 4
	ports, err := qrdbdharness.ReserveUDPPorts(total)
	if err != nil {
		t.Fatalf("ReserveUDPPorts: %v", err)
	}
	createFn, err := statemachine.ResolveTyped("memory", "")
	if err != nil {
		t.Fatalf("ResolveTyped(memory): %v", err)
	}
	f := &joinFixture{
		identities: map[uint64]string{}, createFn: createFn,
		ledger: clusterenroll.NewMemberLedger(kvstore.NewMemoryKVStore(), "test.cluster"),
	}
	issued := 0
	f.reissue = func(t *testing.T, n *joinNode) {
		t.Helper()
		issued++
		name := "node-" + strconv.Itoa(issued)
		kp, err := ca.Issue(filepath.Join(pki, name), qrdbdharness.WithSubject(name, "raft"), qrdbdharness.WithServerAuth())
		if err != nil {
			t.Fatalf("Issue: %v", err)
		}
		id, err := cluster.MemberIdentityFromPEM(kp.CertPEM)
		if err != nil {
			t.Fatalf("MemberIdentityFromPEM: %v", err)
		}
		n.cert, n.identity = kp, id
	}
	for i := range total {
		n := &joinNode{dir: t.TempDir(), addr: "127.0.0.1:" + strconv.Itoa(ports[i]), caPEM: caPEM}
		f.reissue(t, n)
		f.nodes = append(f.nodes, n)
	}
	members := map[uint64]string{}
	founders := map[uint64]string{}
	for i := range 3 {
		members[uint64(i+1)] = f.nodes[i].addr
		founders[uint64(i+1)] = f.nodes[i].identity
		f.identities[uint64(i+1)] = f.nodes[i].identity
	}
	for i := range 3 {
		h := f.nodes[i].open(t)
		if err := h.StartShard(members, false, createFn, quicraftconfig.Config{
			ShardID: shard.ShardKV, ReplicaID: uint64(i + 1), MemberIdentities: founders,
		}); err != nil {
			t.Fatalf("StartShard(founder %d): %v", i+1, err)
		}
	}
	f.gate = mustJoinGate(t, cluster.JoinAttestationConfig{
		Verifier: cluster.JoinAttestationVerifierFunc(func(_ context.Context, _ uint64, att cluster.JoinAttestation) (auth.VerifiedAttestation, error) {
			if string(att.Evidence) != "quote:"+string(att.Nonce) {
				return auth.VerifiedAttestation{}, errors.New("evidence does not cover the nonce")
			}
			return auth.VerifiedAttestation{Level: auth.AttestationLevelHardware}, nil
		}),
	})
	return f
}

// leader returns the founder that leads the group, with an AdminService and
// a KVService over it, waiting for an election and a first write.
func (f *joinFixture) leader(t *testing.T) (*quicraft.Host, *AdminService, KVServicer) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		for i := range 3 {
			h := f.nodes[i].host
			id, known, err := h.LeaderID(shard.ShardKV)
			if err != nil || !known || id != uint64(i+1) {
				continue
			}
			adapter := raftbackend.New(h)
			admin, ok := NewAdminService(adapter, WithJoinAttestation(f.gate)).(*AdminService)
			if !ok {
				t.Fatal("NewAdminService did not return *AdminService")
			}
			BindMemberLedger(admin, f.ledger)
			kv := NewKVService(adapter, shard.ShardKV)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = kv.Put(ctx, "ready", []byte("1"))
			cancel()
			if err == nil {
				return h, admin, kv
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("no founder became a writable leader")
	return nil, nil, nil
}

// attest has replicaID attest over a fresh nonce from admin.
func (f *joinFixture) attest(t *testing.T, admin *AdminService, replicaID uint64, n *joinNode) *cluster.JoinAttestation {
	t.Helper()
	nonce, err := admin.IssueJoinNonce(shard.ShardKV, replicaID)
	if err != nil {
		t.Fatalf("IssueJoinNonce(%d): %v", replicaID, err)
	}
	return &cluster.JoinAttestation{
		ReplicaID: replicaID, Identity: n.identity, RaftAddr: n.addr,
		Nonce: nonce, IssuedAt: time.Now(), Evidence: []byte("quote:" + string(nonce)),
	}
}

// waitSameState waits until h's state machine for the group hashes as the
// leader's does, and returns that hash.
func waitSameState(t *testing.T, leader, h *quicraft.Host) uint64 {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var lastLeader, lastLocal uint64
	for time.Now().Before(deadline) {
		lh, _, lok, lerr := leader.StateMachineHash(shard.ShardKV)
		hh, _, hok, herr := h.StateMachineHash(shard.ShardKV)
		if lerr == nil && herr == nil && lok && hok {
			if lh == hh {
				return hh
			}
			lastLeader, lastLocal = lh, hh
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("replica state hash %x never matched the leader's %x", lastLocal, lastLeader)
	return 0
}

func isMember(t *testing.T, h *quicraft.Host, replicaID uint64) bool {
	t.Helper()
	m, err := h.SyncGetShardMembership(context.Background(), shard.ShardKV)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	_, voter := m.Nodes[replicaID]
	_, observer := m.Observers[replicaID]
	return voter || observer
}

func requireJoinReason(t *testing.T, err error, want cluster.JoinAttestationReason) {
	t.Helper()
	var je *cluster.JoinAttestationError
	if !errors.As(err, &je) || je.Reason != want {
		t.Fatalf("join = %v; want *cluster.JoinAttestationError(%s)", err, want)
	}
}

func mustJoinGate(t *testing.T, cfg cluster.JoinAttestationConfig) *cluster.JoinAttestationGate {
	t.Helper()
	g, err := cluster.NewJoinAttestationGate(cfg)
	if err != nil {
		t.Fatalf("NewJoinAttestationGate: %v", err)
	}
	return g
}

// TestJoinAttestation_ClusterRefusesUnattestedAndStaleJoins: with the gate
// on, the leader refuses a join with no attestation, a stale one, and one
// whose evidence does not cover the issued nonce, and none of them changes
// the group's membership; a fresh attestation is admitted.
func TestJoinAttestation_ClusterRefusesUnattestedAndStaleJoins(t *testing.T) {
	t.Parallel()

	f := newJoinFixture(t)
	leader, admin, _ := f.leader(t)
	ctx := context.Background()
	joiner := f.nodes[3]

	requireJoinReason(t, admin.AddMember(ctx, shard.ShardKV, 4, joiner.addr, joiner.identity), cluster.JoinAttestationMissing)
	requireJoinReason(t, admin.AddMemberAttested(ctx, shard.ShardKV, 4, joiner.addr, joiner.identity, nil), cluster.JoinAttestationMissing)

	stale := f.attest(t, admin, 4, joiner)
	stale.IssuedAt = time.Now().Add(-time.Hour)
	requireJoinReason(t, admin.AddMemberAttested(ctx, shard.ShardKV, 4, joiner.addr, joiner.identity, stale), cluster.JoinAttestationStale)

	forged := f.attest(t, admin, 4, joiner)
	forged.Evidence = []byte("quote:replayed")
	requireJoinReason(t, admin.AddMemberAttested(ctx, shard.ShardKV, 4, joiner.addr, joiner.identity, forged), cluster.JoinAttestationUnverified)

	// The joiner's attestation does not admit another node identity.
	borrowed := f.attest(t, admin, 4, joiner)
	requireJoinReason(t, admin.AddMemberAttested(ctx, shard.ShardKV, 4, joiner.addr, f.nodes[0].identity, borrowed), cluster.JoinAttestationIdentityMismatch)

	if isMember(t, leader, 4) {
		t.Fatal("a refused join changed the group's membership")
	}

	recordSystemNodes(t, f.ledger, nil, systemNodeRecord{4, joiner.addr, joiner.identity})
	if err := admin.AddMemberAttested(ctx, shard.ShardKV, 4, joiner.addr, joiner.identity, f.attest(t, admin, 4, joiner)); err != nil {
		t.Fatalf("AddMemberAttested(fresh) = %v", err)
	}
	if !isMember(t, leader, 4) {
		t.Fatal("an admitted join is not in the group's membership")
	}
}

// TestRejoin_RolledBackDataDirTakesTheGroupsState: a replica that acknowledged
// writes has its data directory replaced by an older copy. It rejoins under a
// new replica ID with a fresh attestation, discarding its disk, and ends with
// the group's latest state, not the copy's.
func TestRejoin_RolledBackDataDirTakesTheGroupsState(t *testing.T) {
	t.Parallel()

	f := newJoinFixture(t)
	leader, admin, kv := f.leader(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	joiner := f.nodes[3]

	recordSystemNodes(t, f.ledger, nil, systemNodeRecord{4, joiner.addr, joiner.identity})
	if err := admin.AddMemberAttested(ctx, shard.ShardKV, 4, joiner.addr, joiner.identity, f.attest(t, admin, 4, joiner)); err != nil {
		t.Fatalf("AddMemberAttested(4) = %v", err)
	}
	h := joiner.open(t)
	if err := h.StartShard(nil, true, f.createFn, quicraftconfig.Config{ShardID: shard.ShardKV, ReplicaID: 4, MemberIdentities: f.identities}); err != nil {
		t.Fatalf("StartShard(join 4): %v", err)
	}
	if err := kv.Put(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	oldHash := waitSameState(t, leader, h)

	// Take the copy the directory will be rolled back to.
	joiner.close()
	backup := filepath.Join(t.TempDir(), "backup")
	if err := os.CopyFS(backup, os.DirFS(joiner.dir)); err != nil {
		t.Fatalf("copy data dir: %v", err)
	}

	// The replica comes back on its own disk and acknowledges newer writes.
	h = joiner.open(t)
	current := map[uint64]string{4: joiner.addr}
	for i := range 3 {
		current[uint64(i+1)] = f.nodes[i].addr
	}
	if err := h.StartShard(current, false, f.createFn, quicraftconfig.Config{ShardID: shard.ShardKV, ReplicaID: 4, MemberIdentities: f.identities}); err != nil {
		t.Fatalf("StartShard(restart 4): %v", err)
	}
	if err := kv.Put(ctx, "k", []byte("v2")); err != nil {
		t.Fatalf("Put v2: %v", err)
	}
	if err := kv.Put(ctx, "k2", []byte("after")); err != nil {
		t.Fatalf("Put k2: %v", err)
	}
	newHash := waitSameState(t, leader, h)
	if newHash == oldHash {
		t.Fatal("the newer writes did not change the state hash; the test proves nothing")
	}

	// Roll the data directory back to the older copy.
	joiner.close()
	if err := os.RemoveAll(joiner.dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(backup, joiner.dir); err != nil {
		t.Fatal(err)
	}

	// The leader retires the old replica ID, which bans its identity, and
	// admits a new replica ID under the fresh identity the rejoining replica
	// attests with.
	if err := admin.RemoveMember(ctx, shard.ShardKV, 4); err != nil {
		t.Fatalf("RemoveMember(4) = %v", err)
	}
	f.reissue(t, joiner)
	without4, err := leader.SyncGetShardMembership(ctx, shard.ShardKV)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	recordSystemNodes(t, f.ledger, without4, systemNodeRecord{5, joiner.addr, joiner.identity})
	if err := admin.AddMemberAttested(ctx, shard.ShardKV, 5, joiner.addr, joiner.identity, f.attest(t, admin, 5, joiner)); err != nil {
		t.Fatalf("AddMemberAttested(5) = %v", err)
	}

	h = joiner.open(t)
	if !h.HasNodeInfo(shard.ShardKV, 4) {
		t.Fatal("the rolled-back disk holds no bootstrap record of replica 4; the discard below proves nothing")
	}
	cfg := quicraftconfig.Config{ShardID: shard.ShardKV, ReplicaID: 5, MemberIdentities: f.identities}
	var cleared []uint64
	clearApp := func(_ context.Context, shardID uint64) error {
		cleared = append(cleared, shardID)
		return nil
	}
	if err := cluster.RejoinFromGroup(ctx, h, []uint64{4}, clearApp, f.createFn, cfg); err != nil {
		t.Fatalf("RejoinFromGroup = %v", err)
	}
	if !slices.Equal(cleared, []uint64{shard.ShardKV}) {
		t.Fatalf("RejoinFromGroup cleared the application store of %v; want [%d]", cleared, shard.ShardKV)
	}
	if got := waitSameState(t, leader, h); got == oldHash {
		t.Fatal("the rejoined replica serves its rolled-back disk's state")
	}

	// The group is exactly the three founders and the new replica 5 as
	// voters: the retired 4 is removed, and nothing else was added.
	m, err := leader.SyncGetShardMembership(ctx, shard.ShardKV)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	wantVoters := map[uint64]string{5: joiner.addr}
	for i := range 3 {
		wantVoters[uint64(i+1)] = f.nodes[i].addr
	}
	if !maps.Equal(m.Nodes, wantVoters) {
		t.Fatalf("voters after the rejoin = %v; want exactly %v", m.Nodes, wantVoters)
	}
	if len(m.Observers) != 0 || len(m.Witnesses) != 0 {
		t.Fatalf("observers %v, witnesses %v after the rejoin; want none", m.Observers, m.Witnesses)
	}
	if !maps.Equal(m.Removed, map[uint64]struct{}{4: {}}) {
		t.Fatalf("removed after the rejoin = %v; want exactly [4]", m.Removed)
	}

	// The discarded replica's Raft data is gone from this host's LogDB,
	// checked on its own rather than through a start that the running
	// replica 5 would refuse anyway, and the rejoined replica's is there.
	if h.HasNodeInfo(shard.ShardKV, 4) {
		t.Fatal("replica 4's bootstrap record survived the rejoin's discard")
	}
	if !h.HasNodeInfo(shard.ShardKV, 5) {
		t.Fatal("the rejoined replica 5 has no bootstrap record")
	}
	// The discarded replica ID cannot be started again on this host.
	if err := h.StartShard(current, false, f.createFn, quicraftconfig.Config{ShardID: shard.ShardKV, ReplicaID: 4, MemberIdentities: f.identities}); err == nil {
		t.Fatal("the discarded replica ID 4 started again")
	}
}

// TestRejoin_RefusesTheDiscardedReplicaID: a rejoin under the ID it discards
// is refused before the host is touched.
func TestRejoin_RefusesTheDiscardedReplicaID(t *testing.T) {
	cfg := quicraftconfig.Config{ShardID: 1, ReplicaID: 4, MemberIdentities: map[uint64]string{1: rejoinAnchorIdentity}}
	err := cluster.RejoinFromGroup(context.Background(), nil, []uint64{4}, noAppStore, nil, cfg)
	if !errors.Is(err, cluster.ErrRejoinSameReplicaID) {
		t.Fatalf("RejoinFromGroup(same id) = %v; want ErrRejoinSameReplicaID", err)
	}
}

// rejoinAnchorIdentity is a well-formed member identity
// (cluster.ValidateMemberIdentity) for the refusal tests' anchor member.
var rejoinAnchorIdentity = "spki:" + strings.Repeat("ab", 32)

// noAppStore is the RejoinClearAppStore of a state machine that keeps
// nothing on disk.
func noAppStore(context.Context, uint64) error { return nil }

// A rejoin that discards nothing, or names no member identities to take
// its snapshot from, is refused before it touches the host (nil here).
func TestRejoin_RefusesEmptyDiscardAndNoMemberIdentities(t *testing.T) {
	ctx := context.Background()
	cfg := quicraftconfig.Config{ShardID: 1, ReplicaID: 5, MemberIdentities: map[uint64]string{1: rejoinAnchorIdentity}}
	for _, discard := range [][]uint64{nil, {}} {
		if err := cluster.RejoinFromGroup(ctx, nil, discard, noAppStore, nil, cfg); !errors.Is(err, cluster.ErrRejoinNothingDiscarded) {
			t.Fatalf("RejoinFromGroup(discard %v) = %v; want ErrRejoinNothingDiscarded", discard, err)
		}
	}
	for _, ids := range []map[uint64]string{nil, {}} {
		bare := cfg
		bare.MemberIdentities = ids
		if err := cluster.RejoinFromGroup(ctx, nil, []uint64{4}, noAppStore, nil, bare); !errors.Is(err, cluster.ErrRejoinNoMemberIdentities) {
			t.Fatalf("RejoinFromGroup(MemberIdentities %v) = %v; want ErrRejoinNoMemberIdentities", ids, err)
		}
	}
	self := cfg
	self.MemberIdentities = map[uint64]string{5: rejoinAnchorIdentity}
	if err := cluster.RejoinFromGroup(ctx, nil, []uint64{4}, noAppStore, nil, self); !errors.Is(err, cluster.ErrRejoinSelfOnlyIdentities) {
		t.Fatalf("RejoinFromGroup(MemberIdentities naming only itself) = %v; want ErrRejoinSelfOnlyIdentities", err)
	}
	if err := cluster.RejoinFromGroup(ctx, nil, []uint64{4}, nil, nil, cfg); !errors.Is(err, cluster.ErrRejoinNoAppStoreClear) {
		t.Fatalf("RejoinFromGroup(no app store clear) = %v; want ErrRejoinNoAppStoreClear", err)
	}
}

// TestJoinAttestation_WithoutGateAttestedJoinIsUnavailable: an AdminService
// with no gate cannot check an attestation, so it refuses the attested join
// and the nonce rather than admitting unchecked.
func TestJoinAttestation_WithoutGateAttestedJoinIsUnavailable(t *testing.T) {
	s := &AdminService{}
	_, err := s.IssueJoinNonce(1, 2)
	requireJoinReason(t, err, cluster.JoinAttestationUnavailable)
	requireJoinReason(t, s.AddMemberAttested(context.Background(), 1, 2, "a", "", &cluster.JoinAttestation{}), cluster.JoinAttestationUnavailable)
}

// With a gate set, no path adds a member, or enrols a node, around it.
func TestJoinAttestation_GateCoversEveryJoinPath(t *testing.T) {
	ctx := context.Background()
	gated := func() *AdminService {
		svc, ok := NewAdminService(nil, WithJoinAttestation(mustJoinGate(t, cluster.JoinAttestationConfig{}))).(*AdminService)
		if !ok {
			t.Fatal("NewAdminService did not return an *AdminService")
		}
		return svc
	}

	t.Run("AddMember", func(t *testing.T) {
		requireJoinReason(t, gated().AddMember(ctx, 1, 2, "192.0.2.2:63001", "node-2"), cluster.JoinAttestationMissing)
	})
	t.Run("AddObserverMember", func(t *testing.T) {
		requireJoinReason(t, gated().AddObserverMember(ctx, 1, 2, "192.0.2.2:63001", "node-2"), cluster.JoinAttestationMissing)
	})
	requireRequired := func(t *testing.T, err error, op string) {
		t.Helper()
		var re *JoinAttestationRequiredError
		if !errors.As(err, &re) || re.Op != op {
			t.Fatalf("err = %v; want *JoinAttestationRequiredError(%s)", err, op)
		}
		if !errors.Is(err, cluster.ErrJoinAttestationRefused) {
			t.Fatalf("refusal %v does not match cluster.ErrJoinAttestationRefused", err)
		}
	}
	t.Run("MintJoinToken", func(t *testing.T) {
		tok, _, err := gated().MintJoinToken(ctx, "node-2", time.Minute, false)
		requireRequired(t, err, "mint-join-token")
		if tok != "" {
			t.Fatalf("a refused mint returned token %q", tok)
		}
	})
	t.Run("ApproveJoinRequest", func(t *testing.T) {
		requireRequired(t, gated().ApproveJoinRequest(ctx, "req-1", "node-2", false), "approve-join-request")
	})
}
