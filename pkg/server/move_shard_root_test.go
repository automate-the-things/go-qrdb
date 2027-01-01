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
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// TestMoveStoreCloser_ReopenFollowsRootMove: go-quicraft pins a replica's
// DataDir in its bootstrap record and refuses a start under any other. A
// volume move copies the tenant's tree, the WAL holding that record included,
// onto another root and restarts the shards there. Through the move's reopen
// the record follows the files onto the destination; a start under a root
// the move did not name is still refused, and once the reopen is done the
// factory forgets the move.
func TestMoveStoreCloser_ReopenFollowsRootMove(t *testing.T) {
	for _, tc := range []struct {
		name      string
		tenant    string
		shardID   uint64
		dedicated bool
	}{
		{name: "dedicated WAL", tenant: "mvd", shardID: 2400, dedicated: true},
		{name: "shared WAL", tenant: "mvs", shardID: 2401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, mux := newSharedTestHostWithMux(t)
			reg := newVolumePooledRegistry(t)
			src := newFakeRaftInfoSource()
			f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
				volTestLogger(), WithMultiplexLogDB(mux))
			t.Cleanup(func() { _ = f.CloseAll() })
			ctx := context.Background()

			rootA, _ := registerVolumeTenant(t, reg, tc.tenant)
			src.add(tc.tenant, "app", tc.shardID, rootA)
			if tc.dedicated {
				src.setDedicated(tc.tenant, "app")
			}
			if err := f.Attach(ctx, tc.tenant, "app"); err != nil {
				t.Fatalf("start under the source root: %v", err)
			}
			if err := f.Close(tc.tenant, "app"); err != nil {
				t.Fatalf("stop: %v", err)
			}

			// The move's copy: the whole tenant tree onto two other roots.
			pools := t.TempDir()
			rootB := filepath.Join(pools, "b", tc.tenant)
			rootC := filepath.Join(pools, "c", tc.tenant)
			for _, root := range []string{rootB, rootC} {
				if err := os.CopyFS(root, os.DirFS(rootA)); err != nil {
					t.Fatalf("copy the tenant tree to %s: %v", root, err)
				}
			}
			dirOf := func(root string) string { return filepath.Join(root, "databases", "app") }

			// The move closed the tenant's stores (its barrier stays open in
			// this test) and its settle reopens them under the destination.
			newCloser := func() *MoveStoreCloser {
				return &MoveStoreCloser{shards: f,
					closed:      map[string][]string{tc.tenant: {"app"}},
					barrierOpen: map[string]bool{tc.tenant: true}}
			}
			closer := newCloser()
			if err := closer.ExpectTenantRootMove(ctx, tc.tenant, rootA, rootB); err != nil {
				t.Fatalf("ExpectTenantRootMove: %v", err)
			}
			noFactoryMove := func(when string) {
				t.Helper()
				f.mu.Lock()
				n := len(f.rootMoves)
				f.mu.Unlock()
				if n != 0 {
					t.Fatalf("%s: the factory still holds %d shard root moves", when, n)
				}
			}
			recordDir := func() string {
				t.Helper()
				rec, found, err := mux.GetBootstrap(tc.shardID, sharedHostReplicaID)
				if err != nil || !found {
					t.Fatalf("GetBootstrap = %v, found %v; want the record", err, found)
				}
				return rec.DataDir
			}

			// A root the move did not name keeps go-quicraft's refusal, the
			// reopen stays pending, and nothing of the move stays with the
			// factory or in the record.
			src.add(tc.tenant, "app", tc.shardID, rootC)
			if err := closer.OpenTenantStores(ctx, tc.tenant); !errors.Is(err, quicraft.ErrInvalidOperation) {
				t.Fatalf("reopen under an unrelated root = %v; want quicraft.ErrInvalidOperation", err)
			}
			noFactoryMove("after the refused reopen")
			// (A dedicated WAL is detached again with the refused start, so
			// only the shared WAL's record is readable here.)
			if !tc.dedicated {
				if got := recordDir(); got != dirOf(rootA) {
					t.Fatalf("bootstrap record DataDir after the refused reopen = %q; want %q", got, dirOf(rootA))
				}
			}

			// A start outside the move's reopen gets no override, even under
			// the destination the move named.
			src.add(tc.tenant, "app", tc.shardID, rootB)
			if err := f.Attach(ctx, tc.tenant, "app"); !errors.Is(err, quicraft.ErrInvalidOperation) {
				t.Fatalf("start outside the reopen = %v; want quicraft.ErrInvalidOperation", err)
			}

			// The reopen's retry under the destination starts the shard, and
			// its record names the destination.
			if err := closer.RetryReopen(ctx, tc.tenant); err != nil {
				t.Fatalf("reopen under the move's destination: %v", err)
			}
			if got := recordDir(); got != dirOf(rootB) {
				t.Fatalf("bootstrap record DataDir = %q; want %q", got, dirOf(rootB))
			}
			noFactoryMove("after the reopen")
			closer.mu.Lock()
			_, kept := closer.rootMoves[tc.tenant]
			closer.mu.Unlock()
			if kept {
				t.Fatal("the move's roots outlive the finished reopen")
			}
		})
	}
}

// TestFollowRootMove_RestoreUndoesTheRewrite: the record a move rewrote for
// a start goes back to the directory it named when that start fails, so a
// failed start leaves go-quicraft's DataDir check as it found it.
func TestFollowRootMove_RestoreUndoesTheRewrite(t *testing.T) {
	host, mux := newSharedTestHostWithMux(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })
	ctx := context.Background()
	const tenant, shardID = "mvr", uint64(2402)

	rootA, _ := registerVolumeTenant(t, reg, tenant)
	src.add(tenant, "app", shardID, rootA)
	if err := f.Attach(ctx, tenant, "app"); err != nil {
		t.Fatalf("start under the source root: %v", err)
	}
	if err := f.Close(tenant, "app"); err != nil {
		t.Fatalf("stop: %v", err)
	}
	rootB := filepath.Join(t.TempDir(), "b", tenant)
	dirA := filepath.Join(rootA, "databases", "app")
	dirB := filepath.Join(rootB, "databases", "app")

	// Another shard of the tenant is not covered by the move.
	if err := f.SetShardRootMove(tenant, "other", rootA, rootB); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	restore, err := f.followRootMoveLocked(tenant, "app", shardID, sharedHostReplicaID, dirB)
	f.mu.Unlock()
	if err != nil {
		t.Fatalf("followRootMoveLocked for an uncovered shard: %v", err)
	}
	if rec, _, _ := mux.GetBootstrap(shardID, sharedHostReplicaID); rec.DataDir != dirA {
		t.Fatalf("an uncovered shard's record = %q; want %q", rec.DataDir, dirA)
	}
	if err := restore(); err != nil {
		t.Fatal(err)
	}

	if err := f.SetShardRootMove(tenant, "app", rootA, rootB); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	restore, err = f.followRootMoveLocked(tenant, "app", shardID, sharedHostReplicaID, dirB)
	f.mu.Unlock()
	if err != nil {
		t.Fatalf("followRootMoveLocked: %v", err)
	}
	if rec, _, _ := mux.GetBootstrap(shardID, sharedHostReplicaID); rec.DataDir != dirB {
		t.Fatalf("rewritten record = %q; want %q", rec.DataDir, dirB)
	}
	if err := restore(); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if rec, _, _ := mux.GetBootstrap(shardID, sharedHostReplicaID); rec.DataDir != dirA {
		t.Fatalf("restored record = %q; want %q", rec.DataDir, dirA)
	}
}

type fakeSnapshotRecords struct {
	rec logdb.Snapshot
	err error
}

func (f *fakeSnapshotRecords) GetSnapshot(uint64, uint64) (logdb.Snapshot, error) {
	return f.rec, f.err
}

type fakeSnapshotHost struct {
	snapErrs  []error
	snapshots int
	proposals int
}

func (f *fakeSnapshotHost) SyncRequestSnapshot(context.Context, uint64, quicraft.SnapshotOption) (uint64, error) {
	f.snapshots++
	if len(f.snapErrs) == 0 {
		return 1, nil
	}
	err := f.snapErrs[0]
	f.snapErrs = f.snapErrs[1:]
	return 0, err
}

func (f *fakeSnapshotHost) SyncPropose(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	f.proposals++
	return sm.Result{}, nil
}

type fakeSnapshotShards []SnapshotShard

func (f fakeSnapshotShards) SnapshotShards(string) ([]SnapshotShard, error) { return f, nil }

func TestMoveStoreCloser_RelocateSnapshots(t *testing.T) {
	root := filepath.FromSlash("/pools/b/t1")
	outside := filepath.FromSlash("/pools/a/t1/nodehost/snapshots/shard-1/snapshot-1")
	inside := filepath.Join(root, "nodehost", "snapshots", "shard-1", "snapshot-2")
	cases := []struct {
		name      string
		records   *fakeSnapshotRecords
		snapErrs  []error
		snapshots int
		proposals int
		wantErr   bool
	}{
		{name: "outside root", records: &fakeSnapshotRecords{rec: logdb.Snapshot{Filepath: outside}}, snapshots: 1},
		{name: "inside root", records: &fakeSnapshotRecords{rec: logdb.Snapshot{Filepath: inside}}},
		{name: "no snapshot", records: &fakeSnapshotRecords{err: logdb.ErrNoSnapshot}},
		{name: "empty record", records: &fakeSnapshotRecords{}},
		{name: "out of date", records: &fakeSnapshotRecords{rec: logdb.Snapshot{Filepath: outside}}, snapErrs: []error{logdb.ErrSnapshotOutOfDate}, snapshots: 2, proposals: 1},
		{name: "refused", records: &fakeSnapshotRecords{rec: logdb.Snapshot{Filepath: outside}}, snapErrs: []error{errors.New("refused")}, snapshots: 1, wantErr: true},
		{name: "record unreadable", records: &fakeSnapshotRecords{err: errors.New("io")}, wantErr: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			host := &fakeSnapshotHost{snapErrs: c.snapErrs}
			closer := &MoveStoreCloser{snapshots: fakeSnapshotShards{{ShardID: 1, ReplicaID: 1, Records: c.records, Host: host}}}
			err := closer.RelocateSnapshots(context.Background(), "t1", root)
			if (err != nil) != c.wantErr {
				t.Fatalf("RelocateSnapshots error = %v, want error %v", err, c.wantErr)
			}
			if host.snapshots != c.snapshots || host.proposals != c.proposals {
				t.Fatalf("snapshots = %d, proposals = %d; want %d, %d", host.snapshots, host.proposals, c.snapshots, c.proposals)
			}
		})
	}
}

// raftSnapshotShards is a raft-mode shard lifecycle: the tenant's dedicated
// shards run on the shared node Host and are listed by the factory itself.
type raftSnapshotShards struct {
	fakeSnapshotShards
	tenants []string
}

func (raftSnapshotShards) Attach(context.Context, string, string) error { return nil }
func (raftSnapshotShards) Close(string, string) error                   { return nil }
func (raftSnapshotShards) ListStarted() []StartedShard                  { return nil }

func (r *raftSnapshotShards) SnapshotShards(tenantID string) ([]SnapshotShard, error) {
	r.tenants = append(r.tenants, tenantID)
	return r.fakeSnapshotShards, nil
}

// TestMoveStoreCloser_RelocateSnapshots_RaftShards: in raft mode no volume
// Host lists the tenant's shards, so a settle re-snapshots the dedicated
// shards the raft factory runs for it on the node Host.
func TestMoveStoreCloser_RelocateSnapshots_RaftShards(t *testing.T) {
	root := filepath.FromSlash("/pools/b/t1")
	outside := filepath.FromSlash("/pools/a/t1/databases/db1/snapshots/snapshot-1")
	host := &fakeSnapshotHost{}
	shards := &raftSnapshotShards{fakeSnapshotShards: fakeSnapshotShards{
		{ShardID: 7, ReplicaID: 2, Records: &fakeSnapshotRecords{rec: logdb.Snapshot{Filepath: outside}}, Host: host},
	}}
	closer := &MoveStoreCloser{shards: shards}
	if err := closer.RelocateSnapshots(context.Background(), "t1", root); err != nil {
		t.Fatalf("RelocateSnapshots: %v", err)
	}
	if host.snapshots != 1 {
		t.Fatalf("raft shard snapshots = %d, want 1", host.snapshots)
	}
	if len(shards.tenants) != 1 || shards.tenants[0] != "t1" {
		t.Fatalf("raft shards listed for %v, want [t1]", shards.tenants)
	}
}

// TestMoveStoreCloser_RelocateSnapshots_RaftShardsNoRecords: a raft factory
// that runs a started dedicated shard of the tenant but has no multiplex
// LogDB cannot read its snapshot record, so the settle fails naming the
// shard and the tenant instead of skipping it.
func TestMoveStoreCloser_RelocateSnapshots_RaftShardsNoRecords(t *testing.T) {
	f := &RaftBackendFactory{
		host: &quicraft.Host{},
		shards: map[raftShardKey]*raftShard{
			{tenantID: "t1", database: "db1"}: {tenantID: "t1", database: "db1", shardID: 7, replicaID: 2},
			{tenantID: "t2", database: "db1"}: {tenantID: "t2", database: "db1", shardID: 8, replicaID: 2},
		},
	}
	closer := &MoveStoreCloser{snapshots: f}
	err := closer.RelocateSnapshots(context.Background(), "t1", filepath.FromSlash("/pools/b/t1"))
	if err == nil {
		t.Fatal("RelocateSnapshots error = nil, want an error for the unreadable shard")
	}
	if msg := err.Error(); !strings.Contains(msg, "shard 7") || !strings.Contains(msg, "tenant t1") {
		t.Fatalf("RelocateSnapshots error = %q, want it to name shard 7 and tenant t1", msg)
	}
	if err := closer.RelocateSnapshots(context.Background(), "t3", filepath.FromSlash("/pools/b/t3")); err != nil {
		t.Fatalf("RelocateSnapshots of a tenant with no shard: %v", err)
	}
}

// TestMoveStoreCloser_RelocateSnapshots_TenantHostNoRecords: a started
// volume tenant Host with no LogDB cannot report its snapshot record, so the
// settle fails naming the shard and the tenant.
func TestMoveStoreCloser_RelocateSnapshots_TenantHostNoRecords(t *testing.T) {
	r := &TenantHostRegistry{hosts: map[string]*tenantHost{
		"t1": {tenantID: "t1", host: &quicraft.Host{}},
	}}
	closer := &MoveStoreCloser{snapshots: r}
	err := closer.RelocateSnapshots(context.Background(), "t1", filepath.FromSlash("/pools/b/t1"))
	if err == nil {
		t.Fatal("RelocateSnapshots error = nil, want an error for the unreadable tenant Host shard")
	}
	if msg := err.Error(); !strings.Contains(msg, fmt.Sprintf("shard %d", tenantHostShardID)) || !strings.Contains(msg, "tenant t1") {
		t.Fatalf("RelocateSnapshots error = %q, want it to name shard %d and tenant t1", msg, tenantHostShardID)
	}
	if err := closer.RelocateSnapshots(context.Background(), "t2", filepath.FromSlash("/pools/b/t2")); err != nil {
		t.Fatalf("RelocateSnapshots of a tenant with no Host: %v", err)
	}
}

// fakeTenantMoveService records the replica-node source WireTenantMoves
// hands the tenant service.
type fakeTenantMoveService struct {
	source tenant.MoveReplicaNodeSource
}

func (f *fakeTenantMoveService) AdmitTenantMove(context.Context, volume.MoveTenantRequest) ([]string, error) {
	return nil, nil
}

func (f *fakeTenantMoveService) RecordTenantPoolMoved(context.Context, string, string, string) error {
	return nil
}

func (f *fakeTenantMoveService) SetMoveReplicaNodeSource(s tenant.MoveReplicaNodeSource) {
	f.source = s
}

// moveWiringCatalog returns a volume-pool catalog with a "default" pool.
func moveWiringCatalog(t *testing.T) *volume.Catalog {
	t.Helper()
	allocator, _, _ := sealtest.ShareableVolumeComponents(t)
	cat, ok := allocator.(*volume.Catalog)
	if !ok {
		t.Fatalf("allocator is %T, want *volume.Catalog", allocator)
	}
	return cat
}

func TestWireTenantMoves_RefusesEachMissingDependency(t *testing.T) {
	cat := moveWiringCatalog(t)
	reg := &seal.BarrierRegistry{}
	svc := &fakeTenantMoveService{}
	full := TenantMoveConfig{Catalog: cat, BarrierReg: reg, Tenants: svc, NodeID: "n1"}
	cases := map[string]func(c *TenantMoveConfig){
		"no catalog":        func(c *TenantMoveConfig) { c.Catalog = nil },
		"no barrier":        func(c *TenantMoveConfig) { c.BarrierReg = nil },
		"no tenant service": func(c *TenantMoveConfig) { c.Tenants = nil },
		"no node id":        func(c *TenantMoveConfig) { c.NodeID = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := full
			mutate(&cfg)
			if w, err := WireTenantMoves(cfg); err == nil || w != nil {
				t.Fatalf("WireTenantMoves = %v, %v; want a refusal", w, err)
			}
		})
	}
}

func TestWireTenantMoves_Standalone(t *testing.T) {
	svc := &fakeTenantMoveService{}
	w, err := WireTenantMoves(TenantMoveConfig{
		Catalog:    moveWiringCatalog(t),
		BarrierReg: &seal.BarrierRegistry{},
		Tenants:    svc,
		NodeID:     "n1",
	})
	if err != nil {
		t.Fatalf("WireTenantMoves: %v", err)
	}
	if w.interval != DefaultTenantMoveInterval {
		t.Fatalf("interval = %v, want the default", w.interval)
	}
	if w.logger == nil || w.reconciler == nil || w.reopens == nil || w.nodeID != "n1" {
		t.Fatalf("worker not fully wired: %+v", w)
	}
	if !w.leads() {
		t.Fatal("a node with no shard group must lead its own moves")
	}
	if svc.source == nil {
		t.Fatal("the tenant service got no replica-node source")
	}
	stores, ok := w.reopens.(*MoveStoreCloser)
	if !ok {
		t.Fatalf("reopens is %T", w.reopens)
	}
	if stores.shards != nil || stores.caughtUp != nil {
		t.Fatal("a standalone node must have no shard lifecycle or catch-up probe")
	}
}

type noopTransitions struct{}

func (noopTransitions) RecordMoveTransition(context.Context, string, string, string, string) error {
	return nil
}

type noopStartAudit struct{}

func (noopStartAudit) BeginMoveStart(context.Context, volume.MoveTenantRequest, volume.MoveStartFacts) (func(*volume.Move, error), error) {
	return func(*volume.Move, error) {}, nil
}

// fakeDataDirs records each relocation and fails with err.
type fakeDataDirs struct {
	calls int
	err   error
}

func (f *fakeDataDirs) RelocateTenantDataDirs(context.Context, string, string, string) error {
	f.calls++
	return f.err
}

func TestWireTenantMoves_Raft(t *testing.T) {
	store, err := placement.NewStore(newMemKV())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	infra := &TenantInfra{
		Hosts:      &TenantHostRegistry{},
		Raft:       &RaftBackendFactory{},
		Reconciler: &TenantShardReconciler{},
	}
	m := &fakeMoveMembership{leader: 2, known: true, nodes: map[uint64]string{2: "127.0.0.1:7002"}}
	w, err := WireTenantMoves(TenantMoveConfig{
		Catalog:        moveWiringCatalog(t),
		BarrierReg:     &seal.BarrierRegistry{},
		Tenants:        &fakeTenantMoveService{},
		Infra:          infra,
		NodeID:         "n2",
		Membership:     m,
		ReplicaID:      2,
		Placements:     store,
		Interval:       7 * time.Second,
		CatchUpTimeout: 2 * time.Second,
		DataDirs:       &fakeDataDirs{},
		Transitions:    noopTransitions{},
		StartAudit:     noopStartAudit{},
		Logger:         slog.Default(),
	})
	if err != nil {
		t.Fatalf("WireTenantMoves: %v", err)
	}
	if w.interval != 7*time.Second {
		t.Fatalf("interval = %v, want 7s", w.interval)
	}
	if !w.leads() {
		t.Fatal("replica 2 is the system shard leader")
	}
	if infra.Reconciler.moveHold.Load() == nil || infra.Hosts.moveHold.Load() == nil {
		t.Fatal("the reconciler and the host registry must hold for moves")
	}
	stores := w.reopens.(*MoveStoreCloser)
	if stores.shards == nil || stores.localReplicas == nil || stores.dataDirs == nil ||
		stores.hosts == nil || stores.catchUpTimeout != 2*time.Second {
		t.Fatalf("raft move stores not fully wired: %+v", stores)
	}
}

func TestNewMoveStores_QuicraftHostProbesCatchUp(t *testing.T) {
	store, err := placement.NewStore(newMemKV())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	reg := &seal.BarrierRegistry{}
	stores, err := newMoveStores(TenantMoveConfig{BarrierReg: reg, Membership: &quicraft.Host{}, Placements: store})
	if err != nil {
		t.Fatalf("newMoveStores: %v", err)
	}
	if stores.caughtUp == nil {
		t.Fatal("a quicraft host with placements must probe catch-up")
	}
	stores, err = newMoveStores(TenantMoveConfig{BarrierReg: reg, Membership: (*quicraft.Host)(nil), Placements: store})
	if err != nil {
		t.Fatalf("newMoveStores: %v", err)
	}
	if stores.caughtUp != nil {
		t.Fatal("a nil quicraft host must not probe catch-up")
	}
}

// failingMoveSteps fails both passes and counts them.
type failingMoveSteps struct{ local, leader int }

func (s *failingMoveSteps) RunLocalSteps(context.Context, string) error {
	s.local++
	return errors.New("local steps failed")
}

func (s *failingMoveSteps) ReconcileOnce(context.Context) error {
	s.leader++
	return errors.New("leader pass failed")
}

// TestTenantMoveWorker_TickLeaderPassesFailSoft: a leading node runs both
// passes; a failing pass is logged, not fatal, and a worker with no stores
// retries nothing.
func TestTenantMoveWorker_TickLeaderPassesFailSoft(t *testing.T) {
	steps := &failingMoveSteps{}
	w := &TenantMoveWorker{
		reconciler: steps,
		nodeID:     "n1",
		leads:      func() bool { return true },
		interval:   DefaultTenantMoveInterval,
		logger:     slog.Default(),
	}
	w.Tick(context.Background())
	w.Tick(context.Background())
	if steps.local != 2 || steps.leader != 2 {
		t.Fatalf("passes local=%d leader=%d, want 2 and 2", steps.local, steps.leader)
	}
}

// TestTenantMoveWorker_TickKeepsASealedReopenPending: a tenant whose barrier
// stays sealed stays pending across ticks until its administrator unseals it.
func TestTenantMoveWorker_TickKeepsASealedReopenPending(t *testing.T) {
	shards := &fakeMoveShards{started: map[StartedShard]bool{{TenantID: "acme", Database: "a"}: true}}
	barriers := &fakeMoveBarriers{}
	stores, err := NewMoveStoreCloser(shards, barriers, nil, 0)
	if err != nil {
		t.Fatalf("NewMoveStoreCloser: %v", err)
	}
	ctx := context.Background()
	if err := stores.CloseTenantStores(ctx, "acme"); err != nil {
		t.Fatalf("close: %v", err)
	}
	barriers.sealed = map[string]bool{"acme": true}
	if err := stores.OpenTenantStores(ctx, "acme"); err == nil {
		t.Fatal("open of a sealed tenant: want error")
	}
	w := &TenantMoveWorker{
		reconciler: &countingMoveSteps{},
		reopens:    stores,
		nodeID:     "n1",
		leads:      func() bool { return false },
		interval:   DefaultTenantMoveInterval,
		logger:     slog.Default(),
	}
	w.Tick(ctx)
	if got := stores.PendingReopen(); !reflect.DeepEqual(got, []string{"acme"}) {
		t.Fatalf("pending = %v, want [acme]", got)
	}
	barriers.sealed = nil
	w.Tick(ctx)
	if got := stores.PendingReopen(); len(got) != 0 {
		t.Fatalf("pending after the unseal = %v", got)
	}
}

// blockingMoveSteps is a moveSteps whose first RunLocalSteps signals
// entered and then blocks until release closes, ignoring ctx the way a
// store close or copy that is already under way does.
type blockingMoveSteps struct {
	entered chan context.Context
	release chan struct{}
	once    sync.Once
}

func newBlockingMoveSteps() *blockingMoveSteps {
	return &blockingMoveSteps{entered: make(chan context.Context, 1), release: make(chan struct{})}
}

func (s *blockingMoveSteps) RunLocalSteps(ctx context.Context, _ string) error {
	first := false
	s.once.Do(func() { first = true })
	if first {
		s.entered <- ctx
		<-s.release
	}
	return nil
}

func (s *blockingMoveSteps) ReconcileOnce(context.Context) error { return nil }

func newStartTestWorker(steps moveSteps) *TenantMoveWorker {
	return &TenantMoveWorker{
		reconciler: steps,
		nodeID:     "n1",
		leads:      func() bool { return false },
		interval:   time.Millisecond,
		logger:     slog.Default(),
	}
}

// stopAsync runs stop in a goroutine and returns a channel closed when it
// returns.
func stopAsync(stop func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		stop()
		close(done)
	}()
	return done
}

func TestTenantMoveWorker_StopWaitsForInFlightTick(t *testing.T) {
	steps := newBlockingMoveSteps()
	stop := newStartTestWorker(steps).Start(context.Background())
	stepCtx := <-steps.entered
	stopped := stopAsync(stop)
	// stop has cancelled the step's context; the step still runs, so stop
	// must still be waiting for it.
	<-stepCtx.Done()
	select {
	case <-stopped:
		t.Fatal("stop returned while a move step was still running")
	default:
	}
	close(steps.release)
	<-stopped
}

func TestTenantMoveWorker_StopIdempotent(t *testing.T) {
	stop := newStartTestWorker(&countingMoveSteps{}).Start(context.Background())
	stop()
	stop()

	stop = newStartTestWorker(&countingMoveSteps{}).Start(context.Background())
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stop()
		}()
	}
	wg.Wait()
	stop()
}

func TestTenantMoveWorker_StopAfterParentCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	stop := newStartTestWorker(&countingMoveSteps{}).Start(ctx)
	cancel()
	stop()
}
