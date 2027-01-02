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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

// fakeKeyDeliverer is a test double for RebalanceKeyDeliverer.
type fakeKeyDeliverer struct {
	deliverFn func(ctx context.Context, p *placement.Placement, barrier *seal.StorageBarrier, selfNodeID string) error
}

func (f *fakeKeyDeliverer) DistributeTenantKey(ctx context.Context, p *placement.Placement, barrier *seal.StorageBarrier, selfNodeID string) error {
	if f.deliverFn != nil {
		return f.deliverFn(ctx, p, barrier, selfNodeID)
	}
	return nil
}

// fakeBarrierLookup is a test double for RebalanceBarrierLookup.
type fakeBarrierLookup struct {
	getFn func(tenantID string) (*seal.TenantBarrier, error)
}

func (f *fakeBarrierLookup) GetTenant(tenantID string) (*seal.TenantBarrier, error) {
	if f.getFn != nil {
		return f.getFn(tenantID)
	}
	return nil, errors.New("no barrier configured")
}

// newTestPlacementStore creates an in-memory *placement.Store pre-seeded with
// the provided placements.
func newTestPlacementStore(t *testing.T, placements ...*placement.Placement) *placement.Store {
	t.Helper()
	kv := newMemPlacementKV()
	store, err := placement.NewStore(kv)
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	for _, p := range placements {
		if err := store.Put(context.Background(), p); err != nil {
			t.Fatalf("placement.Store.Put: %v", err)
		}
	}
	return store
}

// newTestPlacement creates a minimal 2-replica Placement for (tenant, db).
func newTestPlacement(tenantID, database string, shardID uint64) *placement.Placement {
	return &placement.Placement{
		TenantID:        tenantID,
		Database:        database,
		ShardID:         shardID,
		RF:              2,
		LeaderReplicaID: 1,
		Replicas: []placement.Replica{
			{ReplicaID: 1, NodeID: "node-a:9100", RaftAddr: "node-a:9100", DataRoot: "/data"},
			{ReplicaID: 2, NodeID: "node-b:9100", RaftAddr: "node-b:9100", DataRoot: "/data"},
		},
	}
}

// hostForMove returns the generic host of a dedicated-tenant MOVE test. It
// hosts no shard: moveTenantGroupShard changes membership through the
// *fakeRaftHost the test constructs. See movingHost for generic moves.
func hostForMove(t *testing.T) *mockHost {
	t.Helper()
	return &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{}, nil
		},
		requestAddNodeFn: func(_ context.Context, _ uint64, _ uint64, _ string) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
		requestRemoveNodeFn: func(_ context.Context, _ uint64, _ uint64) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
	}
}

// ---------------------------------------------------------------------------
// NewRebalanceService with options
// ---------------------------------------------------------------------------

func TestRebalanceService_NewRebalanceService_NoOptions_GenericPathUnchanged(t *testing.T) {
	// Calling NewRebalanceService without options must not panic and must behave
	// identically to the original constructor.
	svc := NewRebalanceService(&mockHost{})
	if svc == nil {
		t.Fatal("expected non-nil RebalanceServicer")
	}
}

// ---------------------------------------------------------------------------
// SetRebalanceDeps
// ---------------------------------------------------------------------------

func TestRebalanceService_SetRebalanceDeps_InjectsFields(t *testing.T) {
	host := &mockHost{}
	svc := NewRebalanceService(host)
	concrete, ok := svc.(*RebalanceService)
	if !ok {
		t.Fatal("NewRebalanceService must return *RebalanceService")
	}

	store := newTestPlacementStore(t)
	deliverer := &fakeKeyDeliverer{}
	lookup := &fakeBarrierLookup{}

	concrete.SetRebalanceDeps(store, deliverer, lookup, "self:9100")

	if concrete.placementStore != store {
		t.Error("placementStore not set by SetRebalanceDeps")
	}
	if concrete.keyDeliverer != deliverer {
		t.Error("keyDeliverer not set by SetRebalanceDeps")
	}
	if concrete.barrierLookup != lookup {
		t.Error("barrierLookup not set by SetRebalanceDeps")
	}
	if concrete.selfNodeID != "self:9100" {
		t.Errorf("selfNodeID = %q, want self:9100", concrete.selfNodeID)
	}
}

func TestRebalanceService_SetRebalanceDeps_NilArgumentsAccepted(t *testing.T) {
	svc := NewRebalanceService(&mockHost{})
	concrete := svc.(*RebalanceService)
	// Nil arguments must not panic and must zero the fields.
	concrete.SetRebalanceDeps(nil, nil, nil, "")
	if concrete.placementStore != nil {
		t.Error("expected nil placementStore")
	}
	if concrete.keyDeliverer != nil {
		t.Error("expected nil keyDeliverer")
	}
}

// ---------------------------------------------------------------------------
// buildShardPlacementIndex
// ---------------------------------------------------------------------------

func TestBuildShardPlacementIndex_NilStore_ReturnsNil(t *testing.T) {
	svc := &RebalanceService{host: &mockHost{}}
	idx, err := svc.buildShardPlacementIndex(context.Background())
	if err != nil {
		t.Fatalf("unexpected error with nil store: %v", err)
	}
	if idx != nil {
		t.Fatalf("expected nil index with nil store, got %v", idx)
	}
}

func TestBuildShardPlacementIndex_PopulatedStore_IndexesByShardID(t *testing.T) {
	p1 := newTestPlacement("tenant-1", "db1", 42)
	p2 := newTestPlacement("tenant-2", "db2", 99)
	store := newTestPlacementStore(t, p1, p2)
	svc := &RebalanceService{host: &mockHost{}, placementStore: store}

	idx, err := svc.buildShardPlacementIndex(context.Background())
	if err != nil {
		t.Fatalf("buildShardPlacementIndex: %v", err)
	}
	if len(idx) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(idx))
	}
	if idx[42] == nil {
		t.Error("expected placement for shard 42")
	}
	if idx[99] == nil {
		t.Error("expected placement for shard 99")
	}
}

// ---------------------------------------------------------------------------
// Helper functions
// ---------------------------------------------------------------------------

func TestFindReplicaByAddr_FindsNodeID(t *testing.T) {
	p := newTestPlacement("t", "db", 1)
	r, ok := findReplicaByAddr(p, "node-a:9100")
	if !ok {
		t.Fatal("expected to find node-a:9100 by NodeID")
	}
	if r.ReplicaID != 1 {
		t.Fatalf("expected ReplicaID 1, got %d", r.ReplicaID)
	}
}

func TestFindReplicaByAddr_FindsRaftAddr(t *testing.T) {
	p := newTestPlacement("t", "db", 1)
	r, ok := findReplicaByAddr(p, "node-b:9100")
	if !ok {
		t.Fatal("expected to find node-b:9100 by RaftAddr")
	}
	if r.ReplicaID != 2 {
		t.Fatalf("expected ReplicaID 2, got %d", r.ReplicaID)
	}
}

func TestFindReplicaByAddr_NotFound(t *testing.T) {
	p := newTestPlacement("t", "db", 1)
	_, ok := findReplicaByAddr(p, "node-z:9100")
	if ok {
		t.Fatal("expected not-found for unknown node")
	}
}

func TestIsPlacementMember_FindsByNodeID(t *testing.T) {
	p := newTestPlacement("t", "db", 1)
	if !isPlacementMember(p, "node-a:9100") {
		t.Fatal("expected node-a:9100 to be recognized as a member")
	}
}

func TestIsPlacementMember_UnknownNodeIsNotAMember(t *testing.T) {
	p := newTestPlacement("t", "db", 1)
	if isPlacementMember(p, "node-z:9100") {
		t.Fatal("expected node-z:9100 to NOT be recognized as a member")
	}
}

func TestAnyMemberAddrExcept_SkipsExcluded(t *testing.T) {
	p := newTestPlacement("t", "db", 1)
	addr, ok := anyMemberAddrExcept(p, "node-a:9100")
	if !ok {
		t.Fatal("expected an alternative member")
	}
	if addr != "node-b:9100" {
		t.Errorf("addr = %q, want node-b:9100", addr)
	}
}

func TestAnyMemberAddrExcept_NoAlternativeWhenSoleReplicaIsExcluded(t *testing.T) {
	p := &placement.Placement{
		Replicas: []placement.Replica{{ReplicaID: 1, NodeID: "node-a:9100", RaftAddr: "node-a:9100"}},
	}
	if _, ok := anyMemberAddrExcept(p, "node-a:9100"); ok {
		t.Fatal("expected no alternative when the sole replica is excluded")
	}
}

func TestPlacementMaxReplicaID_ReturnsMax(t *testing.T) {
	p := newTestPlacement("t", "db", 1)
	if max := placementMaxReplicaID(p); max != 2 {
		t.Fatalf("expected max 2, got %d", max)
	}
}

func TestPlacementMaxReplicaID_EmptyPlacement(t *testing.T) {
	p := &placement.Placement{}
	if max := placementMaxReplicaID(p); max != 0 {
		t.Fatalf("expected 0 for empty placement, got %d", max)
	}
}

func TestClonePlacementWithReplica_AddsReplicaAndUpdatesRF(t *testing.T) {
	p := newTestPlacement("t", "db", 1)
	newR := placement.Replica{ReplicaID: 3, NodeID: "node-c:9100", RaftAddr: "node-c:9100", DataRoot: "/data"}
	cloned := clonePlacementWithReplica(p, newR)

	if cloned.RF != 3 {
		t.Fatalf("expected RF 3, got %d", cloned.RF)
	}
	if len(cloned.Replicas) != 3 {
		t.Fatalf("expected 3 replicas, got %d", len(cloned.Replicas))
	}
	// Original must be unchanged.
	if p.RF != 2 {
		t.Fatalf("original RF modified, got %d", p.RF)
	}
}

// ---------------------------------------------------------------------------
// RebalanceMoveError and sourceReplicaNotFoundError
// ---------------------------------------------------------------------------

func TestRebalanceMoveError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("dial timeout")
	e := &RebalanceMoveError{
		ShardID:  7,
		TenantID: "acme",
		Step:     "key-delivery",
		Err:      inner,
	}
	msg := e.Error()
	if msg != "service: rebalance move shard 7 tenant acme failed at key-delivery: dial timeout" {
		t.Fatalf("unexpected message: %s", msg)
	}
	if e.Unwrap() != inner {
		t.Fatal("Unwrap must return inner error")
	}
	if !errors.Is(e, inner) {
		t.Fatal("errors.Is must match through Unwrap")
	}
	e.TenantID = ""
	if msg := e.Error(); msg != "service: rebalance move shard 7 failed at key-delivery: dial timeout" {
		t.Fatalf("unexpected message without a tenant: %s", msg)
	}
}

func TestSourceReplicaNotFoundError_Error(t *testing.T) {
	e := &sourceReplicaNotFoundError{ShardID: 5, FromNode: "node-x:9100"}
	msg := e.Error()
	if msg != "rebalance: source replica not found for shard 5 node node-x:9100" {
		t.Fatalf("unexpected message: %s", msg)
	}
}

// ---------------------------------------------------------------------------
// moveTenantGroupShard: source not found
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_SourceNotFound uses no raftHost, so resolveMoveLeader
// degrades to local execution (step 0) and the leader-wait (step 1) is skipped
// -- moveTenantGroupShard reaches find-source (step 2) directly, exactly as
// before the observer-first/leader-routing fix.
func TestMoveTenantGroupShard_SourceNotFound(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-a:9100",
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "nonexistent:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	if err == nil {
		t.Fatal("expected error for unknown source node")
	}
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("expected *RebalanceMoveError, got %T", err)
	}
	if mve.Step != "find-source" {
		t.Fatalf("expected step find-source, got %q", mve.Step)
	}
	var snfe *sourceReplicaNotFoundError
	if !errors.As(err, &snfe) {
		t.Fatalf("expected wrapped *sourceReplicaNotFoundError, got %T", errors.Unwrap(err))
	}
}

// ---------------------------------------------------------------------------
// moveTenantGroupShard: leader routing
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_LeaderRouting_ForwardsWhenNotLeader verifies that
// when the local node is not the dedicated group's current Raft leader,
// moveTenantGroupShard fails fast (no placement mutation, no Raft calls)
// with a *RebalanceMoveError wrapping *NotLeaderError, mirroring
// DatabaseService.ScaleForTenant's resolveScaleLeader forwarding contract so
// the REST layer's tryForwardWrite can proxy the request to the leader.
func TestMoveTenantGroupShard_LeaderRouting_ForwardsWhenNotLeader(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	// node-a is replica 1 (self); the live leader is replica 2 (node-b).
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-a:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	if err == nil {
		t.Fatal("expected NotLeaderError")
	}
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("expected *RebalanceMoveError, got %T", err)
	}
	if mve.Step != "leader-routing" {
		t.Fatalf("expected step leader-routing, got %q", mve.Step)
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected wrapped *NotLeaderError, got %T", errors.Unwrap(err))
	}
	if nle.LeaderAddress != "node-b:9100" {
		t.Errorf("LeaderAddress = %q, want node-b:9100", nle.LeaderAddress)
	}

	// No membership change or placement mutation must have been attempted.
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
		t.Error("no Raft calls expected when forwarding to the leader")
	}
	current, gerr := store.Get(context.Background(), p.TenantID, p.Database)
	if gerr != nil {
		t.Fatalf("store.Get: %v", gerr)
	}
	if len(current.Replicas) != 2 {
		t.Errorf("expected placement unchanged (2 replicas), got %d", len(current.Replicas))
	}
}

// TestMoveTenantGroupShard_LeaderRouting_ExecutesLocallyWhenLeader verifies
// the local node executes the MOVE (no forwarding, no leadership transfer)
// when it is confirmed to be the dedicated group's current Raft leader AND
// the source of the MOVE is some OTHER replica (the ordinary case). See
// TestMoveTenantGroupShard_LeaderRouting_TransfersAwayWhenSelfIsSource for
// the case where the leader is ALSO the MOVE's source. node-b here is also
// exactly the node TestMoveTenantGroupShard_LeaderRouting_NonMemberAvoidsGuessingTheSource
// guesses from a non-member; together the two tests cover both hops of a
// MOVE submitted from outside the dedicated group: hop 1 never guesses the
// source, and hop 2 (this test) executes directly with no further hop.
// TestMoveTenantGroupShard_RejectsDroppingPlacement proves finding 5's fix
// for the rebalance path: a MOVE plan computed against a placement snapshot
// that already shows Dropping=true must be refused before leader routing,
// quota, or any placement mutation -- a database mid-drop is never
// rebalanced.
func TestMoveTenantGroupShard_RejectsDroppingPlacement(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	p.Dropping = true
	store := newTestPlacementStore(t, p)

	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("error = %v, want *RebalanceMoveError", err)
	}
	if mve.Step != "dropping" {
		t.Errorf("Step = %q, want \"dropping\"", mve.Step)
	}
	var de *database.DroppingError
	if !errors.As(err, &de) {
		t.Fatalf("wrapped error = %v, want *database.DroppingError", errors.Unwrap(err))
	}
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
		t.Error("no AddObserver/RemoveFollowerNode calls expected against a dropping database")
	}
}

func TestMoveTenantGroupShard_LeaderRouting_ExecutesLocallyWhenLeader(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	// node-b is replica 2 (self) and also the live leader; the MOVE's
	// source is node-a (replica 1, NOT self).
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	if err := svc.moveTenantGroupShard(context.Background(), move, p); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(host.observerCalls) != 1 {
		t.Errorf("expected 1 AddObserver call, got %d", len(host.observerCalls))
	}
	if len(host.removeCalls) != 1 {
		t.Errorf("expected 1 RemoveFollowerNode call, got %d", len(host.removeCalls))
	}
	if len(host.transferCalls) != 0 {
		t.Errorf("expected 0 RequestLeaderTransfer calls (source is not self), got %d", len(host.transferCalls))
	}
}

// TestMoveTenantGroupShard_LeaderRouting_TransfersAwayWhenSelfIsSource is
// the direct regression test for the bug this test file's ordering
// discovered while it was being written: when the LOCAL node is BOTH the
// dedicated group's current leader AND the MOVE's source, moveTenantGroupShard
// must NOT attempt to remove itself locally (go-quicraft applies a
// self-removing leader's config-change entry to its own log and steps down
// immediately, without necessarily replicating it to any surviving voter
// first -- if the reconciler then tears the removed leader down before that
// entry ever reaches a survivor, the survivor is stranded campaigning
// forever). Instead resolveMoveLeader proactively transfers leadership to
// another voting replica and reports a *NotLeaderError pointing at the NEW
// leader, WITHOUT ever mutating placement or attempting AddObserver, so the
// whole request is safe to forward and retry in full.
func TestMoveTenantGroupShard_LeaderRouting_TransfersAwayWhenSelfIsSource(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	// node-a is replica 1 (self), also the live leader, AND the MOVE's
	// source -- the case that requires a proactive transfer.
	host := &fakeRaftHost{leaderID: 1, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-a:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	if err == nil {
		t.Fatal("expected NotLeaderError")
	}
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("expected *RebalanceMoveError, got %T", err)
	}
	if mve.Step != "leader-routing" {
		t.Fatalf("expected step leader-routing, got %q", mve.Step)
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected wrapped *NotLeaderError, got %T", errors.Unwrap(err))
	}
	if nle.LeaderAddress != "node-b:9100" {
		t.Errorf("LeaderAddress = %q, want node-b:9100 (the new leader after transfer)", nle.LeaderAddress)
	}

	// The transfer itself must have been attempted, targeting the only
	// other voting replica.
	if len(host.transferCalls) != 1 || host.transferCalls[0].targetReplicaID != 2 {
		t.Fatalf("transferCalls = %+v, want exactly 1 call targeting replica 2", host.transferCalls)
	}
	// No membership change or placement mutation must have been attempted.
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
		t.Error("no AddObserver/RemoveFollowerNode calls expected when forwarding after a self-source transfer")
	}
	current, gerr := store.Get(context.Background(), p.TenantID, p.Database)
	if gerr != nil {
		t.Fatalf("store.Get: %v", gerr)
	}
	if len(current.Replicas) != 2 {
		t.Errorf("expected placement unchanged (2 replicas), got %d", len(current.Replicas))
	}
}

// TestMoveTenantGroupShard_LeaderRouting_SelfIsSourceTransferTimeout
// verifies that a leadership transfer that times out fails the move at step
// "leader-transfer" and changes nothing. The transfer can still be active when
// the wait ends, and the leader refuses membership changes until it lapses, so
// going on would record a destination that Raft then turns away; and this node
// is the leader the move would remove.
func TestMoveTenantGroupShard_LeaderRouting_SelfIsSourceTransferTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		host := &fakeRaftHost{leaderID: 1, leaderOK: true, transferNoop: true}
		mve := refusedSelfSourceMove(t, host)
		var lte *LeaderTransferTimeoutError
		if !errors.As(mve, &lte) || lte.ShardID != 10 || lte.FromReplicaID != 1 {
			t.Errorf("cause = %v, want *LeaderTransferTimeoutError for replica 1 of shard 10", mve.Err)
		}
		if len(host.transferCalls) != 2 {
			t.Errorf("expected exactly 2 RequestLeaderTransfer attempts, got %d", len(host.transferCalls))
		}
	})
}

// TestMoveTenantGroupShard_LeaderRouting_SelfIsSourceTransferRefused verifies
// that a transfer the host turns away fails the move the same way.
func TestMoveTenantGroupShard_LeaderRouting_SelfIsSourceTransferRefused(t *testing.T) {
	host := &fakeRaftHost{leaderID: 1, leaderOK: true, transferErr: quicraft.ErrSystemBusy}
	if mve := refusedSelfSourceMove(t, host); !errors.Is(mve, quicraft.ErrSystemBusy) {
		t.Errorf("cause = %v, want quicraft.ErrSystemBusy", mve.Err)
	}
}

// lateLeaderHost is a RaftHost whose group has no known leader until electedAt.
// From then on it answers as the fakeRaftHost it wraps.
type lateLeaderHost struct {
	*fakeRaftHost
	electedAt time.Time
}

func (h *lateLeaderHost) LeaderReplicaID(ctx context.Context, shardID uint64) (uint64, bool, error) {
	if time.Now().Before(h.electedAt) {
		return 0, false, nil
	}
	return h.fakeRaftHost.LeaderReplicaID(ctx, shardID)
}

// TestMoveTenantGroupShard_LeaderRouting_SelfIsSourceLeaderUnknown verifies
// that a move whose source is this node waits for the group's leader and never
// runs here. An election the source wins makes it the replica the move would
// remove while it leads.
func TestMoveTenantGroupShard_LeaderRouting_SelfIsSourceLeaderUnknown(t *testing.T) {
	const election = time.Second

	t.Run("source elected and does not hand over", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			host := &fakeRaftHost{leaderID: 1, leaderOK: true, transferNoop: true}
			mve := selfSourceMove(t, &lateLeaderHost{fakeRaftHost: host, electedAt: time.Now().Add(election)}, host)
			var lte *LeaderTransferTimeoutError
			if mve.Step != "leader-transfer" || !errors.As(mve, &lte) || lte.FromReplicaID != 1 {
				t.Errorf("move = %v, want *LeaderTransferTimeoutError for replica 1 at step leader-transfer", mve)
			}
		})
	})

	t.Run("source elected and hands over", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			host := &fakeRaftHost{leaderID: 1, leaderOK: true}
			mve := selfSourceMove(t, &lateLeaderHost{fakeRaftHost: host, electedAt: time.Now().Add(election)}, host)
			var nle *NotLeaderError
			if mve.Step != "leader-routing" || !errors.As(mve, &nle) || nle.LeaderAddress != "node-b:9100" {
				t.Errorf("move = %v, want *NotLeaderError naming node-b:9100", mve)
			}
			if len(host.transferCalls) != 1 {
				t.Errorf("%d transfer requests, want 1", len(host.transferCalls))
			}
		})
	})

	t.Run("another replica elected", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			host := &fakeRaftHost{leaderID: 2, leaderOK: true}
			mve := selfSourceMove(t, &lateLeaderHost{fakeRaftHost: host, electedAt: time.Now().Add(election)}, host)
			var nle *NotLeaderError
			if mve.Step != "leader-routing" || !errors.As(mve, &nle) || nle.LeaderAddress != "node-b:9100" {
				t.Errorf("move = %v, want *NotLeaderError naming node-b:9100", mve)
			}
			if len(host.transferCalls) != 0 {
				t.Errorf("%d transfer requests, want none", len(host.transferCalls))
			}
		})
	})

	t.Run("no leader elected", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mve := refusedSelfSourceMove(t, &fakeRaftHost{})
			var slt *ShardLeaderTimeoutError
			if !errors.As(mve, &slt) || slt.ShardID != 10 {
				t.Errorf("cause = %v, want *ShardLeaderTimeoutError for shard 10", mve.Err)
			}
		})
	})
}

// TestMoveTenantGroupShard_LeaderRouting_SelfIsSoleVoter verifies that the
// only voter of a dedicated group is not moved off the node that runs it: no
// other replica can take the leadership the move has to take away first.
func TestMoveTenantGroupShard_LeaderRouting_SelfIsSoleVoter(t *testing.T) {
	p := &placement.Placement{
		TenantID: "acme", Database: "db1", ShardID: 10, RF: 1,
		Replicas: []placement.Replica{
			{ReplicaID: 1, NodeID: "node-a:9100", RaftAddr: "node-a:9100", State: placement.ReplicaStateActive},
		},
	}
	store := newTestPlacementStore(t, p)
	host := &fakeRaftHost{leaderID: 1, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-a:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	err := svc.moveTenantGroupShard(context.Background(), RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}, p)
	var mve *RebalanceMoveError
	var sole *RebalanceSoleReplicaError
	if !errors.As(err, &mve) || mve.Step != "leader-transfer" || !errors.As(err, &sole) {
		t.Fatalf("moveTenantGroupShard = %v, want *RebalanceSoleReplicaError at step leader-transfer", err)
	}
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
		t.Errorf("membership changed: %d AddObserver and %d RemoveFollowerNode calls, want none", len(host.observerCalls), len(host.removeCalls))
	}
	current, err := store.Get(context.Background(), p.TenantID, p.Database)
	if err != nil {
		t.Fatalf("store.Get: %v", err)
	}
	if len(current.Replicas) != 1 {
		t.Errorf("placement holds %d replicas, want the 1 it had", len(current.Replicas))
	}
}

// refusedSelfSourceMove runs selfSourceMove on host and fails unless the move
// stopped at the leadership transfer.
func refusedSelfSourceMove(t *testing.T, host *fakeRaftHost) *RebalanceMoveError {
	t.Helper()
	mve := selfSourceMove(t, host, host)
	if mve.Step != "leader-transfer" {
		t.Fatalf("moveTenantGroupShard = %v, want *RebalanceMoveError at step leader-transfer", mve)
	}
	return mve
}

// selfSourceMove moves a replica off node-a, which runs the move on host, and
// returns the refusal. calls is the fake that records host's requests. It
// fails unless the move left the placement and the membership unchanged.
func selfSourceMove(t *testing.T, host RaftHost, calls *fakeRaftHost) *RebalanceMoveError {
	t.Helper()
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-a:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	if len(calls.observerCalls) != 0 || len(calls.removeCalls) != 0 {
		t.Errorf("membership changed: %d AddObserver and %d RemoveFollowerNode calls, want none", len(calls.observerCalls), len(calls.removeCalls))
	}
	current, gerr := store.Get(context.Background(), p.TenantID, p.Database)
	if gerr != nil {
		t.Fatalf("store.Get: %v", gerr)
	}
	if len(current.Replicas) != 2 {
		t.Errorf("placement holds %d replicas, want the 2 it had", len(current.Replicas))
	}
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("moveTenantGroupShard = %v, want *RebalanceMoveError", err)
	}
	return mve
}

// ---------------------------------------------------------------------------
// moveTenantGroupShard: leader routing from a node outside the group
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_LeaderRouting_NonMemberAvoidsGuessingTheSource is
// the direct regression test for the false "forwarding loop" bug: a MOVE
// submitted to (or forwarded to) a node that holds no replica of the
// dedicated group at all must never be routed to the MOVE's own source
// replica. Guessing the source is the one guess certain to risk a SECOND
// forwarding hop: if that guessed source also happens to be the group's
// current leader, resolveMoveLeader's own self-source transfer (see
// TestMoveTenantGroupShard_LeaderRouting_TransfersAwayWhenSelfIsSource)
// fires on the very next hop and needs a hop of its own to reach the new
// leader -- two hops where forwardToLeader's old single-hop guard rejected
// the second as a false loop. This was observed directly in practice. See
// resolveMoveLeader's doc comment, case 2.
func TestMoveTenantGroupShard_LeaderRouting_NonMemberAvoidsGuessingTheSource(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	// node-z hosts no replica of this group at all.
	host := &fakeRaftHost{leaderID: 1, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-z:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	// node-a (replica 1) is the MOVE's source; host.leaderID: 1 means node-a
	// would ALSO be reported as the current leader if anyone asked it --
	// precisely the worst case the comment describes. The guess must still
	// land on node-b, never node-a.
	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	if err == nil {
		t.Fatal("expected NotLeaderError")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected wrapped *NotLeaderError, got %T", errors.Unwrap(err))
	}
	if nle.LeaderAddress != "node-b:9100" {
		t.Errorf("LeaderAddress = %q, want node-b:9100 (never the MOVE's source)", nle.LeaderAddress)
	}

	// A non-member host has no local Raft state to consult, and none of
	// this must have been attempted while merely picking a forwarding
	// target.
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 || len(host.transferCalls) != 0 {
		t.Error("no Raft calls expected when guessing a forwarding target")
	}
}

// TestMoveTenantGroupShard_LeaderRouting_NonMemberFallsBackWhenSourceIsOnlyReplica
// verifies the one case where there is no alternative to guess: an RF=1
// dedicated group, where the sole replica IS the MOVE's source by
// definition. resolveMoveLeader falls back to resolveGroupLeader's ordinary
// guess (that replica itself), unchanged from before this fix -- see
// resolveMoveLeader's doc comment, case 2's final paragraph.
func TestMoveTenantGroupShard_LeaderRouting_NonMemberFallsBackWhenSourceIsOnlyReplica(t *testing.T) {
	p := &placement.Placement{
		TenantID: "acme", Database: "db1", ShardID: 10, RF: 1,
		Replicas: []placement.Replica{
			{ReplicaID: 1, NodeID: "node-a:9100", RaftAddr: "node-a:9100", DataRoot: "/data"},
		},
	}
	store := newTestPlacementStore(t, p)

	host := &fakeRaftHost{leaderID: 1, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-z:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	if err == nil {
		t.Fatal("expected NotLeaderError")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected wrapped *NotLeaderError, got %T", errors.Unwrap(err))
	}
	if nle.LeaderAddress != "node-a:9100" {
		t.Errorf("LeaderAddress = %q, want node-a:9100 (no alternative replica exists)", nle.LeaderAddress)
	}
}

// ---------------------------------------------------------------------------
// moveTenantGroupShard: key delivery failure is non-fatal
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_KeyDeliveryFailure_NonFatal verifies that, exactly
// like DatabaseService.scaleUp, a key-delivery failure for the MOVE
// destination is logged and does NOT fail the call: the destination's own
// TenantShardReconciler pulls the key independently once its placement view
// catches up. This is a deliberate behavior change from the move's old
// key-delivery-is-fatal semantics, which predates observer-first admission
// and could never have worked anyway once placement-put was correctly
// reordered to precede key delivery (see addObserverReplica's doc comment).
func TestMoveTenantGroupShard_KeyDeliveryFailure_NonFatal(t *testing.T) {
	t.Parallel()

	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	deliverErr := errors.New("HPKE seal failed")
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
		keyDeliverer: &fakeKeyDeliverer{
			deliverFn: func(_ context.Context, _ *placement.Placement, _ *seal.StorageBarrier, _ string) error {
				return deliverErr
			},
		},
		barrierLookup: &fakeBarrierLookup{
			getFn: func(_ string) (*seal.TenantBarrier, error) {
				return nil, errors.New("barrier not found")
			},
		},
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	if err := svc.moveTenantGroupShard(context.Background(), move, p); err != nil {
		t.Fatalf("unexpected error (key-delivery failure must be non-fatal): %v", err)
	}

	// The move must still have completed: dst admitted as observer, src
	// evicted, placement fully updated.
	if len(host.observerCalls) != 1 {
		t.Errorf("expected 1 AddObserver call, got %d", len(host.observerCalls))
	}
	if len(host.removeCalls) != 1 {
		t.Errorf("expected 1 RemoveFollowerNode call, got %d", len(host.removeCalls))
	}
	current, getErr := store.Get(context.Background(), p.TenantID, p.Database)
	if getErr != nil {
		t.Fatalf("store.Get: %v", getErr)
	}
	if len(current.Replicas) != 2 {
		t.Fatalf("expected 2 replicas after move, got %d", len(current.Replicas))
	}
}

// ---------------------------------------------------------------------------
// moveTenantGroupShard: AddObserver failure
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_AddObserverFailure verifies a failing AddObserver
// fails the whole MOVE with step "add-observer", wrapping the underlying
// error, and that the placement-put for the destination (which happens
// BEFORE AddObserver is attempted) has already been persisted -- mirroring
// DatabaseService.scaleUp's identical AddObserver-failure contract.
func TestMoveTenantGroupShard_AddObserverFailure(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	addErr := errors.New("shard not yet started")
	host := &fakeRaftHost{leaderID: 2, leaderOK: true, observerErr: addErr}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	if err == nil {
		t.Fatal("expected error from AddObserver failure")
	}
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("expected *RebalanceMoveError, got %T", err)
	}
	if mve.Step != "add-observer" {
		t.Fatalf("expected step add-observer, got %q", mve.Step)
	}
	if !errors.Is(err, addErr) {
		t.Fatal("expected underlying addErr")
	}
	if len(host.observerCalls) != 1 {
		t.Errorf("expected 1 AddObserver attempt, got %d", len(host.observerCalls))
	}
	if len(host.removeCalls) != 0 {
		t.Error("RemoveFollowerNode must not be attempted when AddObserver fails")
	}

	// Placement-put for the destination already committed before the failed
	// AddObserver call.
	current, gerr := store.Get(context.Background(), p.TenantID, p.Database)
	if gerr != nil {
		t.Fatalf("store.Get: %v", gerr)
	}
	if len(current.Replicas) != 3 {
		t.Fatalf("expected dst already persisted (3 replicas), got %d", len(current.Replicas))
	}
}

// ---------------------------------------------------------------------------
// moveTenantGroupShard: add-placement failure
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_AddPlacementFailure verifies a failing
// placement-put for the destination fails the whole MOVE with step
// "add-placement" and never attempts AddObserver.
func TestMoveTenantGroupShard_AddPlacementFailure(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)

	kv := &failingPutKV{inner: newMemPlacementKV()}
	store, err := placement.NewStore(kv)
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	if putErr := store.Put(context.Background(), p); putErr != nil {
		t.Fatalf("initial Put: %v", putErr)
	}
	kv.failPut = true

	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err = svc.moveTenantGroupShard(context.Background(), move, p)
	if err == nil {
		t.Fatal("expected error from add-placement failure")
	}
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("expected *RebalanceMoveError, got %T", err)
	}
	if mve.Step != "add-placement" {
		t.Fatalf("expected step add-placement, got %q", mve.Step)
	}
	if len(host.observerCalls) != 0 {
		t.Error("AddObserver must not be attempted when the placement-put fails")
	}
}

// failingPutKV wraps memPlacementKV and rejects Put when failPut is set
// (every subsequent call) or when failOnPutN matches the 1-indexed call
// number of this Put invocation, and rejects Scan when failScan is set.
type failingPutKV struct {
	inner      *memPlacementKV
	failPut    bool
	failScan   bool
	putCount   int
	failOnPutN int
}

func (f *failingPutKV) Put(ctx context.Context, key string, value []byte) error {
	f.putCount++
	if f.failPut || (f.failOnPutN > 0 && f.putCount == f.failOnPutN) {
		return errors.New("kv: storage full")
	}
	return f.inner.Put(ctx, key, value)
}

func (f *failingPutKV) Get(ctx context.Context, key string) ([]byte, error) {
	return f.inner.Get(ctx, key)
}

func (f *failingPutKV) Delete(ctx context.Context, key string) error {
	return f.inner.Delete(ctx, key)
}

func (f *failingPutKV) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	if f.failScan {
		return errors.New("kv: scan unavailable")
	}
	return f.inner.Scan(ctx, prefix, fn)
}

// CompareAndSwap applies the identical fault-injection rules as Put: every
// call addObserverReplica/removeReplicaFromGroup make against placement now
// goes through CompareAndSwapPlacement rather than a bare Put, so this
// double's "placement write fails" behavior must be reachable from both.
func (f *failingPutKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	f.putCount++
	if f.failPut || (f.failOnPutN > 0 && f.putCount == f.failOnPutN) {
		return false, errors.New("kv: storage full")
	}
	return f.inner.CompareAndSwap(ctx, key, expected, next)
}

// ---------------------------------------------------------------------------
// moveTenantGroupShard: remove-placement failure
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_RemovePlacementFailure verifies a failing
// placement-put for the source removal fails the whole MOVE with step
// "remove-placement", after the destination has already been successfully
// admitted (add-placement + AddObserver both already succeeded).
func TestMoveTenantGroupShard_RemovePlacementFailure(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)

	kv := &failingPutKV{inner: newMemPlacementKV()}
	store, err := placement.NewStore(kv)
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	if putErr := store.Put(context.Background(), p); putErr != nil { // put #1: initial seed
		t.Fatalf("initial Put: %v", putErr)
	}
	kv.failOnPutN = 3 // put #2 (add dst) succeeds; put #3 (the snapshot fence before evicting src) fails.

	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err = svc.moveTenantGroupShard(context.Background(), move, p)
	if err == nil {
		t.Fatal("expected error from remove-placement failure")
	}
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("expected *RebalanceMoveError, got %T", err)
	}
	if mve.Step != "remove-placement" {
		t.Fatalf("expected step remove-placement, got %q", mve.Step)
	}
	if len(host.observerCalls) != 1 {
		t.Errorf("expected dst already admitted (1 AddObserver call), got %d", len(host.observerCalls))
	}
	if len(host.removeCalls) != 0 {
		t.Error("RemoveFollowerNode must not be attempted when the remove placement-put fails")
	}
}

// TestMoveTenantGroupShard_RemovePlacementFailureAfterEviction verifies a
// placement write failing after the source's Raft eviction still fails the
// MOVE with step "remove-placement": the eviction ran exactly once, and the
// source is left listed for the caller to retry rather than reported moved.
func TestMoveTenantGroupShard_RemovePlacementFailureAfterEviction(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)

	kv := &failingPutKV{inner: newMemPlacementKV()}
	store, err := placement.NewStore(kv)
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	if putErr := store.Put(context.Background(), p); putErr != nil { // put #1: initial seed
		t.Fatalf("initial Put: %v", putErr)
	}
	kv.failOnPutN = 4 // #2 add dst, #3 snapshot fence, #4 drop src after the eviction.

	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err = svc.moveTenantGroupShard(context.Background(), move, p)
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("expected *RebalanceMoveError, got %T (%v)", err, err)
	}
	if mve.Step != "remove-placement" {
		t.Fatalf("expected step remove-placement, got %q", mve.Step)
	}
	if len(host.removeCalls) != 1 || host.removeCalls[0].replicaID != 1 {
		t.Fatalf("removeCalls = %+v, want exactly 1 eviction of src replica 1", host.removeCalls)
	}
	current, getErr := store.Get(context.Background(), p.TenantID, p.Database)
	if getErr != nil {
		t.Fatalf("store.Get: %v", getErr)
	}
	if _, ok := current.ReplicaForNode("node-a:9100"); !ok {
		t.Error("src must still be listed when its placement drop failed")
	}
}

// TestMoveTenantGroupShard_EvictsSourceBeforeDroppingPlacement verifies the
// MOVE evicts the source from Raft while the placement still lists it. The
// placement is what stops the source's shard, and in a two-voter group the
// removal commits only with the source's own vote.
func TestMoveTenantGroupShard_EvictsSourceBeforeDroppingPlacement(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	srcListed := false
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	host.onRemove = func() {
		current, err := store.Get(context.Background(), p.TenantID, p.Database)
		if err != nil {
			t.Errorf("store.Get during eviction: %v", err)
			return
		}
		_, srcListed = current.ReplicaForNode("node-a:9100")
	}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	if err := svc.moveTenantGroupShard(context.Background(), move, p); err != nil {
		t.Fatalf("moveTenantGroupShard: %v", err)
	}
	if len(host.removeCalls) != 1 {
		t.Fatalf("removeCalls = %+v, want exactly 1", host.removeCalls)
	}
	if !srcListed {
		t.Error("src was dropped from the placement before its Raft eviction")
	}
	current, err := store.Get(context.Background(), p.TenantID, p.Database)
	if err != nil {
		t.Fatalf("store.Get: %v", err)
	}
	if _, ok := current.ReplicaForNode("node-a:9100"); ok {
		t.Error("src must be dropped from the placement once evicted")
	}
}

// ---------------------------------------------------------------------------
// moveTenantGroupShard: RemoveFollowerNode failure
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_RemoveNodeFailure verifies a failing
// RemoveFollowerNode fails the whole MOVE with step "remove-node" and leaves
// the source in the placement: the placement is what stops the source's
// shard, and the source must keep running -- and voting -- while it is still
// a member of the group (see removeReplicaFromGroup). Mirrors
// DatabaseService.scaleDown's identical contract.
func TestMoveTenantGroupShard_RemoveNodeFailure(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	removeErr := errors.New("config change rejected")
	host := &fakeRaftHost{leaderID: 2, leaderOK: true, removeErr: removeErr}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	if err == nil {
		t.Fatal("expected error from RemoveFollowerNode failure")
	}
	var mve *RebalanceMoveError
	if !errors.As(err, &mve) {
		t.Fatalf("expected *RebalanceMoveError, got %T", err)
	}
	if mve.Step != "remove-node" {
		t.Fatalf("expected step remove-node, got %q", mve.Step)
	}
	if !errors.Is(err, removeErr) {
		t.Fatal("expected underlying removeErr")
	}

	// The destination is admitted, and the source is still listed: Raft
	// never evicted it, so dropping it from the placement would stop a
	// replica the group still counts toward its quorum.
	current, getErr := store.Get(context.Background(), p.TenantID, p.Database)
	if getErr != nil {
		t.Fatalf("store.Get: %v", getErr)
	}
	if len(current.Replicas) != 3 {
		t.Fatalf("expected 3 replicas (src kept, dst added), got %d", len(current.Replicas))
	}
	foundDst, foundSrc := false, false
	for _, r := range current.Replicas {
		switch r.NodeID {
		case "node-c:9100":
			foundDst = true
		case "node-a:9100":
			foundSrc = true
		}
	}
	if !foundDst {
		t.Error("dst replica should be present in updated placement")
	}
	if !foundSrc {
		t.Error("src replica must stay in the placement while it is still a Raft member")
	}
}

// ---------------------------------------------------------------------------
// moveTenantGroupShard: happy path (observer-first, no key delivery configured)
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_HappyPath_NoKeyDelivery verifies the full,
// correct MOVE sequence: the destination is admitted via AddObserver (NEVER
// a voter add), the source is evicted via RemoveFollowerNode, and the final
// placement reflects dst-in/src-out with the destination recorded as
// placement.ReplicaStateObserver (promotion to a full voter happens
// asynchronously via TenantShardReconciler, off this request path).
func TestMoveTenantGroupShard_HappyPath_NoKeyDelivery(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	if err := svc.moveTenantGroupShard(context.Background(), move, p); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify the destination was admitted as a non-voting OBSERVER, never a
	// voter (host.requestAddNodeFn from hostForMove is never wired to be
	// called by moveTenantGroupShard at all).
	if len(host.observerCalls) != 1 {
		t.Fatalf("AddObserver called %d times, want 1", len(host.observerCalls))
	}
	oc := host.observerCalls[0]
	if oc.shardID != 10 {
		t.Errorf("AddObserver: want shardID 10, got %d", oc.shardID)
	}
	if oc.replicaID != 3 { // max(1,2)+1
		t.Errorf("AddObserver: want replicaID 3, got %d", oc.replicaID)
	}
	if oc.raftAddr != "node-c:9100" {
		t.Errorf("AddObserver: want addr node-c:9100, got %q", oc.raftAddr)
	}

	if len(host.removeCalls) != 1 {
		t.Fatalf("RemoveFollowerNode called %d times, want 1", len(host.removeCalls))
	}
	rc := host.removeCalls[0]
	if rc.shardID != 10 {
		t.Errorf("RemoveFollowerNode: want shardID 10, got %d", rc.shardID)
	}
	if rc.replicaID != 1 { // node-a:9100 is replicaID 1
		t.Errorf("RemoveFollowerNode: want replicaID 1 (src), got %d", rc.replicaID)
	}

	// Verify placement updated: dst in (as an observer), src out.
	current, err := store.Get(context.Background(), p.TenantID, p.Database)
	if err != nil {
		t.Fatalf("store.Get: %v", err)
	}
	if current.RF != 2 {
		t.Errorf("want RF 2 after move, got %d", current.RF)
	}
	foundDst, foundSrc := false, false
	for _, r := range current.Replicas {
		if r.NodeID == "node-c:9100" {
			foundDst = true
			// DataRoot MUST be empty, never copied from an existing replica
			// (e.g. the source's "/data" fixture value below): the
			// destination resolves its own local volume-pool root via
			// LocalRootResolver, exactly like a scale-up observer
			// (placement.Scheduler.PlaceAdditional). See moveTenantGroupShard's
			// step-3 doc comment.
			if r.DataRoot != "" {
				t.Errorf("dst DataRoot = %q, want empty string", r.DataRoot)
			}
			if r.State != placement.ReplicaStateObserver {
				t.Errorf("dst State = %v, want ReplicaStateObserver", r.State)
			}
		}
		if r.NodeID == "node-a:9100" {
			foundSrc = true
		}
	}
	if !foundDst {
		t.Error("dst node-c:9100 missing from updated placement")
	}
	if foundSrc {
		t.Error("src node-a:9100 still present in updated placement")
	}
}

// movingFence answers a *volume.TenantMovingReplicaError for every call
// from the refuseFrom'th on (1-based), nil before it, counting the calls.
type movingFence struct {
	calls      int
	refuseFrom int
}

func (f *movingFence) fence(_ context.Context, tenantID string) error {
	f.calls++
	if f.calls >= f.refuseFrom {
		return &volume.TenantMovingReplicaError{TenantID: tenantID, FromPool: "fast", ToPool: "slow", State: volume.MoveStateCopying}
	}
	return nil
}

// TestMoveTenantGroupShard_MoveFence_RefusesMovingTenant: a rebalance MOVE
// of a tenant with a volume pool move journal is refused before any
// placement write or membership change (round 3 P1 2).
func TestMoveTenantGroupShard_MoveFence_RefusesMovingTenant(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	fence := &movingFence{refuseFrom: 1}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		moveFence:      fence.fence,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	var moving *volume.TenantMovingReplicaError
	if !errors.As(err, &moving) {
		t.Fatalf("moveTenantGroupShard = %v, want *volume.TenantMovingReplicaError", err)
	}
	var rme *RebalanceMoveError
	if !errors.As(err, &rme) || rme.Step != "volume-move" {
		t.Fatalf("moveTenantGroupShard = %v, want a RebalanceMoveError at step volume-move", err)
	}
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
		t.Fatalf("membership changed: %d adds, %d removes; want none", len(host.observerCalls), len(host.removeCalls))
	}
	current, gerr := store.Get(context.Background(), p.TenantID, p.Database)
	if gerr != nil {
		t.Fatalf("store.Get: %v", gerr)
	}
	if len(current.Replicas) != len(p.Replicas) || current.RF != p.RF {
		t.Fatalf("placement written: %d replicas RF %d, want %d replicas RF %d", len(current.Replicas), current.RF, len(p.Replicas), p.RF)
	}
}

// TestMoveTenantGroupShard_MoveFence_AdmittedMidMoveKeepsSource: a move
// admitted after the destination was added refuses the source removal, so
// the replica the journal recorded is not removed.
func TestMoveTenantGroupShard_MoveFence_AdmittedMidMoveKeepsSource(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	fence := &movingFence{refuseFrom: 2}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		moveFence:      fence.fence,
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	var moving *volume.TenantMovingReplicaError
	if !errors.As(err, &moving) {
		t.Fatalf("moveTenantGroupShard = %v, want *volume.TenantMovingReplicaError", err)
	}
	if len(host.observerCalls) != 1 {
		t.Fatalf("AddObserver called %d times, want 1", len(host.observerCalls))
	}
	if len(host.removeCalls) != 0 {
		t.Fatalf("RemoveFollowerNode called %d times, want 0", len(host.removeCalls))
	}
	current, gerr := store.Get(context.Background(), p.TenantID, p.Database)
	if gerr != nil {
		t.Fatalf("store.Get: %v", gerr)
	}
	if _, ok := findReplicaByAddr(current, "node-a:9100"); !ok {
		t.Fatal("source node-a:9100 removed from the placement; want it kept")
	}
}

func TestWithRebalanceMoveFence_SetsField(t *testing.T) {
	fence := &movingFence{refuseFrom: 1}
	svc, ok := NewRebalanceService(hostForMove(t), WithRebalanceMoveFence(fence.fence)).(*RebalanceService)
	if !ok {
		t.Fatal("NewRebalanceService did not return *RebalanceService")
	}
	if svc.moveFence == nil {
		t.Fatal("moveFence not set by WithRebalanceMoveFence")
	}
	if err := svc.checkMoveFence(context.Background(), "acme"); err == nil {
		t.Fatal("checkMoveFence = nil, want the fence's refusal")
	}
	if err := (&RebalanceService{}).checkMoveFence(context.Background(), "acme"); err != nil {
		t.Fatalf("checkMoveFence with no fence = %v, want nil", err)
	}
}

// guardedMemPlacementKV adds the multi-guard batch the production system KV
// (lifecycle's guardedKVStoreAdapter) offers to memPlacementKV: every guard
// evaluated and every write applied under one lock, a nil guard value
// meaning "the key must be absent".
type guardedMemPlacementKV struct{ *memPlacementKV }

func (g guardedMemPlacementKV) PutAllIfAllUnchanged(_ context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, gd := range guards {
		v, ok := g.data[gd.Key]
		if gd.Value == nil {
			if ok {
				return false, nil
			}
			continue
		}
		if !ok || !bytes.Equal(v, gd.Value) {
			return false, nil
		}
	}
	for _, w := range writes {
		if w.Delete {
			delete(g.data, w.Key)
			continue
		}
		g.data[w.Key] = append([]byte(nil), w.Value...)
	}
	return true, nil
}

// newMoveFencedPlacementStore builds the placement store lifecycle builds:
// replica additions fenced on the tenant's move journal key.
func newMoveFencedPlacementStore(t *testing.T, placements ...*placement.Placement) (*placement.Store, *memPlacementKV) {
	t.Helper()
	kv := newMemPlacementKV()
	store, err := placement.NewStore(guardedMemPlacementKV{kv}, placement.WithReplicaAddFence(volume.MoveKey,
		func(tenantID string, journal []byte) error {
			var m volume.Move
			_ = json.Unmarshal(journal, &m)
			return &volume.TenantMovingReplicaError{TenantID: tenantID, FromPool: m.FromPool, ToPool: m.ToPool, State: m.State}
		}))
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	for _, p := range placements {
		if err := store.Put(context.Background(), p); err != nil {
			t.Fatalf("placement.Store.Put: %v", err)
		}
	}
	return store, kv
}

// admitAfterFenceRead is a move fence read that finds no move (the caller
// passes it) after which MoveTenant admits the tenant's journal: the
// round 4 P1 3 / round 5 P1 2 interleaving, where only the placement
// write's own guard can still refuse the replica.
func admitAfterFenceRead(kv *memPlacementKV) func(context.Context, string) error {
	return func(_ context.Context, tenantID string) error {
		journal, _ := json.Marshal(volume.Move{TenantID: tenantID, FromPool: "fast", ToPool: "slow", State: volume.MoveStateAdmitted})
		kv.mu.Lock()
		kv.data[volume.MoveKey(tenantID)] = journal
		kv.mu.Unlock()
		return nil
	}
}

func TestScaleForTenant_ScaleUp_JournalAdmittedAfterFenceReadRefusedAtPlacementWrite(t *testing.T) {
	host := &fakeRaftHost{leaderOK: true}
	svc, plain, quotas := newScaleDatabaseService(t, healthyNodes("n1", "n2", "n3", "n4", "n5"),
		&quota.Quotas{MaxReplicasPerGroup: 10, MaxTotalReplicas: 100}, host)
	createScaleDB(t, svc, "db1", 2)
	p, err := plain.Get(scaleCtx(), scaleTenantID, "db1")
	if err != nil {
		t.Fatalf("placement Get: %v", err)
	}
	store, kv := newMoveFencedPlacementStore(t, p)
	svc.placementStore = store
	svc.moveFence = admitAfterFenceRead(kv)
	netRaft, netTotal := quotas.incRaft-quotas.decRaft, quotas.incTotal-quotas.decTotal

	_, err = svc.ScaleForTenant(scaleCtx(), "db1", 3)
	var moving *volume.TenantMovingReplicaError
	if !errors.As(err, &moving) || moving.State != volume.MoveStateAdmitted {
		t.Fatalf("ScaleForTenant = %v, want the placement write's *volume.TenantMovingReplicaError", err)
	}
	if len(host.observerCalls) != 0 {
		t.Fatalf("AddObserver called %d times, want 0", len(host.observerCalls))
	}
	got, err := store.Get(scaleCtx(), scaleTenantID, "db1")
	if err != nil {
		t.Fatalf("placement Get: %v", err)
	}
	if got.RF != 2 || len(got.Replicas) != 2 {
		t.Fatalf("placement RF=%d replicas=%d, want 2/2", got.RF, len(got.Replicas))
	}
	if quotas.incRaft-quotas.decRaft != netRaft || quotas.incTotal-quotas.decTotal != netTotal {
		t.Fatalf("replica quota net raft %d->%d total %d->%d, want the refused replica released",
			netRaft, quotas.incRaft-quotas.decRaft, netTotal, quotas.incTotal-quotas.decTotal)
	}
}

func TestMoveTenantGroupShard_JournalAdmittedAfterFenceReadRefusedAtPlacementWrite(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store, kv := newMoveFencedPlacementStore(t, p)
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		moveFence:      admitAfterFenceRead(kv),
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	var moving *volume.TenantMovingReplicaError
	if !errors.As(err, &moving) || moving.State != volume.MoveStateAdmitted {
		t.Fatalf("moveTenantGroupShard = %v, want the placement write's *volume.TenantMovingReplicaError", err)
	}
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
		t.Fatalf("AddObserver %d / RemoveFollowerNode %d calls, want 0/0", len(host.observerCalls), len(host.removeCalls))
	}
	current, err := store.Get(context.Background(), p.TenantID, p.Database)
	if err != nil {
		t.Fatalf("store.Get: %v", err)
	}
	if _, ok := findReplicaByAddr(current, "node-a:9100"); !ok {
		t.Fatal("source node-a:9100 removed from the placement; want it kept")
	}
	if _, ok := findReplicaByAddr(current, "node-c:9100"); ok {
		t.Fatal("destination node-c:9100 placed while the move is journalled")
	}
}

// TestMoveTenantGroupShard_PlacementBeforeKeyDeliveryBeforeAddObserverOrdering
// verifies the step ordering: the placement update (dst added) is persisted
// BEFORE the tenant barrier key is delivered, which in turn happens before
// the Raft AddObserver call -- reusing the SAME ordering fakes
// (orderingPlacementKV / orderedKeyDistributor) database_service_scale_test.go
// uses to pin scale-up's identical ordering contract, since both now share
// the addObserverReplica helper. This is the direct regression test for the
// ordering defect fixed in moveTenantGroupShard (placement-before-key-
// delivery; the receiver's placement gate rejects a key delivered before its
// own copy of the placement table lists the destination replica).
func TestMoveTenantGroupShard_PlacementBeforeKeyDeliveryBeforeAddObserverOrdering(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)

	log := &stepLog{}
	store, err := placement.NewStore(&orderingPlacementKV{memPlacementKV: newMemPlacementKV(), log: log})
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	if putErr := store.Put(context.Background(), p); putErr != nil {
		t.Fatalf("initial Put: %v", putErr)
	}
	// The initial seed put is irrelevant to this assertion; reset the log.
	log.mu.Lock()
	log.steps = nil
	log.mu.Unlock()

	host := &fakeRaftHost{leaderID: 2, leaderOK: true, onObserver: func() { log.record("add-node") }}
	dist := &orderedKeyDistributor{log: log}
	tb := newTestTenantBarrier(t, "acme")
	lookup := &fakeTenantBarrierLookup{tb: tb}

	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		logger:         testLogger(),
		keyDeliverer:   dist,
		barrierLookup:  lookup,
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	if err := svc.moveTenantGroupShard(context.Background(), move, p); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := log.snapshot()
	// The remove-src placement-put also records "placement-put", so at least
	// 3 steps are expected; only the first 3 (dst admission) are asserted.
	if len(got) < 3 {
		t.Fatalf("step log = %v, want at least 3 steps", got)
	}
	if got[0] != "placement-put" || got[1] != "key-delivery" || got[2] != "add-node" {
		t.Fatalf("step order = %v, want [placement-put key-delivery add-node ...]", got)
	}
}

// ---------------------------------------------------------------------------
// ExecuteRebalance: generic shard unchanged when no placement store
// ---------------------------------------------------------------------------

func TestExecuteRebalance_GenericShard_NoPlacementStore(t *testing.T) {
	// No placementStore wired → generic path.
	svc := NewRebalanceService(newMovingHost())
	result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{
		Moves: []RebalanceMovePlan{moveOff(moveNode2)},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.MovesCompleted != 1 {
		t.Fatalf("expected 1 completed generic move, got %d", result.MovesCompleted)
	}
	if result.MovesFailed != 0 {
		t.Fatalf("expected 0 failed moves, got %d", result.MovesFailed)
	}
}

// ---------------------------------------------------------------------------
// ExecuteRebalance: dedicated-tenant shard routed through moveTenantGroupShard
// ---------------------------------------------------------------------------

func TestExecuteRebalance_DedicatedTenantShard_SuccessfulMove(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	raftHost := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := NewRebalanceService(hostForMove(t),
		WithRebalancePlacementStore(store),
		WithRebalanceSelfNodeID("node-b:9100"),
		WithRebalanceRaftHost(raftHost),
	)
	result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{
		Moves: []RebalanceMovePlan{
			{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.MovesCompleted != 1 {
		t.Fatalf("expected 1 completed tenant move, got %d", result.MovesCompleted)
	}
	if result.MovesFailed != 0 {
		t.Fatalf("expected 0 failed, got %d", result.MovesFailed)
	}
	if len(raftHost.observerCalls) != 1 || len(raftHost.removeCalls) != 1 {
		t.Errorf("expected observer-first admit + remove, got %d observer / %d remove calls",
			len(raftHost.observerCalls), len(raftHost.removeCalls))
	}
}

func TestExecuteRebalance_DedicatedTenantShard_FailureCounted(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	raftHost := &fakeRaftHost{leaderID: 2, leaderOK: true, observerErr: errors.New("add failed")}
	svc := NewRebalanceService(hostForMove(t),
		WithRebalancePlacementStore(store),
		WithRebalanceSelfNodeID("node-b:9100"),
		WithRebalanceRaftHost(raftHost),
	)
	result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{
		Moves: []RebalanceMovePlan{
			{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.MovesFailed != 1 {
		t.Fatalf("expected 1 failed tenant move, got %d", result.MovesFailed)
	}
	if result.MovesCompleted != 0 {
		t.Fatalf("expected 0 completed, got %d", result.MovesCompleted)
	}
	// The report names the failed move, the phase it failed in and why, so
	// an operator reading moves_failed=1 is not left guessing.
	if len(result.Failures) != 1 {
		t.Fatalf("expected 1 failure entry, got %+v", result.Failures)
	}
	f := result.Failures[0]
	if f.ShardID != 10 || f.FromNode != "node-a:9100" || f.ToNode != "node-c:9100" ||
		f.Step != "add-observer" || !strings.Contains(f.Error, "add failed") {
		t.Fatalf("failure entry = %+v, want shard 10 node-a -> node-c step add-observer carrying the cause", f)
	}
}

// ---------------------------------------------------------------------------
// ExecuteRebalance: mixed moves (one tenant, one generic)
// ---------------------------------------------------------------------------

func TestExecuteRebalance_MixedMoves(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)

	// The shared shard's move goes through the generic Host; the
	// dedicated-tenant path (shard 10) goes through raftHost's
	// AddObserver/RemoveFollowerNode.
	host := newMovingHost()
	svc := NewRebalanceService(host,
		WithRebalancePlacementStore(store),
		WithRebalanceSelfNodeID("node-b:9100"),
		WithRebalanceRaftHost(&fakeRaftHost{leaderID: 2, leaderOK: true}),
	)
	result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{
		Moves: []RebalanceMovePlan{
			// Dedicated-tenant move.
			{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"},
			// Shared shard move.
			moveOff(moveNode2),
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.MovesCompleted != 2 {
		t.Fatalf("expected 2 completed moves, got %d", result.MovesCompleted)
	}
	if result.MovesFailed != 0 {
		t.Fatalf("expected 0 failures, got %d", result.MovesFailed)
	}
	if len(host.ops) != 3 {
		t.Fatalf("operations on the shared shard = %v, want add, promote and remove", host.ops)
	}
}

// TestExecuteRebalance_SharedRoutingAfterDedicatedMove pins that a shared
// shard led elsewhere redirects the call only while no dedicated move has
// changed anything: past that, a redirect would lose the dedicated result.
func TestExecuteRebalance_SharedRoutingAfterDedicatedMove(t *testing.T) {
	for _, tc := range []struct {
		name      string
		from      string
		redirects bool
	}{
		{"dedicated move completed", "node-a:9100", false},
		{"dedicated move refused before a change", "node-z:9100", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := newMovingHost()
			host.leader = 3
			svc := NewRebalanceService(host,
				WithRebalancePlacementStore(newTestPlacementStore(t, newTestPlacement("acme", "db1", 10))),
				WithRebalanceSelfNodeID("node-b:9100"),
				WithRebalanceRaftHost(&fakeRaftHost{leaderID: 2, leaderOK: true}),
			)
			result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{
				Moves: []RebalanceMovePlan{
					{ShardID: 10, FromNode: tc.from, ToNode: "node-c:9100"},
					moveOff(moveNode2),
				},
			})
			if tc.redirects {
				var nle *NotLeaderError
				if !errors.As(err, &nle) || nle.LeaderAddress != moveNode3 {
					t.Fatalf("ExecuteRebalance = (%+v, %v), want *NotLeaderError naming %s", result, err, moveNode3)
				}
				return
			}
			if err != nil || result.MovesCompleted != 1 || len(result.Failures) != 1 || result.Failures[0].Step != "leader-routing" {
				t.Fatalf("ExecuteRebalance = (%+v, %v), want the dedicated move completed and a leader-routing failure", result, err)
			}
		})
	}
}

// TestExecuteRebalance_RoutingAfterAFailedTransfer verifies that a move whose
// leadership transfer failed stays in the result when a later move needs
// another node. The node a forwarded call reaches would not report the
// failure: only the leader that is the source makes the transfer.
func TestExecuteRebalance_RoutingAfterAFailedTransfer(t *testing.T) {
	elsewhere := newTestPlacement("acme", "db2", 11)
	for i, addr := range []string{"node-x:9100", "node-y:9100"} {
		elsewhere.Replicas[i].NodeID, elsewhere.Replicas[i].RaftAddr = addr, addr
	}
	dedicatedFails := RebalanceMovePlan{ShardID: 10, FromNode: "node-b:9100", ToNode: "node-c:9100"}
	dedicatedRoutes := RebalanceMovePlan{ShardID: 11, FromNode: "node-x:9100", ToNode: "node-c:9100"}

	for _, tc := range []struct {
		name   string
		leader uint64 // of the shared shard
		moves  []RebalanceMovePlan
	}{
		{"dedicated, then shared", 3, []RebalanceMovePlan{dedicatedFails, moveOff(moveNode2)}},
		{"dedicated, then dedicated", 3, []RebalanceMovePlan{dedicatedFails, dedicatedRoutes}},
		{"shared, then dedicated", 1, []RebalanceMovePlan{moveOff(moveNode1), dedicatedRoutes}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := newMovingHost()
			host.leader = tc.leader
			host.failOp["transfer"] = quicraft.ErrSystemBusy
			svc := NewRebalanceService(host,
				WithRebalancePlacementStore(newTestPlacementStore(t, newTestPlacement("acme", "db1", 10), elsewhere)),
				WithRebalanceSelfNodeID("node-b:9100"),
				WithRebalanceRaftHost(&fakeRaftHost{leaderID: 2, leaderOK: true, transferErr: quicraft.ErrSystemBusy}),
			)
			result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{Moves: tc.moves})
			if err != nil {
				t.Fatalf("ExecuteRebalance = %v, want the failed moves reported", err)
			}
			if result.MovesFailed != 2 || len(result.Failures) != 2 {
				t.Fatalf("result = %+v, want 2 failed moves", result)
			}
			for i, step := range []string{"leader-transfer", "leader-routing"} {
				if got := result.Failures[i]; got.Step != step || got.ShardID != tc.moves[i].ShardID {
					t.Errorf("failure %d = %+v, want shard %d at step %s", i, got, tc.moves[i].ShardID, step)
				}
			}
		})
	}
}

// TestExecuteRebalance_SecondMoveWaitsForTheTransfer verifies that a plan's
// second move of a shard changes nothing while the transfer its first move
// asked for can still be active, and runs once it has ended. The leader
// refuses membership changes until then, and a dedicated move records its
// destination in the placement before it asks for one.
func TestExecuteRebalance_SecondMoveWaitsForTheTransfer(t *testing.T) {
	dedicated := []RebalanceMovePlan{
		{ShardID: 10, FromNode: "node-b:9100", ToNode: "node-c:9100"},
		{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-d:9100"},
	}
	shared := []RebalanceMovePlan{moveOff(moveNode1), moveOff(moveNode2)}

	for _, tc := range []struct {
		name   string
		moves  []RebalanceMovePlan
		active time.Duration // how long the leader has a transfer
		runs   bool          // whether the second move does
	}{
		{"dedicated, still active", dedicated, time.Hour, false},
		{"dedicated, ended", dedicated, defaultLeaderTransferWaitTimeout + 2*time.Second, true},
		{"shared, still active", shared, time.Hour, false},
		{"shared, ended", shared, 2 * time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				host := newMovingHost()
				host.failOp["transfer"] = quicraft.ErrSystemBusy
				host.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) {
					if time.Since(start) < tc.active {
						return nil, quicraft.ErrTransferInProgress
					}
					return nil, nil
				}
				var changedAt time.Duration
				host.onOp["observer"] = func() { changedAt = time.Since(start) }
				raft := &fakeRaftHost{leaderID: 2, leaderOK: true, transferNoop: true}
				raft.onObserver = func() { changedAt = time.Since(start) }
				store := newTestPlacementStore(t, newTestPlacement("acme", "db1", 10))
				svc := NewRebalanceService(host,
					WithRebalancePlacementStore(store),
					WithRebalanceSelfNodeID("node-b:9100"),
					WithRebalanceRaftHost(raft),
				)

				result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{Moves: tc.moves})
				if err != nil {
					t.Fatalf("ExecuteRebalance = %v, want the moves reported", err)
				}
				if len(result.Failures) == 0 || result.Failures[0].Step != "leader-transfer" {
					t.Fatalf("result = %+v, want the first move failed at leader-transfer", result)
				}
				if tc.runs {
					if result.MovesCompleted != 1 || result.MovesFailed != 1 || changedAt < tc.active {
						t.Fatalf("result = %+v with the change after %v, want the second move completed after %v", result, changedAt, tc.active)
					}
					return
				}

				if len(result.Failures) != 2 || result.Failures[1].Step != "leader-transfer" {
					t.Errorf("result = %+v, want both moves failed at leader-transfer", result)
				}
				if len(raft.observerCalls) != 0 || len(host.ops) != 0 {
					t.Errorf("changes = %v and %v, want none", raft.observerCalls, host.ops)
				}
				p, err := store.Get(context.Background(), "acme", "db1")
				if err != nil {
					t.Fatalf("read the placement: %v", err)
				}
				for _, r := range p.Replicas {
					if r.NodeID == "node-d:9100" {
						t.Errorf("replicas = %+v, want the second move's destination absent", p.Replicas)
					}
				}
			})
		})
	}
}

// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// buildShardPlacementIndex: List failure
// ---------------------------------------------------------------------------

// newScanFailingPlacementStore returns a placement store holding placements
// whose every subsequent List fails, and the KV that arms the failure.
func newScanFailingPlacementStore(t *testing.T, placements ...*placement.Placement) *placement.Store {
	t.Helper()
	kv := &failingPutKV{inner: newMemPlacementKV(), failPut: false}
	store, err := placement.NewStore(kv)
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	for _, p := range placements {
		if err := store.Put(context.Background(), p); err != nil {
			t.Fatalf("placement.Store.Put: %v", err)
		}
	}
	kv.failScan = true
	return store
}

func TestBuildShardPlacementIndex_ListFailure_ReturnsError(t *testing.T) {
	store := newScanFailingPlacementStore(t)
	svc := &RebalanceService{host: &mockHost{}, placementStore: store}

	idx, err := svc.buildShardPlacementIndex(context.Background())
	if idx != nil {
		t.Fatalf("expected nil index when List fails, got %v", idx)
	}
	var storeErr *placement.StoreError
	if !errors.As(err, &storeErr) {
		t.Fatalf("expected the *placement.StoreError from List, got %T: %v", err, err)
	}
}

// TestExecuteRebalance_PlacementListFailure_FailsClosed proves a plan is not
// executed against an index it could not read. Without the index a dedicated
// tenant shard is indistinguishable from a generic one, so the MOVE would fall
// through to the generic voter add: refused on a non-member (counted as a
// failed move behind a 200) and, on a member, a voter add that bypasses the
// tenant-aware observer, key delivery and placement steps.
func TestExecuteRebalance_PlacementListFailure_FailsClosed(t *testing.T) {
	store := newScanFailingPlacementStore(t, newTestPlacement("acme", "db1", 10))
	raftHost := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := NewRebalanceService(hostForMove(t),
		WithRebalancePlacementStore(store),
		WithRebalanceSelfNodeID("node-b:9100"),
		WithRebalanceRaftHost(raftHost),
	)

	result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{
		Moves: []RebalanceMovePlan{
			{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"},
		},
	})
	if result != nil {
		t.Fatalf("expected no result when placements cannot be read, got %+v", result)
	}
	var readErr *RebalancePlacementReadError
	if !errors.As(err, &readErr) {
		t.Fatalf("expected *RebalancePlacementReadError, got %T: %v", err, err)
	}
	var storeErr *placement.StoreError
	if !errors.As(err, &storeErr) {
		t.Fatalf("expected the cause to unwrap to *placement.StoreError, got %v", err)
	}
}

// TestExecuteRebalance_PlacementListFailure_FailsWithoutMoving pins that a
// plan is not executed against a placement index that could not be read. A
// dedicated-tenant shard missing from the index would take the generic path:
// on a node outside its group that fails as "shard not found", and on a
// member it would add a Raft replica with no placement record and no keys.
func TestExecuteRebalance_PlacementListFailure_FailsWithoutMoving(t *testing.T) {
	store := newScanFailingPlacementStore(t)

	addCalls := 0
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 5, Nodes: map[uint64]string{1: "node-a:9100"}},
				},
			}
		},
		requestAddNodeFn: func(_ context.Context, _ uint64, _ uint64, _ string) (*quicraft.RequestState, error) {
			addCalls++
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
	}
	svc := NewRebalanceService(host, WithRebalancePlacementStore(store))

	result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{
		Moves: []RebalanceMovePlan{
			{ShardID: 5, FromNode: "node-a:9100", ToNode: "node-b:9100"},
		},
	})
	if err == nil {
		t.Fatalf("expected an error, got result %+v", result)
	}
	var readErr *RebalancePlacementReadError
	if !errors.As(err, &readErr) {
		t.Fatalf("error = %v, want *RebalancePlacementReadError", err)
	}
	var storeErr *placement.StoreError
	if !errors.As(err, &storeErr) {
		t.Fatalf("error = %v, want it to wrap *placement.StoreError", err)
	}
	if addCalls != 0 {
		t.Fatalf("RequestAddNode called %d time(s); no move may run without the placement index", addCalls)
	}
}

func TestRebalancePlacementReadError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("kv: scan unavailable")
	err := &RebalancePlacementReadError{Err: cause}
	if !errors.Is(err, cause) {
		t.Fatal("expected Unwrap to expose the cause")
	}
	want := "service: execute rebalance: read placements failed: kv: scan unavailable"
	if got := err.Error(); got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

// ---------------------------------------------------------------------------
// deliverKeyToDst: success path
// ---------------------------------------------------------------------------

// TestMoveTenantGroupShard_KeyDeliverySuccess_PropagatesSelfNodeID
// verifies moveTenantGroupShard's key delivery (through the shared
// addObserverReplica -> deliverTenantKeyToReplicaWithRetry ->
// deliverTenantKeyToReplica chain) resolves the tenant barrier and
// correctly propagates selfNodeID to the deliverer, exactly
// as DatabaseService.scaleUp's identical delivery does. This replaces the
// old TestDeliverKeyToDst_SuccessPath, which exercised a
// RebalanceService.deliverKeyToDst method now superseded by the shared
// addObserverReplica helper.
func TestMoveTenantGroupShard_KeyDeliverySuccess_PropagatesSelfNodeID(t *testing.T) {
	// Build a minimal real TenantBarrier (sealed, StrategyNone) so that
	// Barrier().ActiveStrategy() is callable. A sealed barrier returns "" from
	// ActiveStrategy, which is not StrategySystemBarrier, so the key ships.
	backend := seal.NewMemoryBackend()
	tb, err := seal.NewTenantBarrier(
		"acme",
		slog.Default(),
		backend,
		seal.BarrierConfig{
			PreferenceOrder: []seal.StrategyID{seal.StrategyNone},
			RootKeyPath:     "root",
		},
		seal.NewNoneStrategy(),
	)
	if err != nil {
		t.Fatalf("NewTenantBarrier: %v", err)
	}

	delivered := false
	var capturedSelfNodeID string
	deliverer := &fakeKeyDeliverer{
		deliverFn: func(_ context.Context, _ *placement.Placement, _ *seal.StorageBarrier, selfNodeID string) error {
			delivered = true
			capturedSelfNodeID = selfNodeID
			return nil
		},
	}

	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		// self is node-b (replica 2, the leader); the MOVE's source is
		// node-a (replica 1, NOT self) so this exercises the ordinary path
		// without triggering the self-source leadership transfer (see
		// TestMoveTenantGroupShard_LeaderRouting_TransfersAwayWhenSelfIsSource).
		selfNodeID:   "node-b:9100",
		raftHost:     &fakeRaftHost{leaderID: 2, leaderOK: true},
		logger:       testLogger(),
		keyDeliverer: deliverer,
		barrierLookup: &fakeBarrierLookup{
			getFn: func(_ string) (*seal.TenantBarrier, error) {
				return tb, nil
			},
		},
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	if err := svc.moveTenantGroupShard(context.Background(), move, p); err != nil {
		t.Fatalf("moveTenantGroupShard: %v", err)
	}

	if !delivered {
		t.Error("the key was not delivered for a non-platform-custody barrier")
	}
	if capturedSelfNodeID != "node-b:9100" {
		t.Errorf("selfNodeID = %q, want node-b:9100", capturedSelfNodeID)
	}
}

// TestMoveTenantGroupShard_PlatformCustodySkipsKeyDelivery verifies a MOVE of
// a platform-custody tenant's group ships no key: the barrier is sealed by the
// system barrier, so the destination self-initializes under its own key and
// the deliverer must never be reached.
func TestMoveTenantGroupShard_PlatformCustodySkipsKeyDelivery(t *testing.T) {
	ctx := context.Background()
	sys, err := seal.NewStorageBarrier(slog.Default(), seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "sys/root"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := sys.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize(system): %v", err)
	}
	tb, err := seal.NewTenantBarrier("acme", slog.Default(), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "tenants/acme/root"}, seal.NewSystemBarrierStrategy(sys))
	if err != nil {
		t.Fatalf("NewTenantBarrier: %v", err)
	}
	if err := tb.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize(tenant): %v", err)
	}
	if got := tb.Barrier().ActiveStrategy(); got != seal.StrategySystemBarrier {
		t.Fatalf("ActiveStrategy = %q, want %q", got, seal.StrategySystemBarrier)
	}

	delivered := false
	deliverer := &fakeKeyDeliverer{
		deliverFn: func(context.Context, *placement.Placement, *seal.StorageBarrier, string) error {
			delivered = true
			return nil
		},
	}

	p := newTestPlacement("acme", "db1", 10)
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: newTestPlacementStore(t, p),
		selfNodeID:     "node-b:9100",
		raftHost:       &fakeRaftHost{leaderID: 2, leaderOK: true},
		logger:         testLogger(),
		keyDeliverer:   deliverer,
		barrierLookup: &fakeBarrierLookup{
			getFn: func(string) (*seal.TenantBarrier, error) { return tb, nil },
		},
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	if err := svc.moveTenantGroupShard(ctx, move, p); err != nil {
		t.Fatalf("moveTenantGroupShard: %v", err)
	}
	if delivered {
		t.Error("a platform-custody tenant's key was delivered to the MOVE destination")
	}
}

// ---------------------------------------------------------------------------
// WithRebalance* option constructors
// ---------------------------------------------------------------------------

func TestWithRebalancePlacementStore_SetsField(t *testing.T) {
	store := newTestPlacementStore(t)
	svc := &RebalanceService{host: &mockHost{}}
	WithRebalancePlacementStore(store)(svc)
	if svc.placementStore != store {
		t.Error("WithRebalancePlacementStore did not set field")
	}
}

func TestWithRebalanceKeyDeliverer_SetsField(t *testing.T) {
	d := &fakeKeyDeliverer{}
	svc := &RebalanceService{host: &mockHost{}}
	WithRebalanceKeyDeliverer(d)(svc)
	if svc.keyDeliverer != d {
		t.Error("WithRebalanceKeyDeliverer did not set field")
	}
}

func TestWithRebalanceBarrierLookup_SetsField(t *testing.T) {
	lookup := &fakeBarrierLookup{}
	svc := &RebalanceService{host: &mockHost{}}
	WithRebalanceBarrierLookup(lookup)(svc)
	if svc.barrierLookup != lookup {
		t.Error("WithRebalanceBarrierLookup did not set field")
	}
}

func TestWithRebalanceSelfNodeID_SetsField(t *testing.T) {
	svc := &RebalanceService{host: &mockHost{}}
	WithRebalanceSelfNodeID("my-node:9100")(svc)
	if svc.selfNodeID != "my-node:9100" {
		t.Errorf("WithRebalanceSelfNodeID: want my-node:9100, got %q", svc.selfNodeID)
	}
}
