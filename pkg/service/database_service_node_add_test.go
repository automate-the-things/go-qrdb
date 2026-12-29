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
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// fakeRaftHost implements RaftHost for unit tests. It records every
// AddObserver / RemoveFollowerNode call and optionally
// returns a configured error for each. leaderID/leaderOK configure
// LeaderReplicaID's return value (used by ScaleForTenant's scale-down
// tests).
type fakeRaftHost struct {
	observerCalls []followerNodeCall
	observerErr   error
	removeCalls   []removeFollowerNodeCall
	removeErr     error
	leaderID      uint64
	leaderOK      bool
	leaderErr     error

	// transferCalls records every RequestLeaderTransfer invocation.
	// transferErr, when non-nil, is returned by RequestLeaderTransfer
	// itself. transferNoop, when true, records the call but does NOT
	// update leaderID -- simulates a transfer request that never
	// completes, exercising transferLeadershipAwayFromRemoved's timeout
	// path. Otherwise RequestLeaderTransfer sets leaderID to the
	// requested target, simulating an instantaneous, successful transfer
	// (sufficient for unit tests, since the real transfer is asynchronous
	// in production and transferLeadershipAwayFromRemoved polls for it).
	transferCalls []leaderTransferCall
	transferErr   error
	transferNoop  bool

	// transferRefusals is how many of the first transfer requests have no
	// effect, as when the target has just been started again.
	transferRefusals int

	// onObserver/onRemove, when non-nil, are invoked before recording
	// each call -- used by ordering tests to interleave a shared step log
	// with the key-distributor and placement-store fakes.
	onObserver func()
	onRemove   func()
}

// leaderTransferCall captures the arguments of one RequestLeaderTransfer
// invocation.
type leaderTransferCall struct {
	shardID         uint64
	targetReplicaID uint64
}

// RequestLeaderTransfer records the call and, unless transferNoop is set,
// simulates an immediate successful transfer by updating leaderID to
// targetReplicaID. See the fakeRaftHost.transferNoop field doc for the
// timeout-path testing rationale.
func (f *fakeRaftHost) RequestLeaderTransfer(_ context.Context, shardID, targetReplicaID uint64) error {
	f.transferCalls = append(f.transferCalls, leaderTransferCall{shardID: shardID, targetReplicaID: targetReplicaID})
	if f.transferErr != nil {
		return f.transferErr
	}
	if !f.transferNoop && len(f.transferCalls) > f.transferRefusals {
		f.leaderID = targetReplicaID
	}
	return nil
}

// followerNodeCall captures the arguments of one AddObserver invocation.
type followerNodeCall struct {
	shardID   uint64
	replicaID uint64
	raftAddr  string
}

// removeFollowerNodeCall captures the arguments of one RemoveFollowerNode
// invocation.
type removeFollowerNodeCall struct {
	shardID   uint64
	replicaID uint64
}

func (f *fakeRaftHost) RemoveFollowerNode(_ context.Context, shardID, replicaID uint64) error {
	if f.onRemove != nil {
		f.onRemove()
	}
	f.removeCalls = append(f.removeCalls, removeFollowerNodeCall{shardID: shardID, replicaID: replicaID})
	return f.removeErr
}

func (f *fakeRaftHost) LeaderReplicaID(_ context.Context, _ uint64) (uint64, bool, error) {
	return f.leaderID, f.leaderOK, f.leaderErr
}

// AddObserver records a non-voting observer admission. scaleUp calls this to
// add a replica to an already-running group; see
// database_service_scale_test.go for the scale-up assertions that exercise
// it.
func (f *fakeRaftHost) AddObserver(_ context.Context, shardID, replicaID uint64, raftAddr string) error {
	if f.onObserver != nil {
		f.onObserver()
	}
	f.observerCalls = append(f.observerCalls, followerNodeCall{
		shardID:   shardID,
		replicaID: replicaID,
		raftAddr:  raftAddr,
	})
	return f.observerErr
}

// newNodeAddDatabaseService builds a DatabaseService for an IsolationRaft
// tenant with placement, quota, and raftHost wired, and returns it with its
// placement store. localNodeID is passed as the local node identifier.
func newNodeAddDatabaseService(
	t *testing.T,
	localNodeID string,
	raftHost RaftHost,
	nodes []placement.NodeLoad,
) (DatabaseServicer, *placement.Store) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := claimingManager(t, logger, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })

	store, err := placement.NewStore(newMemPlacementKV())
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	scheduler, err := placement.NewScheduler(&staticTopology{nodes: nodes})
	if err != nil {
		t.Fatalf("placement.NewScheduler: %v", err)
	}

	f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
	opts := []DatabaseServiceOption{
		WithEntitlementChecker(&mockEntitlementChecker{}),
		WithTenantInfoLookup(&fakeTenantInfoLookup{info: nodeAddRaftTenant(t)}),
		WithQuotaChecker(newReplicaQuotaChecker(t, f)),
		WithQuotaUsageRecorder(f),
		WithPlacementStore(store),
		WithPlacementScheduler(scheduler),
		WithDatabaseLogger(logger),
		WithLocalNodeID(localNodeID),
	}
	if raftHost != nil {
		opts = append(opts, WithRaftHost(raftHost))
	}
	svc := NewDatabaseService(mgr, opts...)
	// No reconciler runs here, so no group ever has its voters.
	svc.(*DatabaseService).createVotersTimeout = fakeHostVotersTimeout
	return svc, store
}

// nodeAddRaftTenant returns a fresh IsolationRaft TenantInfo for add-node tests.
func nodeAddRaftTenant(t *testing.T) *tenant.TenantInfo {
	t.Helper()
	return &tenant.TenantInfo{
		ID:            "nodeadd-tenant",
		IsolationType: tenant.IsolationRaft,
	}
}

// nodeAddCtx returns a context carrying the nodeadd-tenant tenant ID.
func nodeAddCtx() context.Context {
	return tenant.WithTenantID(context.Background(), "nodeadd-tenant")
}

// nodeAddNodes returns a three-node topology where node IDs match the labels
// "node1", "node2", "node3". The scheduler sorts by (Bytes, ShardCount, NodeID)
// ascending, so "node1" is always the least-loaded candidate and thus
// replicas[0].
func nodeAddNodes() []placement.NodeLoad {
	return healthyNodes("node1", "node2", "node3")
}

// leaderNodeID is the NodeID the scheduler lists first for nodeAddNodes.
const leaderNodeID = "node1"

// requireNoMembershipCall fails when a create asked host for any membership
// change: the group's leader adds the replicas the placement lists.
func requireNoMembershipCall(t *testing.T, host *fakeRaftHost) {
	t.Helper()
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 || len(host.transferCalls) != 0 {
		t.Errorf("a create asked for membership changes: %d adds, %d removes, %d transfers; want none",
			len(host.observerCalls), len(host.removeCalls), len(host.transferCalls))
	}
}

// requireUnfounded fails unless name's placement entry is one a create leaves:
// want observers, each at its node's address under an ID of its own, a group
// nobody has founded, and want voters wanted.
func requireUnfounded(t *testing.T, store *placement.Store, info *database.DatabaseInfo, want int) {
	t.Helper()
	p, err := store.Get(context.Background(), "nodeadd-tenant", info.Name)
	if err != nil {
		t.Fatalf("placement Get: %v", err)
	}
	if p.ShardID != info.ShardID || p.Founded || p.WantedVoters != want || p.RF != want || len(p.Replicas) != want {
		t.Fatalf("placement = %+v, want %d replicas of shard %d that nobody founded, all wanted as voters", p, want, info.ShardID)
	}
	seen := make(map[uint64]bool, want)
	for _, r := range p.Replicas {
		if r.State != placement.ReplicaStateObserver {
			t.Errorf("replica %+v is no observer", r)
		}
		if r.ReplicaID == 0 || seen[r.ReplicaID] {
			t.Errorf("replica ID %d is zero or listed twice", r.ReplicaID)
		}
		seen[r.ReplicaID] = true
		if r.RaftAddr != r.NodeID+":1" {
			t.Errorf("replica %d is at %q, want its node %s's address", r.ReplicaID, r.RaftAddr, r.NodeID)
		}
	}
}

// A create places its replicas and changes no group: the placement entry lists
// them all as observers for the first open one to found, and no node is asked
// to add another, whichever node serves the create and whether or not it has a
// Raft host or knows its own node ID.
func TestCreateForTenant_PlacesObserversAndAddsNoReplica(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		localNodeID string
		noHost      bool
		nodes       []placement.NodeLoad
		replicas    int
	}{
		{name: "on the first placed node", localNodeID: leaderNodeID, nodes: nodeAddNodes(), replicas: 3},
		{name: "on another placed node", localNodeID: "node2", nodes: nodeAddNodes(), replicas: 3},
		{name: "node ID unset", nodes: nodeAddNodes(), replicas: 3},
		{name: "no raft host", localNodeID: leaderNodeID, noHost: true, nodes: nodeAddNodes(), replicas: 3},
		{name: "single replica", localNodeID: leaderNodeID, nodes: healthyNodes("node1"), replicas: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// Any membership change would fail, and the create does not.
			host := &fakeRaftHost{observerErr: errors.New("shard not yet started")}
			var raftHost RaftHost
			if !tc.noHost {
				raftHost = host
			}
			svc, store := newNodeAddDatabaseService(t, tc.localNodeID, raftHost, tc.nodes)

			cfg := testDBConfig("orders")
			cfg.Replicas = tc.replicas
			info, err := svc.CreateForTenant(nodeAddCtx(), cfg)
			if err != nil {
				t.Fatalf("CreateForTenant: %v", err)
			}
			requireNoMembershipCall(t, host)
			requireUnfounded(t, store, info, tc.replicas)
		})
	}
}

// A group that serves with one voter cannot lose a node: the create returns
// once placement records the voters the group is to have.
func TestCreateForTenant_WaitsForTheVoters(t *testing.T) {
	t.Parallel()
	svc, store := newNodeAddDatabaseService(t, leaderNodeID, &fakeRaftHost{}, nodeAddNodes())
	svc.(*DatabaseService).createVotersTimeout = time.Minute

	created := make(chan error, 1)
	go func() {
		cfg := testDBConfig("orders")
		cfg.Replicas = 3
		_, err := svc.CreateForTenant(nodeAddCtx(), cfg)
		created <- err
	}()
	// The reconcilers' part: one more voter at a time.
	for voters := 1; voters <= 3; voters++ {
		var p *placement.Placement
		for deadline := time.Now().Add(30 * time.Second); p == nil; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the create never placed the group")
			}
			p, _ = store.Get(context.Background(), "nodeadd-tenant", "orders")
		}
		select {
		case err := <-created:
			t.Fatalf("the create returned (%v) with %d voters of 3", err, voters-1)
		case <-time.After(2 * createVotersInterval):
		}
		p.Replicas[voters-1].State = placement.ReplicaStateActive
		if err := store.Put(context.Background(), p); err != nil {
			t.Fatalf("placement Put: %v", err)
		}
	}
	select {
	case err := <-created:
		if err != nil {
			t.Fatalf("CreateForTenant: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the create did not return with every voter there")
	}
}

// TestSetRaftHost_PostConstruction verifies that SetRaftHost injects the
// handle after construction: a scale then adds its new replica through it.
func TestSetRaftHost_PostConstruction(t *testing.T) {
	t.Parallel()

	svc, _ := newNodeAddDatabaseService(t, leaderNodeID, nil /* no raftHost */, nodeAddNodes())
	concrete, ok := svc.(*DatabaseService)
	if !ok {
		t.Fatal("NewDatabaseService must return *DatabaseService")
	}
	cfg := testDBConfig("inject-test")
	cfg.Replicas = 2
	if _, err := svc.CreateForTenant(nodeAddCtx(), cfg); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}

	host := &fakeRaftHost{leaderID: 1, leaderOK: true}
	concrete.SetRaftHost(host)
	if _, err := svc.ScaleForTenant(nodeAddCtx(), "inject-test", 3); err != nil {
		t.Fatalf("ScaleForTenant: %v", err)
	}
	if len(host.observerCalls) != 1 {
		t.Errorf("AddObserver called %d times after SetRaftHost, want 1", len(host.observerCalls))
	}
}
