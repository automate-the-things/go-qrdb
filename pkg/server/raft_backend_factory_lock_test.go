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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// lockTestDeadline bounds a call that must not wait on another caller's
// held read, and the wait for a start to reach its leader wait. Those calls
// include an ordinary raft shard start, which on a loaded runner can take
// many seconds, so the bound is long. A long bound still catches the defect:
// a call queued behind the held read cannot return until unhold, and every
// test calls unhold only after the call is judged, so a queued call never
// returns within any deadline and fails here, however long the deadline is.
// A blocker the test does not release (a start without quorum, which gives
// up after tenantShardLeaderTimeout) is judged by order, not by this bound:
// see requireStillStarting.
const lockTestDeadline = 2 * time.Minute

// shardOfa and shardOfb are the raft shards these tests give databases
// "a" and "b": ListStarted and ListOnHost report them with each shard.
const (
	shardOfa uint64 = 1001
	shardOfb uint64 = 1002
)

// heldRead is an identitiesOverride that holds the FIRST read of one shard's
// member identities until unhold, as a system shard that has stopped
// answering holds it, and answers every other read at once. It answers what
// service.MemberIdentities answers on a host without a transport -- no
// identities -- so a start that gets past it is an ordinary start.
type heldRead struct {
	shardID uint64
	calls   atomic.Int64
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

// holdRead installs a heldRead for shardID on f. The test's cleanup releases
// the read before the factory's own cleanup stops its shards.
func holdRead(t *testing.T, f *RaftBackendFactory, shardID uint64) *heldRead {
	t.Helper()
	h := &heldRead{shardID: shardID, entered: make(chan struct{}, 16), release: make(chan struct{})}
	f.identitiesOverride = h.identities
	t.Cleanup(h.unhold)
	return h
}

func (h *heldRead) identities(ctx context.Context, shardID, _ uint64, _ bool, _ map[uint64]string) (map[uint64]string, error) {
	if shardID != h.shardID {
		return nil, nil
	}
	n := h.calls.Add(1)
	h.entered <- struct{}{}
	if n == 1 {
		select {
		case <-h.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, nil
}

func (h *heldRead) unhold() { h.once.Do(func() { close(h.release) }) }

// awaitHeld waits until the held read has begun.
func (h *heldRead) awaitHeld(t *testing.T) {
	t.Helper()
	select {
	case <-h.entered:
	case <-time.After(lockTestDeadline):
		t.Fatalf("no read of shard %d began", h.shardID)
	}
}

// within runs fn and fails the test if fn has not returned by the deadline:
// a call that queues behind another caller's held read is the defect.
func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(lockTestDeadline):
		t.Fatalf("%s waited on another caller's held system-shard read", what)
	}
}

type servicesResult struct {
	svcs *DatabaseServices
	err  error
}

// resolveAsync calls Services in its own goroutine and delivers the answer.
func resolveAsync(ctx context.Context, f *RaftBackendFactory, tenantID, db string) <-chan servicesResult {
	out := make(chan servicesResult, 1)
	go func() {
		svcs, err := f.Services(ctx, tenantID, db)
		out <- servicesResult{svcs: svcs, err: err}
	}()
	return out
}

// TestRaftBackendFactory_HeldReadBlocksNoOtherCaller: while one database's
// start is held in its system-shard read, every other caller of the factory
// -- another database's resolve, ListStarted, LeadsShard -- still answers.
func TestRaftBackendFactory_HeldReadBlocksNoOtherCaller(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", 1001, dataRoot)
	src.add("rt", "b", 1002, dataRoot)
	held := holdRead(t, f, 1001)
	ctx := context.Background()

	a := resolveAsync(ctx, f, "rt", "a")
	held.awaitHeld(t)

	within(t, "Services for another database", func() {
		if _, err := f.Services(ctx, "rt", "b"); err != nil {
			t.Errorf("Services(b) = %v, want nil", err)
		}
	})
	within(t, "ListStarted", func() {
		if got := f.ListStarted(); !slices.Equal(got, []StartedShard{{TenantID: "rt", Database: "b", ShardID: shardOfb}}) {
			t.Errorf("ListStarted = %v, want only b: a is still being planned", got)
		}
	})
	within(t, "LeadsShard", func() { _ = f.LeadsShard("rt", "b") })

	held.unhold()
	if r := <-a; r.err != nil {
		t.Fatalf("Services(a) after the read answered = %v, want nil", r.err)
	}
}

// TestRaftBackendFactory_ShardStartedDuringReadIsServedNotStartedAgain: a
// second caller starts the shard while the first caller's read is held. The
// first, once its read answers, serves the shard the second started rather
// than starting it again.
func TestRaftBackendFactory_ShardStartedDuringReadIsServedNotStartedAgain(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", 1001, dataRoot)
	held := holdRead(t, f, 1001)
	ctx := context.Background()

	first := resolveAsync(ctx, f, "rt", "a")
	held.awaitHeld(t)

	var second *DatabaseServices
	within(t, "a second Services for the same database", func() {
		var err error
		if second, err = f.Services(ctx, "rt", "a"); err != nil {
			t.Errorf("second Services(a) = %v, want nil", err)
		}
	})

	held.unhold()
	r := <-first
	if r.err != nil {
		t.Fatalf("first Services(a) = %v, want the shard the second caller started", r.err)
	}
	if r.svcs != second {
		t.Fatal("the first caller came back with services other than the started shard's")
	}
	if n := held.calls.Load(); n != 2 {
		t.Fatalf("identity reads for shard 1001 = %d, want 2: one per caller, none after the shard was cached", n)
	}
	if got := f.ListStarted(); len(got) != 1 {
		t.Fatalf("ListStarted = %v, want the one shard", got)
	}
}

// TestRaftBackendFactory_ShardStoppedDuringReadPlansAgain: a shard is stopped
// while a start's read is held. The start's plan may rest on a placement
// that no longer holds, so it is planned again before anything starts.
func TestRaftBackendFactory_ShardStoppedDuringReadPlansAgain(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", 1001, dataRoot)
	src.add("rt", "b", 1002, dataRoot)
	ctx := context.Background()
	if _, err := f.Services(ctx, "rt", "b"); err != nil {
		t.Fatalf("Services(b) = %v, want nil", err)
	}
	held := holdRead(t, f, 1001)

	a := resolveAsync(ctx, f, "rt", "a")
	held.awaitHeld(t)
	within(t, "Close of another database", func() {
		if err := f.Close("rt", "b"); err != nil {
			t.Errorf("Close(b) = %v, want nil", err)
		}
	})

	held.unhold()
	if r := <-a; r.err != nil {
		t.Fatalf("Services(a) = %v, want nil", r.err)
	}
	if n := held.calls.Load(); n != 2 {
		t.Fatalf("identity reads for shard 1001 = %d, want 2: the stop during the read must send the start back to plan", n)
	}
	if got := f.ListStarted(); !slices.Equal(got, []StartedShard{{TenantID: "rt", Database: "a", ShardID: shardOfa}}) {
		t.Fatalf("ListStarted = %v, want only a", got)
	}
}

// noQuorumPlacement places shardID on this node and on two replicas that do
// not exist, so the shard starts on the host but never elects a leader: a
// founding start whose quorum never forms.
func noQuorumPlacement(tenantID, db string, shardID uint64) *placement.Placement {
	return &placement.Placement{TenantID: tenantID, DatabaseID: db, Database: db, ShardID: shardID, Replicas: []placement.Replica{
		{ReplicaID: 1, NodeID: sharedHostRaftAddr, RaftAddr: sharedHostRaftAddr},
		{ReplicaID: 2, NodeID: "127.0.0.1:9", RaftAddr: "127.0.0.1:9"},
		{ReplicaID: 3, NodeID: "127.0.0.1:11", RaftAddr: "127.0.0.1:11"},
	}}
}

// awaitStarting waits until (tenantID, db)'s start is on the host and
// waiting for the shard to serve.
func awaitStarting(t *testing.T, f *RaftBackendFactory, tenantID, db string) {
	t.Helper()
	key := raftShardKey{tenantID: tenantID, database: db}
	require.Eventuallyf(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		_, inFlight := f.starting[key]
		return inFlight
	}, lockTestDeadline, 5*time.Millisecond, "the start of %s/%s never reached its wait for a leader", tenantID, db)
}

// requireAwaitLeader fails unless err is the start's wait for a leader
// ending without one.
func requireAwaitLeader(t *testing.T, what string, err error) {
	t.Helper()
	var rbe *RaftBackendError
	if !errors.As(err, &rbe) || rbe.Op != "await-leader" {
		t.Fatalf("%s = %v, want the await-leader *RaftBackendError", what, err)
	}
}

// TestRaftBackendFactory_StartWithoutQuorumBlocksNoOtherCaller: a founding
// start whose quorum never forms waits for its leader without holding the
// factory: another database resolves and ListStarted answers meanwhile. The
// start is not listed until it serves, and failing leaves nothing behind.
func TestRaftBackendFactory_StartWithoutQuorumBlocksNoOtherCaller(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", 1001, dataRoot)
	src.add("rt", "b", 1002, dataRoot)
	src.placements = map[raftShardKey]*placement.Placement{{tenantID: "rt", database: "a"}: noQuorumPlacement("rt", "a", 1001)}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a := resolveAsync(ctx, f, "rt", "a")
	awaitStarting(t, f, "rt", "a")

	// a's start gives up on its own after tenantShardLeaderTimeout, so a
	// call queued behind it would return within any long deadline. Each call
	// is judged by order instead: it must have got through while a's start
	// was still waiting for a leader.
	b := resolveAsync(context.Background(), f, "rt", "b")
	awaitPlannedWhileStarting(t, f, raftShardKey{tenantID: "rt", database: "b"}, raftShardKey{tenantID: "rt", database: "a"})
	within(t, "ListStarted", func() {
		if got := f.ListStarted(); slices.Contains(got, StartedShard{TenantID: "rt", Database: "a"}) {
			t.Errorf("ListStarted = %v, want no a: a has not served", got)
		}
	})
	requireStillStarting(t, f, "rt", "a", "ListStarted")
	within(t, "LeadsShard", func() { _ = f.LeadsShard("rt", "b") })
	requireStillStarting(t, f, "rt", "a", "LeadsShard")

	within(t, "Services for another database", func() {
		if err := (<-b).err; err != nil {
			t.Errorf("Services(b) = %v, want nil", err)
		}
	})
	within(t, "ListStarted", func() {
		if got := f.ListStarted(); !slices.Equal(got, []StartedShard{{TenantID: "rt", Database: "b", ShardID: shardOfb}}) {
			t.Errorf("ListStarted = %v, want only b: a has not served", got)
		}
	})

	cancel()
	requireAwaitLeader(t, "Services(a)", (<-a).err)
	if got := f.ListStarted(); !slices.Equal(got, []StartedShard{{TenantID: "rt", Database: "b", ShardID: shardOfb}}) {
		t.Fatalf("ListStarted after a's failed start = %v, want only b", got)
	}
	if _, err := f.host.ShardInfo(1001); err == nil {
		t.Fatal("a's failed start left its shard running on the host")
	}
}

// requireStillStarting fails the test when the start of tenantID/db is no
// longer in flight after what returned. The start is one the test holds in
// its leader wait, which it leaves only by cancellation or by giving up after
// tenantShardLeaderTimeout: a call that queued behind it returns only after
// it left, so this catches the queued call whatever the deadline.
func requireStillStarting(t *testing.T, f *RaftBackendFactory, tenantID, db, what string) {
	t.Helper()
	f.mu.Lock()
	_, inFlight := f.starting[raftShardKey{tenantID: tenantID, database: db}]
	f.mu.Unlock()
	if !inFlight {
		t.Fatalf("%s returned only after the start of %s/%s had ended: it waited on that start", what, tenantID, db)
	}
}

// awaitPlannedWhileStarting waits until the start of key has passed its host
// start (it is waiting for its leader, or serves) and fails the test unless
// the start of blocker was still in flight at that moment. The judgement does
// not wait for key's leader, which on a loaded runner can take longer than
// blocker's own leader-wait budget.
func awaitPlannedWhileStarting(t *testing.T, f *RaftBackendFactory, key, blocker raftShardKey) {
	t.Helper()
	deadline := time.Now().Add(lockTestDeadline)
	for {
		f.mu.Lock()
		_, starting := f.starting[key]
		_, served := f.shards[key]
		_, blocked := f.starting[blocker]
		f.mu.Unlock()
		if starting || served {
			if !blocked {
				t.Fatalf("the start of %s/%s got the factory only after the start of %s/%s had ended: it waited on that start",
					key.tenantID, key.database, blocker.tenantID, blocker.database)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the start of %s/%s never passed its host start", key.tenantID, key.database)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestRaftBackendFactory_StartInFlightIsAwaitedNotRepeated: callers that
// queued behind a start on the factory lock -- the same database's resolve,
// its Close -- wait for that start's outcome instead, and act on it as they
// did then: the resolve makes its own start once the first fails, and the
// Close, whether it acts before that start or after it fails, finds nothing
// to stop.
func TestRaftBackendFactory_StartInFlightIsAwaitedNotRepeated(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", 1001, dataRoot)
	src.placements = map[raftShardKey]*placement.Placement{{tenantID: "rt", database: "a"}: noQuorumPlacement("rt", "a", 1001)}
	var reads atomic.Int64
	f.identitiesOverride = func(context.Context, uint64, uint64, bool, map[uint64]string) (map[uint64]string, error) {
		reads.Add(1)
		return nil, nil
	}
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	secondCtx, cancelSecond := context.WithCancel(context.Background())
	defer cancelSecond()

	first := resolveAsync(firstCtx, f, "rt", "a")
	awaitStarting(t, f, "rt", "a")
	second := resolveAsync(secondCtx, f, "rt", "a")
	closed := make(chan error, 1)
	go func() { closed <- f.Close("rt", "a") }()

	select {
	case r := <-second:
		t.Fatalf("second Services(a) = %v while the first start was in flight, want it to wait", r.err)
	case err := <-closed:
		t.Fatalf("Close(a) = %v while the start was in flight, want it to wait", err)
	case <-time.After(300 * time.Millisecond):
	}
	if n := reads.Load(); n != 1 {
		t.Fatalf("plans while one start was in flight = %d, want 1", n)
	}

	cancelFirst()
	requireAwaitLeader(t, "first Services(a)", (<-first).err)
	// The failed start wakes the second caller and Close together, in either
	// order. Close waits on every start of a it finds in flight, so when the
	// second caller's start is registered first, Close waits on that one too
	// and returns only after it ends: Close is judged once both have.
	awaitStarting(t, f, "rt", "a")
	cancelSecond()
	requireAwaitLeader(t, "second Services(a)", (<-second).err)
	if err := <-closed; err != nil {
		t.Fatalf("Close(a) after the failed starts = %v, want nil", err)
	}
	if n := reads.Load(); n != 2 {
		t.Fatalf("plans = %d, want 2: the second caller starts again once the first start fails", n)
	}
	if got := f.ListStarted(); len(got) != 0 {
		t.Fatalf("ListStarted = %v, want none", got)
	}
}

// TestRaftBackendFactory_ListOnHostIncludesStartsInFlight pins the two
// listings apart: a founding start waiting for a quorum runs on the host
// before it is cached, so ListOnHost, which teardown enumerates through,
// names it while ListStarted, which the schedulers walk, does not.
func TestRaftBackendFactory_ListOnHostIncludesStartsInFlight(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", 1001, dataRoot)
	src.add("rt", "b", 1002, dataRoot)
	src.placements = map[raftShardKey]*placement.Placement{{tenantID: "rt", database: "a"}: noQuorumPlacement("rt", "a", 1001)}
	f.identitiesOverride = func(context.Context, uint64, uint64, bool, map[uint64]string) (map[uint64]string, error) {
		return nil, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := f.Services(ctx, "rt", "b"); err != nil {
		t.Fatalf("Services(b) = %v, want nil", err)
	}

	a := resolveAsync(ctx, f, "rt", "a")
	awaitStarting(t, f, "rt", "a")
	if got := f.ListStarted(); !slices.Equal(got, []StartedShard{{TenantID: "rt", Database: "b", ShardID: shardOfb}}) {
		t.Fatalf("ListStarted = %v, want only the serving b", got)
	}
	got := f.ListOnHost()
	slices.SortFunc(got, func(x, y StartedShard) int { return strings.Compare(x.Database, y.Database) })
	if want := []StartedShard{{TenantID: "rt", Database: "a", ShardID: shardOfa}, {TenantID: "rt", Database: "b", ShardID: shardOfb}}; !slices.Equal(got, want) {
		t.Fatalf("ListOnHost = %v, want %v: the start in flight runs on the host", got, want)
	}

	cancel()
	requireAwaitLeader(t, "Services(a)", (<-a).err)
	if got := f.ListOnHost(); !slices.Equal(got, []StartedShard{{TenantID: "rt", Database: "b", ShardID: shardOfb}}) {
		t.Fatalf("ListOnHost after the failed start = %v, want only b", got)
	}
}

// endStartOnClose is the factory as the seal enforcer sees it, except that
// Close first ends the start in flight it is about to wait for, the way the
// start's own caller giving up would. It overrides Close alone, so the
// listing the enforcer walks is whichever one the enforcer asks for.
type endStartOnClose struct {
	*RaftBackendFactory
	endStart context.CancelFunc
}

func (e endStartOnClose) Close(tenantID, db string) error {
	e.endStart()
	return e.RaftBackendFactory.Close(tenantID, db)
}

// TestSealEnforcer_SealTenantStopsAStartInFlight is the Codex finding on
// #772: a founding shard running on the host but not yet serving sat only in
// the factory's starts in flight, which the seal never enumerated, so the
// tenant's key was wiped under a running shard. SealTenant must reach that
// start and see it stopped before it seals the barrier.
func TestSealEnforcer_SealTenantStopsAStartInFlight(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", 1001, dataRoot)
	src.placements = map[raftShardKey]*placement.Placement{{tenantID: "rt", database: "a"}: noQuorumPlacement("rt", "a", 1001)}
	f.identitiesOverride = func(context.Context, uint64, uint64, bool, map[uint64]string) (map[uint64]string, error) {
		return nil, nil
	}
	startCtx, endStart := context.WithCancel(context.Background())
	defer endStart()

	started := resolveAsync(startCtx, f, "rt", "a")
	awaitStarting(t, f, "rt", "a")
	e := &SealEnforcer{Barriers: reg, Shards: endStartOnClose{RaftBackendFactory: f, endStart: endStart}}
	within(t, "SealTenant", func() {
		if err := e.SealTenant(context.Background(), "rt"); err != nil {
			t.Errorf("SealTenant = %v, want nil", err)
		}
	})

	f.mu.Lock()
	_, inFlight := f.starting[raftShardKey{tenantID: "rt", database: "a"}]
	f.mu.Unlock()
	if inFlight {
		t.Fatal("SealTenant returned with the tenant's start still running on the host: the key was wiped under it")
	}
	// The start is gone, but it may have left on its own: a start without
	// quorum gives up after tenantShardLeaderTimeout, the seal's observer
	// waits for it, and SealTenant then returns well inside lockTestDeadline
	// without ever having reached it. Judge by who ended the start, not by
	// the deadline: SealTenant must have closed it (endStartOnClose cancelled
	// startCtx), so the start ended cancelled, not by its leader wait timing out.
	if startCtx.Err() == nil {
		t.Fatal("SealTenant returned without closing the tenant's start in flight: it never enumerated the start (ListOnHost), which ended only by its own leader timeout")
	}
	startErr := (<-started).err
	requireAwaitLeader(t, "Services(a)", startErr)
	var leaderTimeout *ShardLeaderWaitError
	if !errors.Is(startErr, context.Canceled) || errors.As(startErr, &leaderTimeout) {
		t.Fatalf("Services(a) = %v, want the start cancelled by SealTenant's Close, not its leader wait timing out", startErr)
	}
	if got := f.ListOnHost(); len(got) != 0 {
		t.Fatalf("ListOnHost after SealTenant = %v, want none", got)
	}
	if e.TenantUnsealed("rt") {
		t.Fatal("SealTenant left the tenant's barrier unsealed")
	}
}

// TestRaftBackendFactory_ConcurrentColdServicesRegisterSealObserversSafely is
// the first Codex finding on #812: planStart registered each tenant's seal
// observer in sealWatched without f.mu, so cold Services calls racing for two
// tenants wrote the map at once. Run under -race, it fails without the lock.
func TestRaftBackendFactory_ConcurrentColdServicesRegisterSealObserversSafely(t *testing.T) {
	host, mux := newSharedTestHostWithMux(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })

	tenants := []struct {
		id    string
		shard uint64
	}{{"ca", 2400}, {"cb", 2401}}
	for _, tn := range tenants {
		root, _ := registerVolumeTenant(t, reg, tn.id)
		src.add(tn.id, "app", tn.shard, root)
		src.setDedicated(tn.id, "app")
	}

	const callersPerTenant = 4
	var wg sync.WaitGroup
	errs := make(chan error, len(tenants)*callersPerTenant)
	for _, tn := range tenants {
		for range callersPerTenant {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := f.Services(context.Background(), tn.id, "app"); err != nil {
					errs <- err
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent cold Services: %v", err)
	}

	f.mu.Lock()
	watched := len(f.sealWatched)
	f.mu.Unlock()
	if watched != len(tenants) {
		t.Fatalf("%d barriers watched; want one per tenant (%d)", watched, len(tenants))
	}
}

// TestRaftBackendFactory_BarrierSealStopsAStartInFlight is the second Codex
// finding on #812: a founding shard waiting in WaitForShardServing runs on the
// host but sits only in f.starting, so the sealing observer, which listed
// f.shards alone, let the barrier wipe the key under its dedicated WAL. The
// seal now waits for that start to end and returns only once the shard is
// stopped. The start ends here as it does on a node: its wait for the shard to
// serve returns, by the caller's context ending.
func TestRaftBackendFactory_BarrierSealStopsAStartInFlight(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, tb := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", 1001, dataRoot)
	src.placements = map[raftShardKey]*placement.Placement{{tenantID: "rt", database: "a"}: noQuorumPlacement("rt", "a", 1001)}
	f.identitiesOverride = func(context.Context, uint64, uint64, bool, map[uint64]string) (map[uint64]string, error) {
		return nil, nil
	}
	startCtx, endStart := context.WithCancel(context.Background())
	defer endStart()

	started := resolveAsync(startCtx, f, "rt", "a")
	awaitStarting(t, f, "rt", "a")
	sealed := make(chan error, 1)
	go func() { sealed <- tb.Seal() }()

	// The seal lists the barrier as sealing, then waits on the start.
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		_, sealing := f.sealing[tb.Barrier()]
		return sealing
	}, 5*time.Second, 10*time.Millisecond, "the seal never listed the tenant's barrier as sealing")
	select {
	case err := <-sealed:
		t.Fatalf("Seal = %v while the tenant's start was in flight, want it to wait", err)
	case <-time.After(300 * time.Millisecond):
	}

	endStart()
	within(t, "Seal", func() {
		if err := <-sealed; err != nil {
			t.Errorf("Seal = %v, want nil", err)
		}
	})
	f.mu.Lock()
	_, inFlight := f.starting[raftShardKey{tenantID: "rt", database: "a"}]
	f.mu.Unlock()
	if inFlight {
		t.Fatal("Seal returned with the tenant's start still running on the host: the key was wiped under it")
	}
	requireAwaitLeader(t, "Services(a)", (<-started).err)
	if got := f.ListOnHost(); len(got) != 0 {
		t.Fatalf("ListOnHost after Seal = %v, want none", got)
	}
	if !tb.IsSealed() {
		t.Fatal("Seal left the tenant's barrier unsealed")
	}
}

// TestRaftBackendFactory_StartSucceedsAgainAfterUnseal checks that the seal's
// refusal of new starts lasts only until the barrier is unsealed: a start
// planned while the barrier was listed as sealing is refused, and once the
// unseal clears the listing the tenant's shard starts and serves again.
func TestRaftBackendFactory_StartSucceedsAgainAfterUnseal(t *testing.T) {
	host, mux := newSharedTestHostWithMux(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })

	ctx := context.Background()
	root, tb := registerVolumeTenant(t, reg, "su")
	const shardID = uint64(2402)
	src.add("su", "app", shardID, root)
	src.setDedicated("su", "app")
	if _, err := f.Services(ctx, "su", "app"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	// A plan made while the barrier was unsealed, then started after the
	// seal began: startPlanned refuses it.
	plan, err := f.planStart(ctx, "su", "app", true, false, "")
	if err != nil {
		t.Fatalf("planStart: %v", err)
	}
	if err := tb.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	f.mu.Lock()
	generation := f.generation
	f.mu.Unlock()
	if _, _, err := f.startPlanned(ctx, raftShardKey{tenantID: "su", database: "app"}, plan, generation); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("start planned before the seal, started after it = %v; want seal.ErrSealed", err)
	}

	if err := reg.UnsealTenant(ctx, "su", seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
	f.mu.Lock()
	_, sealing := f.sealing[tb.Barrier()]
	f.mu.Unlock()
	if sealing {
		t.Fatal("the unseal left the barrier listed as sealing")
	}
	svcs, err := f.Services(ctx, "su", "app")
	if err != nil {
		t.Fatalf("Services after unseal: %v", err)
	}
	if !mux.IsDedicated(shardID) {
		t.Fatal("the dedicated WAL was not registered again after unseal")
	}
	if err := svcs.KV.Put(ctx, "k", []byte("after-unseal")); err != nil {
		t.Fatalf("Put after unseal: %v", err)
	}
}

// TestRaftBackendFactory_PurgeDuringReadDropsThePlan is the second Codex
// finding on #772: a start that has read the placement and is reading its
// members' identities when the placement delete purges the database holds
// neither a cached shard nor a start in flight, so the purge left the
// generation alone and the plan went on to start the deleted shard, which
// nothing would ever stop. The purge must send the plan back to read the
// placement, which no longer names the database.
func TestRaftBackendFactory_PurgeDuringReadDropsThePlan(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", 1001, dataRoot)
	held := holdRead(t, f, 1001)

	a := resolveAsync(context.Background(), f, "rt", "a")
	held.awaitHeld(t)
	delete(src.entries, raftShardKey{tenantID: "rt", database: "a"})
	within(t, "CloseAndPurge of the database being planned", func() {
		if err := f.CloseAndPurge("rt", "a"); err != nil {
			t.Errorf("CloseAndPurge(a) = %v, want nil", err)
		}
	})

	held.unhold()
	if r := <-a; !errors.Is(r.err, ErrRaftDatabaseUnknown) {
		t.Fatalf("Services(a) = %v, want ErrRaftDatabaseUnknown: the purge must void the plan made before it", r.err)
	}
	if got := f.ListOnHost(); len(got) != 0 {
		t.Fatalf("ListOnHost = %v, want none: the purged database was started", got)
	}
}

// A predecessor's delayed teardown names its own shard; the successor
// recreated under the same name runs another shard and is neither stopped
// nor purged, the identity check and the teardown being one step.
func TestRaftBackendFactory_CloseShardIfOwnedLeavesTheSuccessor(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", shardOfb, dataRoot)
	ctx := context.Background()
	svcs, err := f.Services(ctx, "rt", "a")
	if err != nil {
		t.Fatalf("Services(a) = %v, want the successor started", err)
	}
	f.mu.Lock()
	dataDir := f.shards[raftShardKey{tenantID: "rt", database: "a"}].dataDir
	f.mu.Unlock()

	var other uint64
	within(t, "the predecessor's CloseShardIfOwned", func() {
		var err error
		if other, err = f.CloseShardIfOwned("rt", "a", shardOfa, true); err != nil {
			t.Errorf("CloseShardIfOwned(a, predecessor) = %v, want nil", err)
		}
	})
	if other != shardOfb {
		t.Fatalf("CloseShardIfOwned other = %d, want the successor's shard %d", other, shardOfb)
	}
	if got := f.ListOnHost(); !slices.Equal(got, []StartedShard{{TenantID: "rt", Database: "a", ShardID: shardOfb}}) {
		t.Fatalf("ListOnHost = %v, want the successor still running", got)
	}
	if _, err := os.Stat(dataDir); err != nil {
		t.Fatalf("successor data dir: %v, want it kept", err)
	}
	again, err := f.Services(ctx, "rt", "a")
	if err != nil || again != svcs {
		t.Fatalf("Services(a) after the predecessor's teardown = %v, %v, want the successor's services", again, err)
	}

	if other, err := f.CloseShardIfOwned("rt", "a", shardOfb, true); err != nil || other != 0 {
		t.Fatalf("CloseShardIfOwned(a, own shard) = %d, %v, want 0, nil", other, err)
	}
	if got := f.ListOnHost(); len(got) != 0 {
		t.Fatalf("ListOnHost = %v, want none after the owner's teardown", got)
	}
	if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("data dir after the owner's purge: %v, want it removed", err)
	}
}

// A predecessor start still in planStart when its teardown arrives holds
// neither a cached shard nor a start in flight; the teardown still voids
// the plan, which re-reads a placement that no longer names it.
func TestRaftBackendFactory_CloseShardIfOwnedVoidsAPlanInFlight(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", shardOfa, dataRoot)
	held := holdRead(t, f, shardOfa)

	a := resolveAsync(context.Background(), f, "rt", "a")
	held.awaitHeld(t)
	delete(src.entries, raftShardKey{tenantID: "rt", database: "a"})
	within(t, "CloseShardIfOwned of the database being planned", func() {
		if other, err := f.CloseShardIfOwned("rt", "a", shardOfa, true); err != nil || other != 0 {
			t.Errorf("CloseShardIfOwned(a) = %d, %v, want 0, nil", other, err)
		}
	})

	held.unhold()
	if r := <-a; !errors.Is(r.err, ErrRaftDatabaseUnknown) {
		t.Fatalf("Services(a) = %v, want ErrRaftDatabaseUnknown: the teardown must void the plan made before it", r.err)
	}
	if got := f.ListOnHost(); len(got) != 0 {
		t.Fatalf("ListOnHost = %v, want none: the torn-down database was started", got)
	}
}

// A successor's start held in planStart when the predecessor's teardown
// arrives is sent back to read the placement again, and starts the
// successor's shard: the teardown voids the plan without harming it.
func TestRaftBackendFactory_CloseShardIfOwnedReplansTheSuccessor(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", shardOfb, dataRoot)
	held := holdRead(t, f, shardOfb)

	a := resolveAsync(context.Background(), f, "rt", "a")
	held.awaitHeld(t)
	within(t, "the predecessor's CloseShardIfOwned during the successor's plan", func() {
		if other, err := f.CloseShardIfOwned("rt", "a", shardOfa, true); err != nil || other != 0 {
			t.Errorf("CloseShardIfOwned(a, predecessor) = %d, %v, want 0, nil", other, err)
		}
	})

	held.unhold()
	if r := <-a; r.err != nil {
		t.Fatalf("Services(a) = %v, want the successor started after a re-plan", r.err)
	}
	if got := f.ListOnHost(); !slices.Equal(got, []StartedShard{{TenantID: "rt", Database: "a", ShardID: shardOfb}}) {
		t.Fatalf("ListOnHost = %v, want the successor running", got)
	}
}

// A predecessor's teardown that has stopped its shard and not yet removed
// the directory the name maps to holds the name: the successor recreated
// under it waits for the purge to end, and its directory survives, where
// starting at once would have the purge delete the successor's state.
func TestRaftBackendFactory_PurgeHoldsTheNameUntilTheDirectoryIsGone(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", shardOfa, dataRoot)
	ctx := context.Background()
	if _, err := f.Services(ctx, "rt", "a"); err != nil {
		t.Fatalf("Services(a) = %v, want the predecessor started", err)
	}

	stopped := make(chan struct{})
	release := make(chan struct{})
	f.purgeHook = func() {
		close(stopped)
		<-release
	}
	waiting := make(chan struct{}, 1)
	f.purgeWaitHook = func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	}
	teardown := make(chan error, 1)
	go func() {
		_, err := f.CloseShardIfOwned("rt", "a", shardOfa, true)
		teardown <- err
	}()
	<-stopped

	delete(src.entries, raftShardKey{tenantID: "rt", database: "a"})
	src.add("rt", "a", shardOfb, dataRoot)
	succ := resolveAsync(ctx, f, "rt", "a")
	select {
	case <-waiting:
	case r := <-succ:
		close(release)
		t.Fatalf("Services(successor) = %v before the predecessor's purge ended, want it to wait for the purge", r.err)
	}
	close(release)
	if err := <-teardown; err != nil {
		t.Fatalf("CloseShardIfOwned(predecessor) = %v, want nil", err)
	}
	r := <-succ
	if r.err != nil {
		t.Fatalf("Services(successor) = %v, want it started after the purge", r.err)
	}
	f.mu.Lock()
	dataDir := f.shards[raftShardKey{tenantID: "rt", database: "a"}].dataDir
	f.mu.Unlock()
	if _, err := os.Stat(dataDir); err != nil {
		t.Fatalf("successor data dir: %v, want it kept by the predecessor's purge", err)
	}
	if got := f.ListOnHost(); !slices.Equal(got, []StartedShard{{TenantID: "rt", Database: "a", ShardID: shardOfb}}) {
		t.Fatalf("ListOnHost = %v, want the successor running", got)
	}
}

func TestRaftBackendFactory_PurgeWaitHonorsTheCallersContext(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", shardOfa, dataRoot)
	if _, err := f.Services(context.Background(), "rt", "a"); err != nil {
		t.Fatalf("Services(a) = %v, want the predecessor started", err)
	}

	stopped := make(chan struct{})
	release := make(chan struct{})
	f.purgeHook = func() {
		close(stopped)
		<-release
	}
	ctx, cancel := context.WithCancel(context.Background())
	// The caller gives up once it is waiting on the purge.
	f.purgeWaitHook = cancel
	teardown := make(chan error, 1)
	go func() {
		_, err := f.CloseShardIfOwned("rt", "a", shardOfa, true)
		teardown <- err
	}()
	<-stopped

	key := raftShardKey{tenantID: "rt", database: "a"}
	waiter := resolveAsync(ctx, f, "rt", "a")
	select {
	case r := <-waiter:
		if !errors.Is(r.err, context.Canceled) {
			close(release)
			t.Fatalf("Services(cancelled) = %v, want context.Canceled", r.err)
		}
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("Services(cancelled) still waits on the purge, want it to return the context's error")
	}
	f.mu.Lock()
	fenced := f.purging[key] != nil
	f.mu.Unlock()
	if !fenced {
		close(release)
		t.Fatal("the purge fence was removed by the cancelled waiter, want it kept until the purge ends")
	}

	close(release)
	if err := <-teardown; err != nil {
		t.Fatalf("CloseShardIfOwned(predecessor) = %v, want the purge completed", err)
	}
	f.mu.Lock()
	fenced = f.purging[key] != nil
	f.mu.Unlock()
	if fenced {
		t.Fatal("the purge fence is still installed after the purge ended")
	}
}

// TestRaftBackendFactory_CloseShardByIDStopsTheShardUnderItsName: a
// placement delete names only the shard. A shard id this host does not run
// names no database and leaves the running shard alone. Without purge the
// shard stops and its data directory stays, so it restarts on its own data;
// with purge the directory is removed too. CloseShardIfOwned without purge
// keeps the directory the same way.
func TestRaftBackendFactory_CloseShardByIDStopsTheShardUnderItsName(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	src.add("rt", "a", shardOfa, dataRoot)
	ctx := context.Background()
	start := func() string {
		t.Helper()
		if _, err := f.Services(ctx, "rt", "a"); err != nil {
			t.Fatalf("Services(a) = %v, want the shard started", err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.shards[raftShardKey{tenantID: "rt", database: "a"}].dataDir
	}
	running := []StartedShard{{TenantID: "rt", Database: "a", ShardID: shardOfa}}

	dataDir := start()
	if db, err := f.CloseShardByID("rt", shardOfb, true); err != nil || db != "" {
		t.Fatalf("CloseShardByID(shard not on this host) = %q, %v, want \"\", nil", db, err)
	}
	if got := f.ListOnHost(); !slices.Equal(got, running) {
		t.Fatalf("ListOnHost = %v, want %v still running", got, running)
	}

	if db, err := f.CloseShardByID("rt", shardOfa, false); err != nil || db != "a" {
		t.Fatalf("CloseShardByID(a, no purge) = %q, %v, want \"a\", nil", db, err)
	}
	if got := f.ListOnHost(); len(got) != 0 {
		t.Fatalf("ListOnHost = %v, want none after the stop", got)
	}
	if _, err := os.Stat(dataDir); err != nil {
		t.Fatalf("data dir after a stop without purge: %v, want it kept", err)
	}

	if got := start(); got != dataDir {
		t.Fatalf("restarted data dir = %q, want %q", got, dataDir)
	}
	if other, err := f.CloseShardIfOwned("rt", "a", shardOfa, false); err != nil || other != 0 {
		t.Fatalf("CloseShardIfOwned(a, no purge) = %d, %v, want 0, nil", other, err)
	}
	if got := f.ListOnHost(); len(got) != 0 {
		t.Fatalf("ListOnHost = %v, want none after the owner's stop", got)
	}
	if _, err := os.Stat(dataDir); err != nil {
		t.Fatalf("data dir after the owner's stop without purge: %v, want it kept", err)
	}

	start()
	if db, err := f.CloseShardByID("rt", shardOfa, true); err != nil || db != "a" {
		t.Fatalf("CloseShardByID(a, purge) = %q, %v, want \"a\", nil", db, err)
	}
	if got := f.ListOnHost(); len(got) != 0 {
		t.Fatalf("ListOnHost = %v, want none after the purge", got)
	}
	if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("data dir after the purge: %v, want it removed", err)
	}
}

// TestRaftBackendFactory_HomeGroupNamesTheHomeShard: a tenant's home group is
// the factory's host adapter and the shard of its home database; a tenant
// the factory cannot serve names no home group.
func TestRaftBackendFactory_HomeGroupNamesTheHomeShard(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	dataRoot, _ := registerVolumeTenant(t, reg, "rt")
	ctx := context.Background()
	if _, _, err := f.HomeGroup(ctx, "unregistered"); err == nil {
		t.Fatal("HomeGroup(unregistered tenant) = nil error, want the services refusal")
	}

	src.add("rt", database.TenantHomeName, shardOfa, dataRoot)
	host, shardID, err := f.HomeGroup(ctx, "rt")
	if err != nil {
		t.Fatalf("HomeGroup(rt) = %v, want the home group", err)
	}
	if shardID != shardOfa {
		t.Fatalf("HomeGroup(rt) shard = %d, want the home database's shard %d", shardID, shardOfa)
	}
	if host == nil || host != service.Host(f.adapter) {
		t.Fatalf("HomeGroup(rt) host = %v, want the factory's host adapter", host)
	}
}
