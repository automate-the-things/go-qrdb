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

// A lease keep-alive is renewed in the leader's memory unless the leader has
// checkpointed the lease, when it is a replicated command (pkg/lease:
// Lessor.RenewLocal, Lessor.ApplyCheckpoints); a new leader floors every
// deadline at now + effective TTL + failover grace, where the effective TTL is
// the lease's checkpoint if it has one (Lessor.Promote). Proving the
// cross-replica half needs a REAL multi-node Raft group with one Lessor and one
// expiry sweeper per replica, which is what sdk/go/testutil/raftharness builds.

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// failoverCheckpointInterval keeps the checkpoint, and so every replication
// wait below, short: every lease is checkpointed within it.
const failoverCheckpointInterval = 100 * time.Millisecond

// noPeriodicCheckpoint is a checkpoint interval no test outlives, so the only
// checkpoint is the one a test asks for.
const noPeriodicCheckpoint = time.Hour

// leaseReplica is one member of a lease failover cluster: its Lessor, the
// service over its host, and the sweeper that serves it.
type leaseReplica struct {
	lessor *lease.Lessor
	svc    LeaseServicer
}

// startLeaseFailoverCluster starts a 3-host group on shardID in which every
// replica keeps its leases in a Lessor of its own and runs the production
// sweeper wiring (RunExpiry gated on this replica leading, checkpointing
// through the service every interval, with grace as the failover grace).
func startLeaseFailoverCluster(t *testing.T, shardID uint64, interval, grace time.Duration) (*raftharness.Cluster, []*leaseReplica) {
	t.Helper()
	const hostCount = 3
	c := raftharness.NewCluster(t, hostCount)
	members := make(map[uint64]string, hostCount)
	for i := range c.Hosts {
		members[uint64(i+1)] = c.Addrs[i]
	}

	ctx, cancel := context.WithCancel(context.Background())
	var sweepers sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		sweepers.Wait()
	})

	replicas := make([]*leaseReplica, hostCount)
	for i, host := range c.Hosts {
		lr := lease.NewLessor()
		createFn, err := statemachine.ResolveTypedWithStorage("memory", "", statemachine.StorageConfig{}, statemachine.WithKVLessor(lr))
		if err != nil {
			t.Fatalf("ResolveTypedWithStorage: %v", err)
		}
		if err := host.StartShard(members, false, createFn, quicraftconfig.Config{
			ShardID: shardID, ReplicaID: uint64(i + 1), MemberIdentities: c.Identities,
		}); err != nil {
			t.Fatalf("StartShard(host %d): %v", i, err)
		}
		// Every replica runs this binary, so the lease-checkpoint gate is
		// open (see alwaysEnabledHost).
		adapter := alwaysEnabledHost{raftbackend.New(host)}
		replicas[i] = &leaseReplica{lessor: lr, svc: NewLeaseService(adapter, shardID)}

		replicaID := uint64(i + 1)
		sweepers.Add(1)
		go func() {
			defer sweepers.Done()
			lr.RunExpiry(ctx, 50*time.Millisecond,
				func() bool {
					id, known, err := host.LeaderID(shardID)
					return err == nil && known && id == replicaID
				},
				replicas[replicaID-1].svc.Revoke,
				slog.Default(),
				lease.WithCheckpoint(interval, NewLeaseCheckpointer(adapter, shardID)),
				lease.WithFailoverGrace(grace),
			)
		}()
	}
	c.WaitReadable(t, shardID, c.Hosts...)
	return c, replicas
}

// waitForLease polls until cond holds for lease id on every replica.
func waitForLease(t *testing.T, replicas []*leaseReplica, id int64, what string, cond func(*lease.Lease) bool) {
	t.Helper()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	expired := time.After(raftharness.Bound)
	for i, r := range replicas {
		for !cond(r.lessor.Lookup(id)) {
			select {
			case <-poll.C:
			case <-expired:
				t.Fatalf("replica %d: %s did not hold within %s", i+1, what, raftharness.Bound)
			}
		}
	}
}

// waitForDeadlineFrom polls until every replica holds lease id with a deadline
// at or after bound. Lookup truncates the remaining TTL to whole seconds, so a
// read taken at t that reports n > 0 seconds proves a deadline no earlier than
// t + n. That lower bound stays at or after bound for nearly the whole of a
// deadline that is, where a threshold on RemainingTTL alone one second below
// the TTL holds for only the second after the replica applied the renewal: the
// replicas are read in turn, so a slow first replica could spend the next
// one's second before it was ever read.
func waitForDeadlineFrom(t *testing.T, replicas []*leaseReplica, id int64, bound time.Time) {
	t.Helper()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	expired := time.After(raftharness.Bound)
	for i, r := range replicas {
		for {
			at := time.Now()
			if l := r.lessor.Lookup(id); l != nil && l.RemainingTTL > 0 &&
				!at.Add(time.Duration(l.RemainingTTL)*time.Second).Before(bound) {
				break
			}
			select {
			case <-poll.C:
			case <-expired:
				t.Fatalf("replica %d: no deadline at or after %s within %s", i+1, bound.Format(time.RFC3339Nano), raftharness.Bound)
			}
		}
	}
}

// TestLeaseKeepAlive_CheckpointedLeaseRenewsOnEveryReplica proves a keep-alive
// of a lease the leader has checkpointed is not kept in the leader's memory:
// it goes through the log, so it extends the lease on the followers too.
// Without that a follower's deadline would stay at the one the grant set, and
// the checkpoint would claim less time than the lease has.
func TestLeaseKeepAlive_CheckpointedLeaseRenewsOnEveryReplica(t *testing.T) {
	t.Parallel()

	const shardID = uint64(9101)
	const ttl = int64(6)

	// No failover grace: the first election's promotion may land just after
	// the grant, and a grace would then lift the deadline this test measures.
	c, replicas := startLeaseFailoverCluster(t, shardID, failoverCheckpointInterval, 0)
	leaderIdx, _ := waitForLeaderExcept(t, c.Hosts, shardID, nil)
	ctx := context.Background()

	granted, err := replicas[leaderIdx].svc.Grant(ctx, ttl)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	waitForLease(t, replicas, granted.ID, "the grant applied", func(l *lease.Lease) bool { return l != nil })

	// Let the grant's deadline run down well below the TTL. RemainingTTL
	// truncates, so a replica that reads ttl-2 or less holds a deadline before
	// that read plus ttl-1 seconds: once every replica has, none holds one at
	// or after grantBound, and a deadline there can only be the renewal's.
	waitForLease(t, replicas, granted.ID, "the grant's deadline running down", func(l *lease.Lease) bool {
		return l != nil && l.RemainingTTL <= ttl-2
	})
	grantBound := time.Now().Add(time.Duration(ttl-1) * time.Second)

	if _, err := replicas[leaderIdx].svc.KeepAlive(ctx, granted.ID); err != nil {
		t.Fatalf("KeepAlive: %v", err)
	}
	waitForDeadlineFrom(t, replicas, granted.ID, grantBound)
}

// TestLeaseFailover_NewLeaderFloorsTheDeadlineAtTTLPlusGrace proves what a
// leader change does to a lease: the new leader never expires it early -- it
// outlives its own TTL -- and revokes it, on every replica, only once the
// failover grace has run out.
func TestLeaseFailover_NewLeaderFloorsTheDeadlineAtTTLPlusGrace(t *testing.T) {
	t.Parallel()

	const shardID = uint64(9102)
	const ttl = int64(1)
	const grace = 3 * time.Second

	c, replicas := startLeaseFailoverCluster(t, shardID, failoverCheckpointInterval, grace)
	leaderIdx, leaderReplicaID := waitForLeaderExcept(t, c.Hosts, shardID, nil)
	ctx := context.Background()

	granted, err := replicas[leaderIdx].svc.Grant(ctx, ttl)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	waitForLease(t, replicas, granted.ID, "the grant applied", func(l *lease.Lease) bool { return l != nil })

	target := leaderReplicaID%uint64(len(c.Hosts)) + 1
	if err := c.Hosts[leaderIdx].RequestLeaderTransfer(ctx, shardID, target); err != nil {
		t.Fatalf("RequestLeaderTransfer: %v", err)
	}
	newLeaderIdx, newLeaderReplicaID := waitForLeaderExcept(t, c.Hosts, shardID, map[uint64]bool{leaderReplicaID: true})
	newLeader := replicas[newLeaderIdx].lessor

	// Promotion floors the deadline at now + effective TTL + grace, however
	// little of the original TTL was left when leadership moved. A live lease's
	// checkpoint is rounded up to a whole second, so with a one-second TTL the
	// effective TTL is the TTL either way.
	floor := ttl + int64(grace/time.Second) - 1
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	expired := time.After(raftharness.Bound)
	for l := newLeader.Lookup(granted.ID); l == nil || l.RemainingTTL < floor; l = newLeader.Lookup(granted.ID) {
		select {
		case <-poll.C:
		case <-expired:
			t.Fatalf("new leader (replica %d) never floored the deadline at TTL+grace", newLeaderReplicaID)
		}
	}
	promoted := time.Now()

	// The lease outlives its own TTL: nothing revokes it inside the grace.
	// Every replica is checked throughout the window, not only at its end.
	outlived := time.After(time.Duration(ttl)*time.Second + 500*time.Millisecond)
	for inWindow := true; ; {
		for i, r := range replicas {
			if !r.lessor.Has(granted.ID) {
				t.Fatalf("replica %d lost the lease %s after promotion, inside the grace", i+1, time.Since(promoted))
			}
		}
		if !inWindow {
			break
		}
		select {
		case <-poll.C:
		case <-outlived:
			inWindow = false
		}
	}

	// Once the grace is spent the new leader revokes it on every replica.
	waitForLease(t, replicas, granted.ID, "the revocation", func(l *lease.Lease) bool { return l == nil })
	if elapsed := time.Since(promoted); elapsed < grace-time.Second {
		t.Fatalf("lease revoked %s after promotion, want it held for about the %s grace", elapsed, grace)
	}
}

// TestLeaseFailover_NewLeaderCountsFromTheOnDemandCheckpoint proves the
// guarantee the checkpoints exist for: a leader that checkpoints before it
// hands leadership over (LeaseService.CheckpointAll) leaves the next leader
// counting each lease from what it had left, not from a full TTL. No periodic
// checkpoint runs, so the only one is the one asked for.
func TestLeaseFailover_NewLeaderCountsFromTheOnDemandCheckpoint(t *testing.T) {
	t.Parallel()

	const shardID = uint64(9103)
	const ttl = int64(10)

	c, replicas := startLeaseFailoverCluster(t, shardID, noPeriodicCheckpoint, 0)
	leaderIdx, leaderReplicaID := waitForLeaderExcept(t, c.Hosts, shardID, nil)
	ctx := context.Background()

	granted, err := replicas[leaderIdx].svc.Grant(ctx, ttl)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	waitForLease(t, replicas, granted.ID, "the grant's deadline running down", func(l *lease.Lease) bool {
		return l != nil && l.RemainingTTL <= ttl-3
	})

	if err := replicas[leaderIdx].svc.(*LeaseService).CheckpointAll(ctx); err != nil {
		t.Fatalf("CheckpointAll: %v", err)
	}
	target := leaderReplicaID%uint64(len(c.Hosts)) + 1
	if err := c.Hosts[leaderIdx].RequestLeaderTransfer(ctx, shardID, target); err != nil {
		t.Fatalf("RequestLeaderTransfer: %v", err)
	}
	newLeaderIdx, newLeaderReplicaID := waitForLeaderExcept(t, c.Hosts, shardID, map[uint64]bool{leaderReplicaID: true})

	// The new leader promotes on its next sweep tick. Promotion that counted
	// from the full TTL would put the lease back at ttl; counting from the
	// checkpoint keeps it at or below the ttl-2 the checkpoint rounded up to.
	newLeader := replicas[newLeaderIdx].lessor
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	settled := time.After(500 * time.Millisecond)
	for watching := true; watching; {
		l := newLeader.Lookup(granted.ID)
		if l == nil {
			t.Fatalf("new leader (replica %d) dropped the lease", newLeaderReplicaID)
		}
		if l.RemainingTTL > ttl-2 {
			t.Fatalf("new leader (replica %d) counts the lease from %ds, want at most the %ds checkpointed",
				newLeaderReplicaID, l.RemainingTTL, ttl-2)
		}
		select {
		case <-poll.C:
		case <-settled:
			watching = false
		}
	}
}

const expiredRenewalGuard = 5 * time.Second

// expiringPrimary is a lease primary whose expiry loop has judged a 3s lease
// expired and proposed its revoke. The proposal's apply waits on stall, as on
// a stalled disk; revokeErr, when set, makes the proposal fail instead.
type expiringPrimary struct {
	lr       *lease.Lessor
	clk      *clocktest.Fake
	id       int64
	leading  atomic.Bool
	ticks    chan struct{}
	stall    chan struct{}
	proposed chan struct{}
}

func startExpiringPrimary(t *testing.T, revokeErr error) *expiringPrimary {
	t.Helper()
	p := &expiringPrimary{
		clk:      clocktest.NewAt(time.Unix(1_000_000, 0)),
		ticks:    make(chan struct{}, 16),
		stall:    make(chan struct{}),
		proposed: make(chan struct{}, 16),
	}
	p.lr = lease.NewLessor(lease.WithClock(p.clk))
	l, err := p.lr.Grant(nopLeaseWriter{}, 3)
	if err != nil {
		t.Fatal(err)
	}
	p.id = l.ID
	p.leading.Store(true)

	isLeader := func() bool {
		v := p.leading.Load()
		p.ticks <- struct{}{}
		return v
	}
	revoke := func(ctx context.Context, id int64) error {
		p.proposed <- struct{}{}
		if revokeErr != nil {
			return revokeErr
		}
		select {
		case <-p.stall:
		case <-ctx.Done():
			return ctx.Err()
		}
		_, err := p.lr.Revoke(nopLeaseWriter{}, id)
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.lr.RunExpiry(ctx, time.Second, isLeader, revoke, nil)
	}()
	t.Cleanup(func() {
		cancel()
		arrive(t, done, "the expiry loop stopping")
	})

	p.awaitTick(t) // the start-up test
	armCtx, cancelArm := context.WithTimeout(ctx, expiredRenewalGuard)
	defer cancelArm()
	if err := p.clk.BlockUntil(armCtx, 1); err != nil {
		t.Fatalf("the sweeper never armed its ticker: %v", err)
	}
	p.clk.Advance(4 * time.Second)
	p.awaitTick(t)
	select {
	case <-p.proposed:
	case <-time.After(expiredRenewalGuard):
		t.Fatal("the expiry loop never proposed the revoke")
	}
	return p
}

// arrive receives from ch, failing after expiredRenewalGuard with the step
// that did not arrive: a test of this file fails rather than hangs.
func arrive[T any](t *testing.T, ch <-chan T, step string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(expiredRenewalGuard):
		t.Fatalf("%s never arrived", step)
	}
}

func (p *expiringPrimary) awaitTick(t *testing.T) {
	t.Helper()
	select {
	case <-p.ticks:
	case <-time.After(expiredRenewalGuard):
		t.Fatal("the sweeper never consulted its leadership test")
	}
}

// host answers the keep-alive read the way the lease state machine's Lookup
// does, from the lessor, and records whether anything was proposed.
func (p *expiringPrimary) host(read chan<- struct{}, proposed *atomic.Bool) *mockHost {
	return &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			q, ok := query.(LeaseKeepAliveQuery)
			if !ok {
				return nil, errors.New("lease test: unexpected query")
			}
			l, err := p.lr.RenewLocal(q.ID)
			read <- struct{}{}
			if err != nil {
				return nil, err
			}
			return l, nil
		},
		syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			proposed.Store(true)
			return sm.Result{
				Value: uint64(p.id),
				Data:  protocol.EncodeLeaseInfo(p.id, 3, 3, nil),
			}, nil
		},
	}
}

type nopLeaseWriter struct{}

func (nopLeaseWriter) Set([]byte, []byte) error { return nil }
func (nopLeaseWriter) Delete([]byte) error      { return nil }

type keepAliveAnswer struct {
	lease *Lease
	err   error
}

func keepAliveAsync(svc LeaseServicer, id int64) <-chan keepAliveAnswer {
	answer := make(chan keepAliveAnswer, 1)
	go func() {
		l, err := svc.KeepAlive(context.Background(), id)
		answer <- keepAliveAnswer{lease: l, err: err}
	}()
	return answer
}

func receiveKeepAlive(t *testing.T, answer <-chan keepAliveAnswer) keepAliveAnswer {
	t.Helper()
	select {
	case a := <-answer:
		return a
	case <-time.After(expiredRenewalGuard):
		t.Fatal("KeepAlive never answered")
		return keepAliveAnswer{}
	}
}

// TestLeaseService_KeepAlive_ExpiredLeaseAnswersNotFoundOnceItsStalledRevokeApplies
// is main run 55593: a keep-alive reaches the primary after the lease's
// deadline, while its revoke is proposed and held back by a stalled disk. It
// must not answer that the lease lives on; it answers that the lease is gone
// once the revoke applies, and proposes nothing that could revive it.
func TestLeaseService_KeepAlive_ExpiredLeaseAnswersNotFoundOnceItsStalledRevokeApplies(t *testing.T) {
	p := startExpiringPrimary(t, nil)
	read := make(chan struct{}, 4)
	var proposed atomic.Bool
	svc := NewLeaseService(p.host(read, &proposed), 1)

	answer := keepAliveAsync(svc, p.id)
	select {
	case <-read:
	case <-time.After(expiredRenewalGuard):
		t.Fatal("KeepAlive never read the lease")
	}
	select {
	case a := <-answer:
		t.Fatalf("KeepAlive answered (%+v, %v) while the lease's revoke was in flight", a.lease, a.err)
	default:
	}

	close(p.stall)
	a := receiveKeepAlive(t, answer)
	var lnf *LeaseNotFoundError
	if !errors.As(a.err, &lnf) || lnf.LeaseID != p.id {
		t.Fatalf("KeepAlive after the revoke applied = (%+v, %v), want *LeaseNotFoundError for %d", a.lease, a.err, p.id)
	}
	if proposed.Load() {
		t.Fatal("KeepAlive proposed a renewal of a revoked lease")
	}
}

// TestLeaseService_KeepAlive_ExpiredLeaseRenewsThroughTheLogWhenThePrimaryStandsDown:
// the replica that refused the renewal stops expiring leases before the
// revoke lands, so the next primary decides and the renewal goes to the log.
func TestLeaseService_KeepAlive_ExpiredLeaseRenewsThroughTheLogWhenThePrimaryStandsDown(t *testing.T) {
	p := startExpiringPrimary(t, errors.New("lease test: revoke proposal lost"))
	read := make(chan struct{}, 4)
	var proposed atomic.Bool
	svc := NewLeaseService(p.host(read, &proposed), 1)

	answer := keepAliveAsync(svc, p.id)
	select {
	case <-read:
	case <-time.After(expiredRenewalGuard):
		t.Fatal("KeepAlive never read the lease")
	}
	if proposed.Load() {
		t.Fatal("KeepAlive went to the log before the primary stood down")
	}

	p.leading.Store(false)
	p.clk.Advance(time.Second)
	p.awaitTick(t)
	a := receiveKeepAlive(t, answer)
	if a.err != nil {
		t.Fatalf("KeepAlive after the primary stood down: %v", a.err)
	}
	if !proposed.Load() || a.lease.ID != p.id {
		t.Fatalf("KeepAlive = %+v, proposed %v; want the lease renewed through the log", a.lease, proposed.Load())
	}
}

// TestLeaseService_KeepAlive_ExpiredLeaseWaitEndsWithTheCaller: a caller that
// gives up while the revoke is stalled gets a read error carrying its
// context's error, not a renewal.
func TestLeaseService_KeepAlive_ExpiredLeaseWaitEndsWithTheCaller(t *testing.T) {
	p := startExpiringPrimary(t, nil)
	t.Cleanup(func() { close(p.stall) })
	read := make(chan struct{}, 4)
	var proposed atomic.Bool
	svc := NewLeaseService(p.host(read, &proposed), 1)

	ctx, cancel := context.WithCancel(context.Background())
	answer := make(chan error, 1)
	go func() {
		_, err := svc.KeepAlive(ctx, p.id)
		answer <- err
	}()
	arrive(t, read, "KeepAlive reading the lease")
	cancel()
	select {
	case err := <-answer:
		var re *ReadError
		if !errors.As(err, &re) || !errors.Is(err, context.Canceled) {
			t.Fatalf("KeepAlive after cancel = %v, want *ReadError wrapping context.Canceled", err)
		}
	case <-time.After(expiredRenewalGuard):
		t.Fatal("KeepAlive did not end with its caller")
	}
	if proposed.Load() {
		t.Fatal("KeepAlive proposed after its caller gave up")
	}
}
