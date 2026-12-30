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
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// testSettlePolicy is a wait long enough that no test here outlasts it by
// accident, with a poll short enough that retries cost nothing.
var testSettlePolicy = SettlePolicy{Budget: 10 * time.Second, Attempt: time.Second, Poll: time.Millisecond}

// settleAttempts returns an attempt func answering errs, one per call, then
// "ok", and a pointer to its call count.
func settleAttempts(errs ...error) (func(context.Context) (string, error), *int) {
	calls := 0
	return func(context.Context) (string, error) {
		calls++
		if calls <= len(errs) {
			return "partial", errs[calls-1]
		}
		return "ok", nil
	}, &calls
}

// lostRead is a read whose ReadIndex was forwarded to a leader killed before
// it replied: go-quicraft answers it with nothing, so it waits for its context
// and then reports the elapsed deadline as quicraft does.
func lostRead(ctx context.Context) (string, error) {
	<-ctx.Done()
	return "partial", &ReadError{Err: quicraft.ErrTimeout}
}

func TestSettleLeadership_WaitsOutElection(t *testing.T) {
	attempt, calls := settleAttempts(
		&ReadError{Err: quicraft.ErrTimeout},
		&NotLeaderError{},
		&ReadError{Err: quicraft.ErrReadIndexNotReady},
	)
	v, err := SettleLeadership(context.Background(), testSettlePolicy, attempt)
	if err != nil || v != "ok" {
		t.Fatalf("SettleLeadership = (%q, %v), want (\"ok\", nil)", v, err)
	}
	if *calls != 4 {
		t.Fatalf("calls = %d, want 3 elections and the answer", *calls)
	}
}

func TestSettleLeadership_NonTransientErrorIsFinal(t *testing.T) {
	final := errors.New("not found")
	attempt, calls := settleAttempts(final)
	v, err := SettleLeadership(context.Background(), testSettlePolicy, attempt)
	if !errors.Is(err, final) || v != "partial" {
		t.Fatalf("SettleLeadership = (%q, %v), want the attempt's own answer (\"partial\", %v)", v, err, final)
	}
	if *calls != 1 {
		t.Fatalf("calls = %d, want a final error never retried", *calls)
	}
}

// TestSettleLeadership_ElectionOutlastsBudget: an election that never ends is
// cut by the budget. Whether the budget leaves room for a retry depends on how
// fast the runner is, so only the bound is asserted here; the retry itself is
// TestSettleLeadership_WaitsOutElection's.
func TestSettleLeadership_ElectionOutlastsBudget(t *testing.T) {
	calls := 0
	policy := testSettlePolicy
	policy.Budget = 20 * time.Millisecond
	v, err := SettleLeadership(context.Background(), policy, func(context.Context) (string, error) {
		calls++
		return "partial", &ReadError{Err: quicraft.ErrTimeout}
	})
	if !errors.Is(err, quicraft.ErrTimeout) || v != "" {
		t.Fatalf("SettleLeadership = (%q, %v), want the zero value and the election's %v", v, err, quicraft.ErrTimeout)
	}
	if calls < 1 {
		t.Fatalf("calls = %d, want at least the first attempt", calls)
	}
}

// noPoll is a poll timer for a wait that must never reach its poll.
func noPoll(t *testing.T) func(time.Duration) <-chan time.Time {
	return func(d time.Duration) <-chan time.Time {
		t.Errorf("polled for %v, want no retry", d)
		return nil
	}
}

func TestSettleLeadership_CancelledContextIsNotRetried(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	attempt, calls := settleAttempts(&ReadError{Err: quicraft.ErrTimeout})
	v, err := settleLeadership(ctx, testSettlePolicy, attempt, noPoll(t))
	if !errors.Is(err, quicraft.ErrTimeout) || v != "" {
		t.Fatalf("SettleLeadership = (%q, %v), want the zero value and the election's error", v, err)
	}
	if *calls != 1 {
		t.Fatalf("calls = %d, want a cancelled request never retried", *calls)
	}
}

// TestSettleLeadership_ContextEndsDuringPoll: the poll timer ends the caller's
// context and never fires itself, so only the context can end the wait, and
// it does so strictly during the poll.
func TestSettleLeadership_ContextEndsDuringPoll(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls, polls := 0, 0
	v, err := settleLeadership(ctx, testSettlePolicy, func(context.Context) (string, error) {
		calls++
		return "partial", &ReadError{Err: quicraft.ErrTimeout}
	}, func(d time.Duration) <-chan time.Time {
		polls++
		if d != testSettlePolicy.Poll {
			t.Errorf("poll = %v, want the policy's %v", d, testSettlePolicy.Poll)
		}
		cancel()
		return nil
	})
	if !errors.Is(err, quicraft.ErrTimeout) || v != "" {
		t.Fatalf("SettleLeadership = (%q, %v), want the zero value and the election's error", v, err)
	}
	if calls != 1 || polls != 1 {
		t.Fatalf("calls = %d, polls = %d, want the context to end the first poll before a second attempt", calls, polls)
	}
}

// TestSettleLeadership_NonTransientErrorAfterContextEndsIsFinal: an attempt
// that answers with anything but an election keeps its own answer, even once
// the caller's context has ended.
func TestSettleLeadership_NonTransientErrorAfterContextEndsIsFinal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	final := errors.New("not found")
	attempt, calls := settleAttempts(final)
	v, err := settleLeadership(ctx, testSettlePolicy, attempt, noPoll(t))
	if !errors.Is(err, final) || v != "partial" || *calls != 1 {
		t.Fatalf("SettleLeadership = (%q, %v) after %d calls, want the attempt's own answer after 1", v, err, *calls)
	}
}

// TestSettleLeadership_LostReadRetriedOnNextLeader: reads issued while the
// killed leader is still the one the follower knows are lost, and only a new
// attempt reaches the next leader. Each attempt is bounded, so the election
// costs a few lost attempts and the read is answered within the budget.
func TestSettleLeadership_LostReadRetriedOnNextLeader(t *testing.T) {
	policy := SettlePolicy{Budget: 2 * time.Second, Attempt: 20 * time.Millisecond, Poll: time.Millisecond}
	elected := time.Now().Add(100 * time.Millisecond)
	calls := 0
	v, err := SettleLeadership(context.Background(), policy, func(ctx context.Context) (string, error) {
		calls++
		if time.Now().Before(elected) {
			return lostRead(ctx)
		}
		return "ok", nil
	})
	if err != nil || v != "ok" {
		t.Fatalf("SettleLeadership = (%q, %v), want the next leader's answer", v, err)
	}
	if calls < 2 {
		t.Fatalf("calls = %d, want lost attempts retried before the answer", calls)
	}
}

// TestSettleLeadership_NeverAnsweredEndsWithBudget: a read that is never
// answered still ends, and with the budget -- the last attempt is cut at it,
// not left to run its own bound past it.
func TestSettleLeadership_NeverAnsweredEndsWithBudget(t *testing.T) {
	policy := SettlePolicy{Budget: 400 * time.Millisecond, Attempt: 300 * time.Millisecond, Poll: time.Millisecond}
	calls := 0
	start := time.Now()
	v, err := SettleLeadership(context.Background(), policy, func(ctx context.Context) (string, error) {
		calls++
		return lostRead(ctx)
	})
	elapsed := time.Since(start)
	if !errors.Is(err, quicraft.ErrTimeout) || v != "" {
		t.Fatalf("SettleLeadership = (%q, %v), want the zero value and the lost read's %v", v, err, quicraft.ErrTimeout)
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want the first attempt's bound and the budget's remainder", calls)
	}
	if elapsed < policy.Budget || elapsed >= policy.Budget+policy.Attempt/2 {
		t.Fatalf("elapsed = %v, want the wait to end with the %v budget", elapsed, policy.Budget)
	}
}

func TestSettlePolicy_ZeroFieldsReadAsDefault(t *testing.T) {
	if got := (SettlePolicy{}).orDefault(); got != DefaultSettlePolicy {
		t.Fatalf("zero policy = %+v, want %+v", got, DefaultSettlePolicy)
	}
	set := SettlePolicy{Budget: time.Second, Attempt: time.Millisecond, Poll: time.Microsecond}
	if got := set.orDefault(); got != set {
		t.Fatalf("set policy = %+v, want it unchanged", got)
	}
	if got := (SettlePolicy{Attempt: time.Millisecond}).orDefault(); got.Attempt != time.Millisecond || got.Budget != DefaultSettlePolicy.Budget || got.Poll != DefaultSettlePolicy.Poll {
		t.Fatalf("partial policy = %+v, want only the zero fields defaulted", got)
	}
}

// TestSettle_WaitsOutElection: a write proposed into an election -- one a
// stepping-down leader may have accepted among them -- lands once a leader
// takes it.
func TestSettle_WaitsOutElection(t *testing.T) {
	attempt, calls := settleAttempts(
		&ProposeError{Err: &quicraft.MaybeAppliedError{Err: &quicraft.NotLeaderError{ShardID: 1}}},
		&NotLeaderError{},
	)
	err := Settle(context.Background(), testSettlePolicy, func(ctx context.Context) error {
		_, err := attempt(ctx)
		return err
	})
	if err != nil {
		t.Fatalf("Settle = %v, want nil", err)
	}
	if *calls != 3 {
		t.Fatalf("calls = %d, want 2 elections and the answer", *calls)
	}
}

// TestSettle_NonTransientErrorIsFinal: a refusal that is not an election is
// the write's answer, returned at once.
func TestSettle_NonTransientErrorIsFinal(t *testing.T) {
	final := errors.New("statemachine: lease not configured")
	calls := 0
	err := Settle(context.Background(), testSettlePolicy, func(context.Context) error {
		calls++
		return final
	})
	if !errors.Is(err, final) || calls != 1 {
		t.Fatalf("Settle = %v after %d calls, want %v after 1", err, calls, final)
	}
}

// TestSettle_ElectionOutlastsBudget: an election longer than the budget
// leaves its own error standing.
func TestSettle_ElectionOutlastsBudget(t *testing.T) {
	policy := SettlePolicy{Budget: 20 * time.Millisecond, Attempt: time.Second, Poll: time.Millisecond}
	err := Settle(context.Background(), policy, func(context.Context) error {
		return &ProposeError{Err: quicraft.ErrTimeout}
	})
	if !errors.Is(err, quicraft.ErrTimeout) {
		t.Fatalf("Settle = %v, want the election's %v", err, quicraft.ErrTimeout)
	}
}

// TestSettle_AttemptBoundedByPolicy: a write that is never answered gets its
// own attempt deadline, so the next attempt can reach the next leader within
// the budget rather than the first hanging until the caller's context ends.
func TestSettle_AttemptBoundedByPolicy(t *testing.T) {
	policy := SettlePolicy{Budget: time.Second, Attempt: 20 * time.Millisecond, Poll: time.Millisecond}
	calls := 0
	err := Settle(context.Background(), policy, func(ctx context.Context) error {
		calls++
		if calls < 3 {
			_, err := lostRead(ctx)
			return err
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("Settle = %v after %d calls, want nil after 3", err, calls)
	}
}

// storeWrapError stands for a store layer above this package that wraps a read
// error with Unwrap, as tenant.StoreError does.
type storeWrapError struct{ err error }

func (e *storeWrapError) Error() string { return "store: " + e.err.Error() }
func (e *storeWrapError) Unwrap() error { return e.err }

// TestLeadershipTransient_ElectionErrors: every error of a shard electing a
// leader or moving it is transient, bare or wrapped as a read failure and
// again by a store above it.
func TestLeadershipTransient_ElectionErrors(t *testing.T) {
	cases := map[string]error{
		"timeout":                 quicraft.ErrTimeout,
		"aborted":                 quicraft.ErrAborted,
		"quicraft not leader":     quicraft.ErrNotLeader,
		"shard not ready":         quicraft.ErrShardNotReady,
		"read index not ready":    quicraft.ErrReadIndexNotReady,
		"transfer in progress":    quicraft.ErrTransferInProgress,
		"not leader, none known":  &NotLeaderError{ShardID: 1},
		"not leader, leader read": &NotLeaderError{ShardID: 1, LeaderID: 2, LeaderAddress: "db.example.com:7000"},
	}
	for name, err := range cases {
		t.Run(name, func(t *testing.T) {
			if !LeadershipTransient(err) {
				t.Errorf("LeadershipTransient(%v) = false, want true", err)
			}
			wrapped := &storeWrapError{err: &ReadError{Err: err}}
			if !LeadershipTransient(wrapped) {
				t.Errorf("LeadershipTransient(%v) = false, want true through wrappers", wrapped)
			}
		})
	}
}

// transportNotLeaderError has the shape of the SDK transport's
// *transport.NotLeaderError: its own type carrying the not-leader refusal,
// with no *NotLeaderError in its chain, recognised by NotLeaderShard.
type transportNotLeaderError struct{ shardID uint64 }

func (e *transportNotLeaderError) Error() string {
	return "transport: not leader for shard 1, leader unknown"
}

func (e *transportNotLeaderError) NotLeaderShard() uint64 { return e.shardID }

// A not-leader refusal a transport carried as its own type is the same
// election state: a replica closed while its shard is leaderless gets it
// from the embedded transport, never the service type.
func TestLeadershipTransient_TransportNotLeader(t *testing.T) {
	err := error(&transportNotLeaderError{shardID: 1})
	if !LeadershipTransient(err) {
		t.Errorf("LeadershipTransient(%v) = false, want true", err)
	}
	wrapped := &storeWrapError{err: &ReadError{Err: err}}
	if !LeadershipTransient(wrapped) {
		t.Errorf("LeadershipTransient(%v) = false, want true through wrappers", wrapped)
	}
}

// TestLeadershipTransient_OtherErrorsAreFinal: nothing that is not an
// election is transient, so a caller waiting one out never masks it.
func TestLeadershipTransient_OtherErrorsAreFinal(t *testing.T) {
	cases := map[string]error{
		"nil":              nil,
		"key not found":    &ReadError{Err: &KeyNotFoundError{Key: "k"}},
		"canceled":         quicraft.ErrCanceled,
		"busy":             quicraft.ErrBusy,
		"dropped":          quicraft.ErrDropped,
		"rejected":         quicraft.ErrRejected,
		"context canceled": context.Canceled,
		"plain":            errors.New("tenant record corrupt"),
	}
	for name, err := range cases {
		t.Run(name, func(t *testing.T) {
			if LeadershipTransient(err) {
				t.Errorf("LeadershipTransient(%v) = true, want false", err)
			}
			if err != nil && LeadershipTransient(&storeWrapError{err: err}) {
				t.Errorf("LeadershipTransient(wrapped %v) = true, want false", err)
			}
		})
	}
}

// newLeaderHost is the go-quicraft surface of a shard whose leader was just
// elected: it knows its leader, and refuses the first notReady committed-
// membership reads with quicraft.ErrReadIndexNotReady, as go-quicraft does
// until the leader's no-op commits in its term. Every other method is the
// embedded nil interface: the identity resolve must not reach one.
type newLeaderHost struct {
	raftbackend.QuicraftHost
	notReady int64
	reads    atomic.Int64
}

func (h *newLeaderHost) LeaderID(uint64) (uint64, bool, error) { return 1, true, nil }

func (h *newLeaderHost) SyncGetShardMembership(context.Context, uint64) (*quicraft.Membership, error) {
	if h.reads.Add(1) <= h.notReady {
		return nil, quicraft.ErrReadIndexNotReady
	}
	return clusteredMockHost().memberships[shard.ShardKV], nil
}

// transportAdapter is the Raft host adapter of a node with a transport: the
// adapter's own NodeIdentity is "" without a concrete *quicraft.Host, and a
// transport-less host resolves no identities at all. The membership read is
// the adapter's.
type transportAdapter struct{ *raftbackend.HostAdapter }

var _ AdminHost = (*transportAdapter)(nil)

func (transportAdapter) NodeIdentity() string { return identityOne }

func newLeaderAdapter(inner *newLeaderHost) transportAdapter {
	return transportAdapter{raftbackend.NewWithInner(nil, inner)}
}

// TestResolveMemberIdentity_WaitsForNewLeadersFirstCommit drives the member-
// identity resolve an admin AddMember/AddObserverMember makes through the Raft
// host adapter while the shard's new leader has not yet committed in its
// term. The read waits for that commit and resolves the identity; it used to
// fail the admin write UNAVAILABLE (go-qrdb#668, run 53645).
func TestResolveMemberIdentity_WaitsForNewLeadersFirstCommit(t *testing.T) {
	inner := &newLeaderHost{notReady: 2}
	host := newLeaderAdapter(inner)

	got, err := ResolveMemberIdentity(context.Background(), host, shard.ShardKV, 2, "two.example:1", "")
	if err != nil {
		t.Fatalf("ResolveMemberIdentity = %v, want the read to wait out the new leader's first commit", err)
	}
	if got != identityTwo {
		t.Fatalf("identity = %q, want %q", got, identityTwo)
	}
	if n := inner.reads.Load(); n != 3 {
		t.Fatalf("membership reads = %d, want 3 (two refused, one served)", n)
	}
}

// TestResolveMemberIdentity_FirstCommitWaitEndsAtCallerDeadline proves the
// wait is the request's own: a leader that never commits fails the resolve at
// the caller's deadline with the membership-unavailable refusal, still
// matching quicraft.ErrReadIndexNotReady.
func TestResolveMemberIdentity_FirstCommitWaitEndsAtCallerDeadline(t *testing.T) {
	inner := &newLeaderHost{notReady: 1 << 40}
	host := newLeaderAdapter(inner)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := ResolveMemberIdentity(ctx, host, shard.ShardKV, 2, "two.example:1", "")
	var mie *MemberIdentityError
	if !errors.As(err, &mie) || mie.Refusal() != IdentityMembershipUnavailable {
		t.Fatalf("ResolveMemberIdentity = %v, want *MemberIdentityError refusing IdentityMembershipUnavailable", err)
	}
	if !errors.Is(err, quicraft.ErrReadIndexNotReady) {
		t.Fatalf("ResolveMemberIdentity = %v, want it to match quicraft.ErrReadIndexNotReady", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("resolve took %s, want the caller's 50ms deadline to bound it", elapsed)
	}
}
