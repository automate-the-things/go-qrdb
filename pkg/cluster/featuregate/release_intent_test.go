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

package featuregate

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// intentBarrierKV holds each of the first two intent writes until both
// have been written, so two leaders' claims interleave write, write, list,
// list: the order in which a per-node lock alone admits both.
type intentBarrierKV struct {
	*memKV
	arrived atomic.Int32
	both    chan struct{}
}

func newIntentBarrierKV() *intentBarrierKV {
	return &intentBarrierKV{memKV: newMemKV(), both: make(chan struct{})}
}

func (k *intentBarrierKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	ok, err := k.memKV.PutIfAbsent(ctx, key, value)
	if strings.HasPrefix(key, ReleaseIntentPrefix) {
		switch k.arrived.Add(1) {
		case 1:
			select {
			case <-k.both:
			case <-time.After(10 * time.Second):
			}
		case 2:
			close(k.both)
		}
	}
	return ok, err
}

// intentsOf lists the intent keys kv holds for addr.
func intentsOf(t *testing.T, kv ActivationKV, addr string) []string {
	t.Helper()
	keys, err := kv.ListAll(context.Background(), ReleaseIntentPrefix+url.PathEscape(addr)+"/")
	require.NoError(t, err)
	return keys
}

// twoLeaders starts two gates -- system members 1 and 2 of an all-0.59
// membership -- over one system KV, with candidates n4 on 0.58 and n5 on
// 0.60 advertised, and returns each gate's binding for its candidate.
func twoLeaders(t *testing.T, kv ActivationKV) (a, b *Gate, bindA, bindB ConfigBinding) {
	t.Helper()
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	store := newLeaseStore()
	for id, addr := range map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000"} {
		store.advertiseRelease(t, id, addr, "0.59.0-alpha")
	}
	store.advertiseRelease(t, 4, "n4:7000", "0.58.0-alpha")
	store.advertiseRelease(t, 5, "n5:7000", "0.60.0-alpha")
	a = newGate(t, threeNodes())
	b, err := New(Config{Self: Self{ReplicaID: 2}, SystemShardID: systemShard, Members: threeNodes(), RefreshInterval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	require.NoError(t, a.Start(context.Background(), kv, store))
	require.NoError(t, b.Start(context.Background(), kv, store))
	bindA, err = a.AdmitReplicaAt(context.Background(), systemShard, "n4:7000")
	require.NoError(t, err, "0.58 is adjacent to every 0.59 member")
	bindB, err = b.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	require.NoError(t, err, "0.60 is adjacent to every 0.59 member")
	require.Equal(t, []string{"0.58.0-alpha"}, bindA.CandidateReleases)
	return a, b, bindA, bindB
}

// Two leaders in turn each admit a candidate adjacent to every member but
// not to the other's (0.58 and 0.60 into all-0.59). Each holds only its own
// proposal lock, and go-quicraft compares no release, so the intent claim
// is what keeps both adds from being proposed: with both intents written
// before either is checked, at most one proposes and the other is refused
// with the gap, and a refused claim leaves no intent behind.
func TestProposeBound_ConcurrentLeadersNeverBothAdmitAGap(t *testing.T) {
	kv := newIntentBarrierKV()
	a, b, bindA, bindB := twoLeaders(t, kv)

	var proposed atomic.Int32
	propose := func(<-chan struct{}) (<-chan struct{}, error) {
		proposed.Add(1)
		return nil, nil
	}
	errs := make([]error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); errs[0] = a.ProposeBound(context.Background(), systemShard, bindA, propose) }()
	go func() { defer wg.Done(); errs[1] = b.ProposeBound(context.Background(), systemShard, bindB, propose) }()
	wg.Wait()

	assert.LessOrEqual(t, proposed.Load(), int32(1), "both non-adjacent adds were proposed")
	refused := 0
	for i, err := range errs {
		if err == nil {
			continue
		}
		var gap *release.GapError
		require.ErrorAs(t, err, &gap)
		assert.Equal(t, "raft-membership", gap.Channel)
		refused++
		addr := []string{"n4:7000", "n5:7000"}[i]
		assert.Empty(t, intentsOf(t, kv, addr), "a refused claim left its intent")
	}
	assert.GreaterOrEqual(t, refused, 1)
}

// In turn, the first leader's add commits and keeps its intent; the second
// leader's non-adjacent candidate is refused on that intent and withdraws
// its own. Once the admitted member records its release, the intent is
// retired.
func TestProposeBound_SequentialLeadersRefuseOnALiveIntent(t *testing.T) {
	kv := newMemKV()
	a, b, bindA, bindB := twoLeaders(t, kv)

	require.NoError(t, a.ProposeBound(context.Background(), systemShard, bindA, func(<-chan struct{}) (<-chan struct{}, error) { return nil, nil }))
	assert.Equal(t, []string{ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/1/3"}, intentsOf(t, kv, "n4:7000"))

	ran := false
	var gap *release.GapError
	require.ErrorAs(t, b.ProposeBound(context.Background(), systemShard, bindB, func(<-chan struct{}) (<-chan struct{}, error) { ran = true; return nil, nil }), &gap)
	assert.False(t, ran)
	assert.Equal(t, release.GapError{Channel: "raft-membership", Local: "0.58.0-alpha", Peer: "0.60.0-alpha"}, *gap)
	assert.Empty(t, intentsOf(t, kv, "n5:7000"))

	// n4 joins as replica 4 and records its release: the record carries the
	// claim from here on.
	joined := threeNodes()
	joined.set(systemShard, 4, map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000", 4: "n4:7000"})
	t.Cleanup(releasetest.Set("0.58.0-alpha"))
	n4, err := New(Config{Self: Self{ReplicaID: 4}, SystemShardID: systemShard, Members: joined, RefreshInterval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { _ = n4.Close() })
	require.NoError(t, n4.EnforceRelease(context.Background(), kv))
	assert.Empty(t, intentsOf(t, kv, "n4:7000"), "the member's record did not retire its intent")
}

// An add refused before it reached raft (nil pending, an error) withdraws
// its intent.
func TestProposeBound_UncommittedAddWithdrawsItsIntent(t *testing.T) {
	kv := newMemKV()
	a, _, bindA, _ := twoLeaders(t, kv)

	refusedAdd := assert.AnError
	require.ErrorIs(t, a.ProposeBound(context.Background(), systemShard, bindA, func(<-chan struct{}) (<-chan struct{}, error) { return nil, refusedAdd }), refusedAdd)
	assert.Empty(t, intentsOf(t, kv, "n4:7000"))
}

// waitFenceEnd waits until g's proposal lock is free.
func waitFenceEnd(t *testing.T, g *Gate) {
	t.Helper()
	eventually(t, func() bool {
		if !g.proposeMu.TryLock() {
			return false
		}
		g.proposeMu.Unlock()
		return true
	}, "the ambiguous add's fence did not end")
}

// An ambiguous add whose resolution ended with its candidate not a member
// (here the configuration moved on) can still commit: go-quicraft checks the
// binding only at enqueue. Its intent stays, refusing a non-adjacent add
// through another leader and the claimant's own record pass, until the
// claimant restarts and its record pass retires it.
func TestProposeBound_AmbiguousAddKeepsItsIntentAfterItsResolutionEnds(t *testing.T) {
	kv := newMemKV()
	a, b, bindA, bindB := twoLeaders(t, kv)

	ambiguous := errors.New("add timed out, outcome unknown")
	pending := make(chan struct{})
	require.ErrorIs(t, a.ProposeBound(context.Background(), systemShard, bindA, func(<-chan struct{}) (<-chan struct{}, error) { return pending, ambiguous }), ambiguous)
	intent := []string{ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/1/3"}
	require.Equal(t, intent, intentsOf(t, kv, "n4:7000"))

	a.members.(*fakeMembers).set(systemShard, 4, map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000"})
	close(pending)
	waitFenceEnd(t, a)
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "an ambiguous add's intent was withdrawn while the add can still commit")

	var gap *release.GapError
	require.ErrorAs(t, b.ProposeBound(context.Background(), systemShard, bindB, func(<-chan struct{}) (<-chan struct{}, error) {
		t.Fatal("a non-adjacent add proposed past a kept intent")
		return nil, nil
	}), &gap)
	assert.Empty(t, intentsOf(t, kv, "n5:7000"))

	require.NoError(t, a.recordRelease(context.Background(), kv))
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "the claimant retired the intent of an add that can still commit")

	restarted := newGate(t, threeNodes())
	require.NoError(t, restarted.recordRelease(context.Background(), kv))
	assert.Empty(t, intentsOf(t, kv, "n4:7000"), "the restarted claimant kept its idle intent")
}

// A refused add whose withdrawal fails leaves its intent behind; a retry under
// the same configuration reuses that key (PutIfAbsent finds it) rather than
// creating one. When the retry is ambiguous, the reused key is what its add
// relies on, so it is kept like a created one: the claimant's idle rule does
// not retire it after the resolution ends while the add can still commit.
func TestProposeBound_AmbiguousRetryKeepsAReusedIntent(t *testing.T) {
	kv := &prefixFaultKV{memKV: newMemKV(), delFail: ReleaseIntentPrefix}
	a, b, bindA, bindB := twoLeaders(t, kv)
	intent := []string{ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/1/3"}

	refused := errors.New("add refused")
	require.ErrorIs(t, a.ProposeBound(context.Background(), systemShard, bindA, func(<-chan struct{}) (<-chan struct{}, error) { return nil, refused }), refused)
	require.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "the failed withdrawal left no intent behind")
	kv.mu.Lock()
	kv.delFail = ""
	kv.mu.Unlock()

	ambiguous := errors.New("add timed out, outcome unknown")
	pending := make(chan struct{})
	require.ErrorIs(t, a.ProposeBound(context.Background(), systemShard, bindA, func(<-chan struct{}) (<-chan struct{}, error) { return pending, ambiguous }), ambiguous)
	require.Equal(t, intent, intentsOf(t, kv, "n4:7000"))

	a.members.(*fakeMembers).set(systemShard, 4, map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000"})
	close(pending)
	waitFenceEnd(t, a)
	require.NoError(t, a.recordRelease(context.Background(), kv))
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "the claimant retired a reused intent its ambiguous add relies on")

	var gap *release.GapError
	require.ErrorAs(t, b.ProposeBound(context.Background(), systemShard, bindB, func(<-chan struct{}) (<-chan struct{}, error) {
		t.Fatal("a non-adjacent add proposed past a reused intent")
		return nil, nil
	}), &gap)
	assert.Empty(t, intentsOf(t, kv, "n5:7000"))
}

// An ambiguous add whose resolution ends while the system membership cannot
// be read keeps its intent: the add can still commit, so a later record pass
// that reads the candidate absent must not retire it by the Own and idle rule.
func TestProposeBound_AmbiguousAddKeepsItsIntentWhenMembershipIsUnreadable(t *testing.T) {
	kv := newMemKV()
	a, b, bindA, bindB := twoLeaders(t, kv)

	ambiguous := errors.New("add timed out, outcome unknown")
	pending := make(chan struct{})
	require.ErrorIs(t, a.ProposeBound(context.Background(), systemShard, bindA, func(<-chan struct{}) (<-chan struct{}, error) { return pending, ambiguous }), ambiguous)
	intent := []string{ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/1/3"}
	require.Equal(t, intent, intentsOf(t, kv, "n4:7000"))

	members := a.members.(*fakeMembers)
	setMembersErr(members, errors.New("membership unavailable"))
	close(pending)
	waitFenceEnd(t, a)
	setMembersErr(members, nil)
	members.set(systemShard, 4, map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000"})

	require.NoError(t, a.recordRelease(context.Background(), kv))
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "the claimant retired the intent of an add that can still commit")

	var gap *release.GapError
	require.ErrorAs(t, b.ProposeBound(context.Background(), systemShard, bindB, func(<-chan struct{}) (<-chan struct{}, error) {
		t.Fatal("a non-adjacent add proposed past a kept intent")
		return nil, nil
	}), &gap)
	assert.Empty(t, intentsOf(t, kv, "n5:7000"))
}

// TestProposeBound_CloseBeforeAnAmbiguousResultKeepsTheIntent closes the gate
// while the bound add is in flight, before its result reports an unknown
// outcome: the add may still commit, so its intent stays in the store, and
// the closed gate refuses a later bound add before claiming anything.
func TestProposeBound_CloseBeforeAnAmbiguousResultKeepsTheIntent(t *testing.T) {
	kv := newMemKV()
	a, _, bindA, _ := twoLeaders(t, kv)

	ambiguous := errors.New("add timed out, outcome unknown")
	err := a.ProposeBound(context.Background(), systemShard, bindA, func(stop <-chan struct{}) (<-chan struct{}, error) {
		require.NoError(t, a.Close())
		select {
		case <-stop:
		default:
			t.Fatal("Close did not stop the add's fence")
		}
		closed := make(chan struct{})
		close(closed)
		return closed, ambiguous
	})
	require.ErrorIs(t, err, ambiguous)
	intent := []string{ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/1/3"}
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "a shutdown withdrew the intent of an add that can still commit")

	require.NoError(t, a.recordRelease(context.Background(), kv))
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "the claimant retired the intent of an add that can still commit")

	var closedErr *ClosedError
	require.ErrorAs(t, a.ProposeBound(context.Background(), systemShard, bindA, func(<-chan struct{}) (<-chan struct{}, error) {
		t.Fatal("a closed gate proposed a bound add")
		return nil, nil
	}), &closedErr)
	assert.Equal(t, uint64(systemShard), closedErr.ShardID)
}

// A kept intent goes by the Recorded rule once its candidate is a committed
// member with a release record.
func TestRecordRelease_RetiresAKeptIntentOnceItsCandidateRecords(t *testing.T) {
	kv := newMemKV()
	a, _, bindA, _ := twoLeaders(t, kv)

	pending := make(chan struct{})
	require.NoError(t, a.ProposeBound(context.Background(), systemShard, bindA, func(<-chan struct{}) (<-chan struct{}, error) { return pending, nil }))
	close(pending)
	waitFenceEnd(t, a)
	key := ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/1/3"
	require.True(t, a.isKept(key))

	a.members.(*fakeMembers).set(systemShard, 4, map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000", 4: "n4:7000"})
	_, err := kv.PutIfAbsent(context.Background(), ReleasePrefix+"4/0.58.0-alpha", []byte("n4:7000"))
	require.NoError(t, err)
	require.NoError(t, a.recordRelease(context.Background(), kv))
	assert.Empty(t, intentsOf(t, kv, "n4:7000"), "a recorded candidate's kept intent was not retired")
	assert.False(t, a.isKept(key))
}

// allOnRelease records rel for members 1, 2 and 3 of threeNodes.
func allOnRelease(t *testing.T, kv ActivationKV, rel string) {
	t.Helper()
	for id, addr := range map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000"} {
		_, err := kv.PutIfAbsent(context.Background(), ReleasePrefix+strconv.FormatUint(id, 10)+"/"+rel, []byte(addr))
		require.NoError(t, err)
	}
}

// A member restarting onto 0.58 while a 0.60 candidate's add is claimed is
// refused on the intent, as it would be on the member, and its 0.58 record
// -- written before the check -- is withdrawn, the earlier one kept.
func TestEnforceRelease_RefusesARestartAcrossAClaimedCandidate(t *testing.T) {
	kv := newMemKV()
	allOnRelease(t, kv, "0.59.0-alpha")
	_, err := kv.PutIfAbsent(context.Background(), ReleaseIntentPrefix+"n5:7000/0.60.0-alpha/2/3", []byte("n5:7000"))
	require.NoError(t, err)
	t.Cleanup(releasetest.Set("0.58.0-alpha"))
	g := newGate(t, threeNodes())

	var gap *release.GapError
	require.ErrorAs(t, g.EnforceRelease(context.Background(), kv), &gap)
	assert.Equal(t, release.GapError{Channel: "raft-membership", Local: "0.58.0-alpha", Peer: "0.60.0-alpha"}, *gap)
	require.ErrorAs(t, g.Refusal(), &gap, "the refusal is kept for health reporting")
	assert.False(t, kv.has(ReleasePrefix+"1/0.58.0-alpha"), "a refused restart left its record")
	assert.True(t, kv.has(ReleasePrefix+"1/0.59.0-alpha"), "a refused restart removed an earlier record")
}

// TestStart_RetiresOwnAbandonedIntentBeforeTheRestartCheck: this node
// (replica 1, on 0.59) claimed a 0.58 candidate that never joined, then
// crashed. Its adjacent restart on 0.60 retires that intent by the Own and
// idle rule before the restart check, through Start and StartAdmission
// alike. Another claimant's intent still refuses the restart, and an own
// intent whose candidate is a committed member is not retired by that rule.
func TestStart_RetiresOwnAbandonedIntentBeforeTheRestartCheck(t *testing.T) {
	starts := map[string]func(*Gate, context.Context, ActivationKV, ...cluster.MembershipStore) error{
		"Start":          (*Gate).Start,
		"StartAdmission": (*Gate).StartAdmission,
	}
	for name, start := range starts {
		t.Run(name, func(t *testing.T) {
			t.Run("own abandoned intent is retired", func(t *testing.T) {
				t.Cleanup(releasetest.Set("0.60.0-alpha"))
				kv := newMemKV()
				allOnRelease(t, kv, "0.59.0-alpha")
				own := ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/1/1"
				_, err := kv.PutIfAbsent(context.Background(), own, []byte("n4:7000"))
				require.NoError(t, err)
				g := newGate(t, threeNodes())
				require.NoError(t, start(g, context.Background(), kv, newLeaseStore()))
				assert.False(t, kv.has(own), "this node's abandoned intent survived its restart")
				assert.True(t, kv.has(ReleasePrefix+"1/0.60.0-alpha"), "the adjacent restart did not record its release")
			})
			t.Run("another claimant's intent still refuses", func(t *testing.T) {
				t.Cleanup(releasetest.Set("0.60.0-alpha"))
				kv := newMemKV()
				allOnRelease(t, kv, "0.59.0-alpha")
				other := ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/3/1"
				_, err := kv.PutIfAbsent(context.Background(), other, []byte("n4:7000"))
				require.NoError(t, err)
				g := newGate(t, threeNodes())
				var gap *release.GapError
				require.ErrorAs(t, start(g, context.Background(), kv, newLeaseStore()), &gap)
				assert.Equal(t, release.GapError{Channel: "raft-membership", Local: "0.60.0-alpha", Peer: "0.58.0-alpha"}, *gap)
				assert.True(t, kv.has(other), "another claimant's intent was retired")
				assert.False(t, kv.has(ReleasePrefix+"1/0.60.0-alpha"), "a refused restart left its record")
			})
			t.Run("own intent for a committed member is kept", func(t *testing.T) {
				t.Cleanup(releasetest.Set("0.60.0-alpha"))
				kv, store := newMemKV(), newLeaseStore()
				for id, addr := range map[uint64]string{1: "n1:7000", 3: "n3:7000"} {
					_, err := kv.PutIfAbsent(context.Background(), ReleasePrefix+strconv.FormatUint(id, 10)+"/0.59.0-alpha", []byte(addr))
					require.NoError(t, err)
				}
				store.advertiseRelease(t, 2, "n2:7000", "0.59.0-alpha")
				member := ReleaseIntentPrefix + "n2:7000/0.58.0-alpha/1/1"
				_, err := kv.PutIfAbsent(context.Background(), member, []byte("n2:7000"))
				require.NoError(t, err)
				g := newGate(t, threeNodes())
				var gap *release.GapError
				require.ErrorAs(t, start(g, context.Background(), kv, store), &gap)
				assert.True(t, kv.has(member), "the idle rule retired an intent whose candidate is a committed member")
			})
		})
	}
}

// The reverse order: the 0.58 restart records first, while the leader's
// view still shows the member on 0.59, so the 0.60 candidate passes
// admission and its recheck; the claim then finds the 0.58 record and
// refuses the add.
func TestProposeBound_RefusesAnAddAcrossARecordedRestart(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv, store := newMemKV(), newLeaseStore()
	allOnRelease(t, kv, "0.59.0-alpha")
	for id, addr := range map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000"} {
		store.advertiseRelease(t, id, addr, "0.59.0-alpha")
	}
	store.advertiseRelease(t, 5, "n5:7000", "0.60.0-alpha")
	leader, err := New(Config{Self: Self{ReplicaID: 2}, SystemShardID: systemShard, Members: threeNodes(), RefreshInterval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { _ = leader.Close() })
	require.NoError(t, leader.Start(context.Background(), kv, store))
	binding, err := leader.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	require.NoError(t, err)

	restore := releasetest.Set("0.58.0-alpha")
	require.NoError(t, newGate(t, threeNodes()).EnforceRelease(context.Background(), kv), "no intent is claimed yet")
	restore()
	require.True(t, kv.has(ReleasePrefix+"1/0.58.0-alpha"))

	ran := false
	var gap *release.GapError
	require.ErrorAs(t, leader.ProposeBound(context.Background(), systemShard, binding, func(<-chan struct{}) (<-chan struct{}, error) { ran = true; return nil, nil }), &gap)
	assert.False(t, ran, "the add was proposed across the recorded restart")
	assert.Equal(t, release.GapError{Channel: "raft-membership", Local: "0.58.0-alpha", Peer: "0.60.0-alpha"}, *gap)
	assert.Empty(t, intentsOf(t, kv, "n5:7000"))
}

// TestRecordRelease_KeepsAnUnresolvedAddsIntentAfterItsClaimantLapses covers
// an intent whose claimant's advertisement is gone while its add, bound to
// the current configuration, can still commit: the intent stays and keeps
// refusing a restart across it.
func TestRecordRelease_KeepsAnUnresolvedAddsIntentAfterItsClaimantLapses(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv, store := newMemKV(), newLeaseStore()
	allOnRelease(t, kv, "0.59.0-alpha")
	for id, addr := range map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000"} {
		store.advertiseRelease(t, id, addr, "0.59.0-alpha")
	}
	pending := ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/3/3"
	_, err := kv.PutIfAbsent(context.Background(), pending, []byte("n4:7000"))
	require.NoError(t, err)

	member, err := New(Config{Self: Self{ReplicaID: 2}, SystemShardID: systemShard, Members: threeNodes(), RefreshInterval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { _ = member.Close() })
	require.NoError(t, member.Start(context.Background(), kv, store))
	require.NoError(t, member.recordRelease(context.Background(), kv))
	assert.True(t, kv.has(pending), "the intent of an add that can still commit was retired")

	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	var gap *release.GapError
	require.ErrorAs(t, newGate(t, threeNodes()).EnforceRelease(context.Background(), kv), &gap)
	assert.Equal(t, release.GapError{Channel: "raft-membership", Local: "0.60.0-alpha", Peer: "0.58.0-alpha"}, *gap)
}

// TestRecordRelease_KeepsAnotherClaimantsIntentAfterItsConfigurationMoved
// covers an intent another node claimed whose bound configuration is past.
func TestRecordRelease_KeepsAnotherClaimantsIntentAfterItsConfigurationMoved(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv := newMemKV()
	allOnRelease(t, kv, "0.59.0-alpha")
	orphan := ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/3/2"
	_, err := kv.PutIfAbsent(context.Background(), orphan, []byte("n4:7000"))
	require.NoError(t, err)
	system, err := threeNodes().GroupMembership(systemShard)
	require.NoError(t, err)
	require.Greater(t, system.ConfigChangeID, uint64(2))

	require.NoError(t, newGate(t, threeNodes()).recordRelease(context.Background(), kv))
	assert.True(t, kv.has(orphan), "another claimant's intent was retired because the configuration moved")

	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	var gap *release.GapError
	require.ErrorAs(t, newGate(t, threeNodes()).EnforceRelease(context.Background(), kv), &gap)
}

// TestRecordRelease_KeepsAZeroBoundIntentOfAnotherClaimant covers an intent
// bound to configuration change 0, which Raft never compares: only its
// claimant or its candidate's record retires it.
func TestRecordRelease_KeepsAZeroBoundIntentOfAnotherClaimant(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv := newMemKV()
	allOnRelease(t, kv, "0.59.0-alpha")
	unbound := ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/3/0"
	_, err := kv.PutIfAbsent(context.Background(), unbound, []byte("n4:7000"))
	require.NoError(t, err)
	require.NoError(t, newGate(t, threeNodes()).recordRelease(context.Background(), kv))
	assert.True(t, kv.has(unbound), "another claimant's intent bound to 0 was retired")
}

// TestRecordRelease_RetiresOwnIntentWhenNoAddIsInFlight covers an intent
// this node claimed in an earlier process (or failed to withdraw): with
// proposeMu free no add of this node sits between claim and outcome, so a
// record pass, the one EnforceRelease runs at boot included, retires it.
// Another claimant's intent is kept: an unstarted gate cannot tell whether
// that claimant is live.
func TestRecordRelease_RetiresOwnIntentWhenNoAddIsInFlight(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv := newMemKV()
	allOnRelease(t, kv, "0.59.0-alpha")
	own := ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/1/3"
	other := ReleaseIntentPrefix + "n5:7000/0.60.0-alpha/2/3"
	for key, addr := range map[string]string{own: "n4:7000", other: "n5:7000"} {
		_, err := kv.PutIfAbsent(context.Background(), key, []byte(addr))
		require.NoError(t, err)
	}
	g := newGate(t, threeNodes())
	require.NoError(t, g.recordRelease(context.Background(), kv))
	assert.False(t, kv.has(own), "this node's idle intent was kept")
	assert.True(t, kv.has(other), "another claimant's intent bound to the current configuration was retired")
}

// TestRecordRelease_KeepsAnIntentWhileItsAddIsInFlight: while the add's
// outcome is pending, neither the claimant's record pass (proposeMu held by
// the fence) nor another member's (the claimant is advertised) retires the
// intent; an outcome without a commit keeps it.
func TestRecordRelease_KeepsAnIntentWhileItsAddIsInFlight(t *testing.T) {
	kv := newMemKV()
	a, b, bindA, _ := twoLeaders(t, kv)

	pending := make(chan struct{})
	require.NoError(t, a.ProposeBound(context.Background(), systemShard, bindA, func(<-chan struct{}) (<-chan struct{}, error) { return pending, nil }))
	intent := []string{ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/1/3"}
	require.Equal(t, intent, intentsOf(t, kv, "n4:7000"))

	require.NoError(t, a.recordRelease(context.Background(), kv))
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "the claimant retired the intent of its in-flight add")
	require.NoError(t, b.recordRelease(context.Background(), kv))
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "a member retired the intent of a live claimant")

	close(pending)
	waitFenceEnd(t, a)
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "an outcome without a commit withdrew the intent")
	require.NoError(t, a.recordRelease(context.Background(), kv))
	assert.Equal(t, intent, intentsOf(t, kv, "n4:7000"), "an outcome without a commit let the claimant retire the intent")
}

// TestRetireIntents_PermanentlyRemovedClaimantsIntentIsRetired: the claimant
// persists an intent, crashes before proposing, and is removed and replaced.
// While it is a committed member its intent holds (only it may retire it);
// once its removal commits, any node retires the intent, and a later
// non-adjacent admission is decided on the surviving releases alone.
func TestRetireIntents_PermanentlyRemovedClaimantsIntentIsRetired(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv, store := newMemKV(), newLeaseStore()
	members := threeNodes()
	for id, addr := range map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000", 6: "n6:7000"} {
		store.advertiseRelease(t, id, addr, "0.59.0-alpha")
	}
	store.advertiseRelease(t, 4, "n4:7000", "0.58.0-alpha")
	store.advertiseRelease(t, 5, "n5:7000", "0.60.0-alpha")

	claimant, err := New(Config{Self: Self{ReplicaID: 3}, SystemShardID: systemShard, Members: members, RefreshInterval: time.Hour})
	require.NoError(t, err)
	require.NoError(t, claimant.Start(context.Background(), kv, store))
	bind4, err := claimant.AdmitReplicaAt(context.Background(), systemShard, "n4:7000")
	require.NoError(t, err)
	_, created, _, err := claimant.claimRelease(bind4)
	require.NoError(t, err)
	stranded := []string{ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/3/3"}
	require.Equal(t, stranded, created)
	// The claimant crashes before proposing: nothing withdraws the intent.
	require.NoError(t, claimant.Close())

	leader := newGate(t, members)
	require.NoError(t, leader.Start(context.Background(), kv, store))
	require.NoError(t, leader.recordRelease(context.Background(), kv))
	assert.Equal(t, stranded, intentsOf(t, kv, "n4:7000"), "another node retired a live claimant's intent")
	bind5, err := leader.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	require.NoError(t, err)
	var gap *release.GapError
	require.ErrorAs(t, leader.ProposeBound(context.Background(), systemShard, bind5, func(<-chan struct{}) (<-chan struct{}, error) {
		t.Fatal("a non-adjacent add proposed past a live claimant's intent")
		return nil, nil
	}), &gap)
	assert.Equal(t, release.GapError{Channel: "raft-membership", Local: "0.58.0-alpha", Peer: "0.60.0-alpha"}, *gap)

	// The claimant is permanently removed and replaced by replica 6.
	members.set(systemShard, 5, map[uint64]string{1: "n1:7000", 2: "n2:7000", 6: "n6:7000"})
	require.NoError(t, leader.recordRelease(context.Background(), kv))
	assert.Empty(t, intentsOf(t, kv, "n4:7000"), "a removed claimant's intent stranded later admissions")

	bind5, err = leader.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	require.NoError(t, err)
	proposed := false
	require.NoError(t, leader.ProposeBound(context.Background(), systemShard, bind5, func(<-chan struct{}) (<-chan struct{}, error) {
		proposed = true
		return nil, nil
	}))
	assert.True(t, proposed, "the admission was not decided on the surviving releases")
}

// An admission-only gate runs no refresh loop, so nothing calls recordRelease
// after StartAdmission: the admission itself retires the intent of a claimant
// removed after the gate started, and the replacement add is decided on the
// surviving releases without a restart.
func TestStartAdmission_RetiresAClaimantRemovedAfterStart(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv, store := newMemKV(), newLeaseStore()
	members := threeNodes()
	for id, addr := range map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000", 6: "n6:7000"} {
		store.advertiseRelease(t, id, addr, "0.59.0-alpha")
	}
	store.advertiseRelease(t, 4, "n4:7000", "0.58.0-alpha")
	store.advertiseRelease(t, 5, "n5:7000", "0.60.0-alpha")

	survivor := newGate(t, members)
	require.NoError(t, survivor.StartAdmission(context.Background(), kv, store))

	claimant, err := New(Config{Self: Self{ReplicaID: 3}, SystemShardID: systemShard, Members: members, RefreshInterval: time.Hour})
	require.NoError(t, err)
	require.NoError(t, claimant.Start(context.Background(), kv, store))
	bind4, err := claimant.AdmitReplicaAt(context.Background(), systemShard, "n4:7000")
	require.NoError(t, err)
	_, created, _, err := claimant.claimRelease(bind4)
	require.NoError(t, err)
	stranded := []string{ReleaseIntentPrefix + "n4:7000/0.58.0-alpha/3/3"}
	require.Equal(t, stranded, created)
	// The claimant crashes before proposing: nothing withdraws the intent.
	require.NoError(t, claimant.Close())

	bind5, err := survivor.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	require.NoError(t, err)
	var gap *release.GapError
	require.ErrorAs(t, survivor.ProposeBound(context.Background(), systemShard, bind5, func(<-chan struct{}) (<-chan struct{}, error) {
		t.Fatal("a non-adjacent add proposed past a live claimant's intent")
		return nil, nil
	}), &gap)
	assert.Equal(t, stranded, intentsOf(t, kv, "n4:7000"), "the admission retired a live claimant's intent")

	// The claimant is permanently removed and replaced by replica 6, after
	// the admission-only gate started.
	members.set(systemShard, 5, map[uint64]string{1: "n1:7000", 2: "n2:7000", 6: "n6:7000"})
	bind5, err = survivor.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	require.NoError(t, err)
	proposed := false
	require.NoError(t, survivor.ProposeBound(context.Background(), systemShard, bind5, func(<-chan struct{}) (<-chan struct{}, error) {
		proposed = true
		return nil, nil
	}))
	assert.True(t, proposed, "an admission-only gate kept refusing on a removed claimant's intent")
	assert.Empty(t, intentsOf(t, kv, "n4:7000"), "a removed claimant's intent stranded later admissions")
	assert.False(t, survivor.Activated(GuardedWrites), "release housekeeping activated a feature on an admission-only gate")
}
