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

package backupschedule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// Of members that ask at the same time exactly one gets the claim, and the
// next one gets it as soon as it is released. The other claim is free
// throughout.
func TestClaim_OneHolder(t *testing.T) {
	onEachStateMachine(t, func(t *testing.T, kv kvstore.KVStore) {
		s := mustStore(t, kv)

		const members = 8
		held := make([]*claim, members)
		errs := make([]error, members)
		var wg sync.WaitGroup
		for i := range members {
			wg.Go(func() {
				held[i], errs[i] = s.claimer(claimCapture, fmt.Sprintf("member-%d", i), clock.Real()).take(t.Context())
			})
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatalf("take: %v", err)
		}
		holders := slices.DeleteFunc(held, func(c *claim) bool { return c == nil })
		if len(holders) != 1 {
			t.Fatalf("%d members hold the claim, want 1", len(holders))
		}
		holder := holders[0]
		if err := holder.beat(t.Context()); err != nil {
			t.Fatalf("the holder's beat: %v", err)
		}

		next := s.claimer(claimCapture, "next", clock.Real())
		mustNotTake(t, next)
		mustTake(t, s.claimer(claimRestoreTest, "next", clock.Real()))

		if err := holder.release(t.Context()); err != nil {
			t.Fatalf("release: %v", err)
		}
		if got := mustTake(t, next); got.tookOverFrom != "" {
			t.Fatalf("a released claim was taken over from %q", got.tookOverFrom)
		}
		wantLost(t, holder.beat(t.Context()), "")
	})
}

func TestClaim_StandingBeatIsTakenOver(t *testing.T) {
	onEachStateMachine(t, func(t *testing.T, kv kvstore.KVStore) {
		s := mustStore(t, kv)
		stopped := takeCapture(t, s, "stopped")

		clk := clocktest.New()
		watcher := s.claimer(claimCapture, "watcher", clk)
		mustNotTake(t, watcher)
		clk.Advance(claimStandsFor - time.Millisecond)
		mustNotTake(t, watcher)
		clk.Advance(time.Millisecond)
		taken := mustTake(t, watcher)
		if taken.tookOverFrom != "stopped" {
			t.Fatalf("took over from %q, want %q", taken.tookOverFrom, "stopped")
		}

		wantLost(t, stopped.beat(t.Context()), "watcher")
		if err := stopped.release(t.Context()); err != nil {
			t.Fatalf("release of a lost claim: %v", err)
		}
		if err := taken.beat(t.Context()); err != nil {
			t.Fatalf("the new holder's beat after the old one's release: %v", err)
		}
	})
}

func TestClaim_MovingBeatIsNot(t *testing.T) {
	onEachStateMachine(t, func(t *testing.T, kv kvstore.KVStore) {
		s := mustStore(t, kv)
		holder := takeCapture(t, s, "holder")

		clk := clocktest.New()
		watcher := s.claimer(claimCapture, "watcher", clk)
		mustNotTake(t, watcher)
		for range 6 {
			clk.Advance(claimStandsFor - time.Second)
			if err := holder.beat(t.Context()); err != nil {
				t.Fatalf("beat: %v", err)
			}
			mustNotTake(t, watcher)
		}
		// A watcher that was away for long has not watched the beat stand.
		if err := holder.beat(t.Context()); err != nil {
			t.Fatalf("beat: %v", err)
		}
		clk.Advance(24 * time.Hour)
		mustNotTake(t, watcher)
	})
}

// The members' clocks are more than a century apart, and only the watcher's
// own one counts.
func TestClaim_NoClockIsCompared(t *testing.T) {
	onEachStateMachine(t, func(t *testing.T, kv kvstore.KVStore) {
		s := mustStore(t, kv)
		early := clocktest.NewAt(time.Date(1970, 1, 2, 0, 0, 0, 0, time.UTC))
		late := clocktest.NewAt(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC))

		first := mustTake(t, s.claimer(claimCapture, "early", early))
		watcher := s.claimer(claimCapture, "late", late)
		mustNotTake(t, watcher)
		early.Advance(24 * time.Hour)
		mustNotTake(t, watcher)

		late.Advance(claimStandsFor)
		mustTake(t, watcher)
		wantLost(t, first.beat(t.Context()), "late")

		back := s.claimer(claimCapture, "early", early)
		mustNotTake(t, back)
		late.Advance(24 * time.Hour)
		mustNotTake(t, back)
		early.Advance(claimStandsFor)
		mustTake(t, back)

		// The stored claim gives no time that a member could compare.
		value, err := kv.Get(t.Context(), claimCapture.key())
		if err != nil {
			t.Fatalf("read the claim: %v", err)
		}
		var stored map[string]any
		if err := json.Unmarshal(value, &stored); err != nil {
			t.Fatalf("decode the claim: %v", err)
		}
		if got := slices.Sorted(maps.Keys(stored)); !slices.Equal(got, []string{"beat", "id", "member"}) {
			t.Fatalf("the stored claim has the fields %v", got)
		}
	})
}

// An attempt that landed although its answer was lost is recognised at the
// next one, with no wait; one that did not land is made again.
func TestClaim_TakeWithUnknownOutcome(t *testing.T) {
	for _, tc := range []struct {
		name   string
		landed bool
	}{{"landed", true}, {"did not land", false}} {
		t.Run(tc.name, func(t *testing.T) {
			kv := newFaultyStore()
			s := mustStore(t, kv)
			faults := kv.before
			if tc.landed {
				faults = kv.after
			}

			c := s.claimer(claimCapture, "a", clocktest.New())
			faults["PutIfAbsent"] = true
			if held, err := c.take(t.Context()); held != nil || !errors.Is(err, errStore) {
				t.Fatalf("take = %v, %v, want the store's error", held, err)
			}
			if err := mustTake(t, c).beat(t.Context()); err != nil {
				t.Fatalf("beat: %v", err)
			}

			clk := clocktest.New()
			other := s.claimer(claimCapture, "b", clk)
			mustNotTake(t, other)
			clk.Advance(claimStandsFor)
			faults["CompareAndSwap"] = true
			if held, err := other.take(t.Context()); held != nil || !errors.Is(err, errStore) {
				t.Fatalf("takeover = %v, %v, want the store's error", held, err)
			}
			if got := mustTake(t, other); got.tookOverFrom != "a" {
				t.Fatalf("took over from %q, want %q", got.tookOverFrom, "a")
			}
		})
	}
}

// A beat whose answer was lost does not cost the holder its claim, whichever
// operation comes next.
func TestClaim_BeatWithUnknownOutcome(t *testing.T) {
	write := []kvstore.KV{{Key: runPrefix + "x", Value: []byte("v")}}
	for _, next := range []struct {
		name string
		do   func(ctx context.Context, c *claim) error
	}{
		{"beat", func(ctx context.Context, c *claim) error { return c.beat(ctx) }},
		{"write", func(ctx context.Context, c *claim) error { return c.write(ctx, write) }},
		{"release", func(ctx context.Context, c *claim) error { return c.release(ctx) }},
	} {
		for _, landed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, landed %t", next.name, landed), func(t *testing.T) {
				kv := newFaultyStore()
				c := takeCapture(t, mustStore(t, kv), "a")
				if landed {
					kv.after["CompareAndSwap"] = true
				} else {
					kv.before["CompareAndSwap"] = true
				}
				if err := c.beat(t.Context()); !errors.Is(err, errStore) {
					t.Fatalf("beat = %v, want the store's error", err)
				}
				if err := next.do(t.Context(), c); err != nil {
					t.Fatalf("%s after a beat of unknown outcome: %v", next.name, err)
				}
			})
		}
	}
}

func TestClaim_ReleaseWithUnknownOutcome(t *testing.T) {
	for _, landed := range []bool{true, false} {
		t.Run(fmt.Sprintf("landed %t", landed), func(t *testing.T) {
			kv := newFaultyStore()
			s := mustStore(t, kv)
			c := takeCapture(t, s, "a")
			if landed {
				kv.after["CompareAndDelete"] = true
			} else {
				kv.before["CompareAndDelete"] = true
			}
			if err := c.release(t.Context()); !errors.Is(err, errStore) {
				t.Fatalf("release = %v, want the store's error", err)
			}
			wantLost(t, c.write(t.Context(), nil), "")
			if err := c.release(t.Context()); err != nil {
				t.Fatalf("second release: %v", err)
			}
			takeCapture(t, s, "b")
		})
	}
}

// A store that cannot be read says so, and the claim is not given up for it.
func TestClaim_UnreadableStore(t *testing.T) {
	kv := newFaultyStore()
	s := mustStore(t, kv)
	kv.before["Get"] = true
	if _, err := s.claimer(claimCapture, "a", clock.Real()).take(t.Context()); !errors.Is(err, errStore) {
		t.Fatalf("take = %v, want the store's error", err)
	}

	for _, op := range []func(*claim) error{
		func(c *claim) error { return c.beat(t.Context()) },
		func(c *claim) error { return c.write(t.Context(), nil) },
		func(c *claim) error { return c.release(t.Context()) },
	} {
		kv := newFaultyStore()
		c := takeCapture(t, mustStore(t, kv), "a")
		kv.after["CompareAndSwap"] = true
		if err := c.beat(t.Context()); !errors.Is(err, errStore) {
			t.Fatalf("beat = %v, want the store's error", err)
		}
		kv.before["Get"] = true
		if err := op(c); !errors.Is(err, errStore) {
			t.Fatalf("error = %v, want the store's", err)
		}
		if err := c.release(t.Context()); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
}

// refusingStore refuses every compare, although nothing changed.
type refusingStore struct{ *faultyStore }

func (refusingStore) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, nil
}

func TestClaim_RefusedCompareOfAnUnchangedClaim(t *testing.T) {
	c := takeCapture(t, mustStore(t, refusingStore{newFaultyStore()}), "a")
	if err := c.beat(t.Context()); !errors.Is(err, kvstore.ErrNotApplied) {
		t.Fatalf("beat = %v, want %v", err, kvstore.ErrNotApplied)
	}
	if err := c.write(t.Context(), []kvstore.KV{{Key: runPrefix + "x", Value: []byte("v")}}); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// A value that is no claim blocks the schedules no longer than a stopped
// member does.
func TestClaim_UnreadableClaimIsTakenOver(t *testing.T) {
	kv := newFaultyStore()
	if err := kv.Put(t.Context(), claimCapture.key(), []byte("not a claim")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got := takeOver(t, mustStore(t, kv), "a"); got.tookOverFrom != "" {
		t.Fatalf("took over from %q, want nobody", got.tookOverFrom)
	}
}

// A claim that was replaced between the watcher's read and its compare is not
// taken, and the watch starts anew.
func TestClaim_LostRaceForAStandingClaim(t *testing.T) {
	kv := &racingStore{faultyStore: newFaultyStore()}
	s := mustStore(t, kv)
	takeCapture(t, s, "a")
	clk := clocktest.New()
	c := s.claimer(claimCapture, "b", clk)
	mustNotTake(t, c)
	clk.Advance(claimStandsFor)
	kv.other = []byte(`{"member":"c","id":"other","beat":1}`)
	mustNotTake(t, c)
	mustNotTake(t, c)
	clk.Advance(claimStandsFor)
	if got := mustTake(t, c); got.tookOverFrom != "c" {
		t.Fatalf("took over from %q, want %q", got.tookOverFrom, "c")
	}
}

// racingStore stores other in the claim right before the next swap.
type racingStore struct {
	*faultyStore
	other []byte
}

func (r *racingStore) CompareAndSwap(ctx context.Context, key string, expected, value []byte) (bool, error) {
	if r.other != nil {
		if err := r.Put(ctx, key, r.other); err != nil {
			return false, err
		}
		r.other = nil
	}
	return r.faultyStore.CompareAndSwap(ctx, key, expected, value)
}

// keptClaim is a claim that keep holds, with the clock that drives its beats.
type keptClaim struct {
	*claim
	clk     *clocktest.Fake
	held    context.Context
	reports chan error
}

func keepCapture(t *testing.T, s *runStore) *keptClaim {
	t.Helper()
	k := &keptClaim{clk: clocktest.New(), reports: make(chan error)}
	k.claim = mustTake(t, s.claimer(claimCapture, "a", k.clk))
	var stop func()
	k.held, stop = k.keep(t.Context(), func(err error) { k.reports <- err })
	t.Cleanup(stop)
	return k
}

// beatNow returns the beat in the claim's record.
func (k *keptClaim) beatNow() uint64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.rec.Beat
}

// waitBeat waits until the beat is want.
func (k *keptClaim) waitBeat(t *testing.T, want uint64) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for k.beatNow() != want {
		if time.Now().After(deadline) {
			t.Fatalf("the beat is %d, want %d", k.beatNow(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestClaim_KeepRaisesTheBeatUntilTheClaimIsLost(t *testing.T) {
	kv := newFaultyStore()
	s := mustStore(t, kv)
	k := keepCapture(t, s)

	k.clk.Advance(claimBeatEvery - time.Second)
	if got := k.beatNow(); got != 1 {
		t.Fatalf("the beat is %d before its time, want 1", got)
	}
	k.clk.Advance(time.Second)
	k.waitBeat(t, 2)

	takeOver(t, s, "b")
	k.clk.Advance(claimBeatEvery)
	select {
	case <-k.held.Done():
	case <-time.After(30 * time.Second):
		t.Fatal("the work goes on although the claim is lost")
	}
	wantLost(t, context.Cause(k.held), "b")
}

func TestClaim_KeepReportsAFailedBeatAndGoesOn(t *testing.T) {
	kv := newFaultyStore()
	kv.before["CompareAndSwap"] = true
	k := keepCapture(t, mustStore(t, kv))

	k.clk.Advance(claimBeatEvery)
	select {
	case err := <-k.reports:
		if !errors.Is(err, errStore) {
			t.Fatalf("reported %v, want the store's error", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the failed beat was not reported")
	}
	if err := k.held.Err(); err != nil {
		t.Fatalf("the work was ended by one failed beat: %v", err)
	}
	k.clk.Advance(claimBeatEvery)
	k.waitBeat(t, 2)
}

func TestClaim_StopLeavesTheClaimHeld(t *testing.T) {
	s := mustStore(t, newFaultyStore())
	clk := clocktest.New()
	c := mustTake(t, s.claimer(claimCapture, "a", clk))
	held, stop := c.keep(t.Context(), func(err error) { t.Errorf("reported %v", err) })
	stop()
	if held.Err() == nil {
		t.Fatal("the context goes on after stop")
	}
	if err := c.beat(t.Context()); err != nil {
		t.Fatalf("beat after stop: %v", err)
	}
	if err := c.release(t.Context()); err != nil {
		t.Fatalf("release after stop: %v", err)
	}
}
