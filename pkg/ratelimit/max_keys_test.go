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

package ratelimit

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// withMaxKeys gives the limiter n cells instead of maxKeys, so a test reaches
// the bound with a handful of keys.
func withMaxKeys(n int) TokenBucketOption {
	return func(l *TokenBucketLimiter) {
		l.cells = make([]atomic.Pointer[bucket], n)
	}
}

// heldKeys counts the keys the limiter holds, and fails when a held key has
// no cell of its own: such a key would not count towards the bound.
func heldKeys(t *testing.T, l *TokenBucketLimiter) int {
	t.Helper()
	n := 0
	l.buckets.Range(func(key, value any) bool {
		n++
		b := asBucket(value)
		if b.key != key {
			t.Errorf("the bucket of %q is held under %q", b.key, key)
		}
		if l.cells[b.cell].Load() != b {
			t.Errorf("key %q is held without a cell", b.key)
		}
		return true
	})
	return n
}

// TestTokenBucketLimiter_KeysStayAtTheBound fills a limiter of the default
// size past its bound: every request of a new key is admitted, and the number
// of keys held stops at maxKeys.
func TestTokenBucketLimiter_KeysStayAtTheBound(t *testing.T) {
	l := newTestLimiter(t, newFakeClock(time.Now()))
	policy := Policy{RatePerSecond: 1, Burst: 2}

	for i := range maxKeys {
		if allowed, _ := l.Allow(strconv.Itoa(i), policy); !allowed {
			t.Fatalf("the first request of key %d was refused", i)
		}
	}
	if got := heldKeys(t, l); got != maxKeys {
		t.Fatalf("keys held after %d keys = %d, want all of them", maxKeys, got)
	}
	for i := range maxKeys / 4 {
		if allowed, _ := l.Allow("past-"+strconv.Itoa(i), policy); !allowed {
			t.Fatalf("the first request of key %d past the bound was refused", i)
		}
	}
	if got := heldKeys(t, l); got != maxKeys {
		t.Fatalf("keys held past the bound = %d, want %d", got, maxKeys)
	}
}

// TestTokenBucketLimiter_FloodKeepsDrainedBucket: at the bound a new key
// replaces a bucket close to full, so a flood of keys asked about once does
// not hand a drained key a fresh burst.
func TestTokenBucketLimiter_FloodKeepsDrainedBucket(t *testing.T) {
	l := NewTokenBucketLimiter(withClock(newFakeClock(time.Now()).Now),
		withSweepTicks(make(chan time.Time)), withMaxKeys(2*evictWindow))
	t.Cleanup(func() { _ = l.Close() })
	policy := Policy{RatePerSecond: 1, Burst: 5}

	for range policy.Burst {
		if allowed, _ := l.Allow("drained", policy); !allowed {
			t.Fatal("a request within the burst was refused")
		}
	}
	for i := range 100 * evictWindow {
		l.Allow(strconv.Itoa(i), policy)
	}
	if allowed, retryAfter := l.Allow("drained", policy); allowed || retryAfter <= 0 {
		t.Fatalf("Allow = %v, retryAfter %v after the flood; want the drained key still refused", allowed, retryAfter)
	}
	if got := heldKeys(t, l); got != 2*evictWindow {
		t.Fatalf("keys held = %d, want %d", got, 2*evictWindow)
	}
}

// TestTokenBucketLimiter_ReclaimedCellIsUsedAgain: a key the reaper reclaims
// gives its cell back, so a new key takes that one and no other key goes.
func TestTokenBucketLimiter_ReclaimedCellIsUsedAgain(t *testing.T) {
	clock := newFakeClock(time.Now())
	ticks := make(chan time.Time)
	l := NewTokenBucketLimiter(withClock(clock.Now), WithIdleTTL(time.Second), withSweepTicks(ticks), withMaxKeys(2))
	t.Cleanup(func() { _ = l.Close() })

	fast, slow := Policy{RatePerSecond: 1, Burst: 1}, Policy{RatePerSecond: 0.001, Burst: 1}
	l.Allow("idle", fast)
	l.Allow("refilling", slow)
	clock.Advance(2 * time.Second)
	ticks <- time.Time{}
	ticks <- time.Time{}
	if got := heldKeys(t, l); got != 1 {
		t.Fatalf("keys held after the reap = %d, want 1", got)
	}
	l.Allow("new", fast)
	if got := heldKeys(t, l); got != 2 {
		t.Fatalf("keys held = %d, want 2", got)
	}
	if allowed, _ := l.Allow("refilling", slow); allowed {
		t.Fatal("the new key replaced a held key while a cell was empty")
	}
}

// TestTokenBucketLimiter_BoundHoldsUnderConcurrentKeys: callers that add new
// keys and ask about shared ones at the same time leave no key behind that
// the bound does not count.
func TestTokenBucketLimiter_BoundHoldsUnderConcurrentKeys(t *testing.T) {
	const bound, callers, requests = 4, 16, 2000
	l := NewTokenBucketLimiter(withClock(newFakeClock(time.Now()).Now),
		withSweepTicks(make(chan time.Time)), withMaxKeys(bound))
	t.Cleanup(func() { _ = l.Close() })
	policy := Policy{RatePerSecond: 1, Burst: 2}

	var wg sync.WaitGroup
	for c := range callers {
		wg.Go(func() {
			for i := range requests {
				l.Allow("shared-"+strconv.Itoa(i%bound), policy)
				l.Allow(strconv.Itoa(c)+"-"+strconv.Itoa(i), policy)
			}
		})
	}
	wg.Wait()
	if got := heldKeys(t, l); got > bound {
		t.Fatalf("keys held = %d, want at most %d", got, bound)
	}
}
