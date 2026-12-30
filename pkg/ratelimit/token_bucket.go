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
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
)

// defaultIdleTTL is how long a per-key bucket may sit unused before the
// reaper reclaims it, provided it has also refilled to its burst: the reaper
// never reclaims a bucket before its policy's refill window (Burst /
// RatePerSecond) has passed, because a fresh bucket at full burst would
// then grant its key tokens early. A bucket's memory is therefore held for
// the longer of idleTTL and that window after its last use, plus one sweep
// interval; a caller that stops entirely does not hold memory forever
// unless its policy never refills.
const defaultIdleTTL = 10 * time.Minute

// defaultSweepInterval is how often the reaper scans for idle buckets.
// One tenth of defaultIdleTTL bounds the worst-case memory overrun (an idle
// bucket outlives its TTL by at most one sweep interval) without scanning
// the whole key set often enough to matter next to the request rate a
// production node serves.
const defaultSweepInterval = defaultIdleTTL / 10

// maxKeys is the most keys a limiter holds. The reaper alone bounds memory
// only by how many keys arrive within idleTTL, and a caller that can forge
// its key -- the source address of a UDP packet -- can make that any number.
// At a few hundred bytes a key the bound is in the order of ten megabytes.
const maxKeys = 1 << 16

// evictWindow is how many cells a new key looks at to find an empty one or,
// when none is, the bucket to replace. It bounds the work a new key costs,
// and it is wide enough that one bucket of a flood is nearly always among
// the cells, so the flood replaces its own buckets and not a drained one.
const evictWindow = 32

// bucketState is one caller's token bucket at a point in time. It is
// immutable once constructed: TokenBucketLimiter.Allow replaces it wholesale
// via atomic.Pointer.CompareAndSwap rather than mutating fields in place, so
// concurrent callers racing on the same key never observe a torn read
// between tokens and lastRefill.
type bucketState struct {
	tokens     float64
	lastRefill int64 // UnixNano
	lastAccess int64 // UnixNano; read only by the reaper
	// fullAt is when the bucket will have refilled to its burst (UnixNano,
	// math.MaxInt64 when that lies beyond int64), read by the reaper and by
	// claim: reclaiming a bucket before then hands its key a fresh full
	// bucket early, so the reaper keeps it until then however long idleTTL
	// is, and claim replaces the bucket that is nearest to it.
	fullAt int64
}

// bucket is one key's entry: its current state and the cell that holds it.
// key and cell do not change once the bucket is in a cell.
type bucket struct {
	key   string
	cell  uint64
	state atomic.Pointer[bucketState]
}

// TokenBucketLimiter is a lock-free, per-key token-bucket Limiter. Allow
// finds a key's bucket in a sync.Map and refills and consumes it through a
// compare-and-swap retry loop, never a mutex -- the same "atomic over unsafe
// pointers, lock-free preferred" posture the rest of go-qrdb's hot paths
// take.
//
// It holds at most 65536 keys. At the bound a new key replaces a bucket that
// is close to full again, so the key that loses its bucket gains the fewest
// tokens by starting over at a full burst.
//
// The zero value is not usable; construct with NewTokenBucketLimiter.
type TokenBucketLimiter struct {
	buckets sync.Map // string -> *bucket

	// cells is what bounds the number of keys: a bucket is in buckets only
	// while it holds a cell. cursor moves the window claim looks at by one
	// window per claim, so every cell gets its turn.
	cells  []atomic.Pointer[bucket]
	cursor atomic.Uint64

	idleTTL       time.Duration
	sweepInterval time.Duration
	clock         func() time.Time
	// ticks, when non-nil, drives the reaper instead of a wall-clock ticker
	// on sweepInterval. Only this package's tests set it (withSweepTicks), so
	// a test decides exactly when a sweep happens instead of waiting for one.
	ticks <-chan time.Time

	// reapOnce starts the reaper at the first Allow (startReaper); Close
	// spends it too, so a limiter closed before it charged anything never
	// starts one. reaping records that it did, for Close to wait on done.
	reapOnce  sync.Once
	reaping   bool
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

// TokenBucketOption configures a TokenBucketLimiter constructed by
// NewTokenBucketLimiter.
type TokenBucketOption func(*TokenBucketLimiter)

// WithIdleTTL overrides how long an unused bucket is kept before the
// background reaper reclaims it; a bucket still refilling is kept past it
// until it is full (see defaultIdleTTL). Non-positive values are ignored (the
// default applies) rather than disabling the reaper -- a Limiter that never
// reclaims memory is not a configuration this package offers, because every
// production embedder of it serves long-lived, ever-growing caller sets.
func WithIdleTTL(ttl time.Duration) TokenBucketOption {
	return func(l *TokenBucketLimiter) {
		if ttl > 0 {
			l.idleTTL = ttl
		}
	}
}

// WithSweepInterval overrides how often the reaper scans for idle buckets.
// Non-positive values are ignored.
func WithSweepInterval(interval time.Duration) TokenBucketOption {
	return func(l *TokenBucketLimiter) {
		if interval > 0 {
			l.sweepInterval = interval
		}
	}
}

// WithClock sets the time source the buckets refill against, so a composer
// that supplies the node's clock seam (node.WithClock) throttles on the same
// time as the lessor and the key-delivery freshness checks. A nil clock is
// ignored and the limiter keeps the wall clock. The background reaper still
// runs on a wall-clock ticker: reclaiming idle memory is not a security gate.
func WithClock(c clock.Clock) TokenBucketOption {
	if c == nil {
		return func(*TokenBucketLimiter) {}
	}
	return withClock(c.Now)
}

// withClock overrides the limiter's notion of "now" with a bare function. It
// exists for this package's own deterministic tests; production callers go
// through WithClock.
func withClock(now func() time.Time) TokenBucketOption {
	return func(l *TokenBucketLimiter) {
		l.clock = now
	}
}

// NewTokenBucketLimiter constructs a TokenBucketLimiter. Its background
// idle-bucket reaper starts at the first Allow, so a limiter that never
// charges a request -- one built into a middleware whose server refused to
// start, say -- runs no goroutine. Callers must call Close when the limiter
// is no longer needed to stop the reaper goroutine (#2632).
func NewTokenBucketLimiter(opts ...TokenBucketOption) *TokenBucketLimiter {
	l := &TokenBucketLimiter{
		cells:         make([]atomic.Pointer[bucket], maxKeys),
		idleTTL:       defaultIdleTTL,
		sweepInterval: defaultSweepInterval,
		clock:         time.Now,
		stop:          make(chan struct{}),
		done:          make(chan struct{}),
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

// startReaper starts the reaper goroutine. It runs once (reapOnce), at the
// first Allow, unless Close ran first.
func (l *TokenBucketLimiter) startReaper() {
	l.reaping = true
	go l.reap()
}

// Allow implements Limiter. It is lock-free: concurrent callers for
// different keys never contend, and concurrent callers for the SAME key
// retry their own compare-and-swap rather than blocking on one another.
func (l *TokenBucketLimiter) Allow(key string, policy Policy) (allowed bool, retryAfter time.Duration) {
	if !policy.valid() {
		return false, 0
	}
	l.reapOnce.Do(l.startReaper)

	nowNano := l.clock().UnixNano()
	var b *bucket
	if held, ok := l.buckets.Load(key); ok {
		b = asBucket(held)
	} else {
		next, allowed, retryAfter := take(nil, nowNano, policy)
		if b = l.insert(key, next); b == nil {
			return allowed, retryAfter
		}
	}
	for {
		cur := b.state.Load()
		next, allowed, retryAfter := take(cur, nowNano, policy)
		// A lost race means another caller committed a newer state first;
		// the loop recomputes from that state. The decision itself is take's,
		// so every branch of it is reachable from a single-threaded test.
		if b.state.CompareAndSwap(cur, next) {
			return allowed, retryAfter
		}
	}
}

// asBucket returns a value of l.buckets as the *bucket it is. This package is
// the map's only writer, so another type is a bug here, not a condition a
// caller can reach.
func asBucket(v any) *bucket {
	b, ok := v.(*bucket)
	if !ok {
		panic("ratelimit: bucket entry has unexpected type")
	}
	return b
}

// insert adds a bucket in the given state for key and returns nil, or
// returns the bucket a concurrent caller added for the same key first.
func (l *TokenBucketLimiter) insert(key string, state *bucketState) *bucket {
	b := &bucket{key: key}
	b.state.Store(state)
	l.claim(b)
	if held, loaded := l.buckets.LoadOrStore(key, b); loaded {
		l.cells[b.cell].CompareAndSwap(b, nil)
		return asBucket(held)
	}
	// Another new key can take b's cell before b is in the map, and its
	// delete then finds nothing to remove. It takes the cell before it
	// deletes, so either that delete or this one removes b.
	if l.cells[b.cell].Load() != b {
		l.buckets.CompareAndDelete(key, b)
	}
	return nil
}

// claim puts b in a cell: an empty one of the window it looks at or, when
// none is empty, the cell of the bucket there that refills to its burst
// first, which leaves the map. Allow calls still in flight on a replaced
// bucket finish on it and are forgotten with it.
func (l *TokenBucketLimiter) claim(b *bucket) {
	size := uint64(len(l.cells))
	window := min(size, evictWindow)
	for {
		start := (l.cursor.Add(1) - 1) * window
		var victim *bucket
		var victimFullAt int64
		for i := range window {
			b.cell = (start + i) % size
			held := l.cells[b.cell].Load()
			if held == nil {
				if l.cells[b.cell].CompareAndSwap(nil, b) {
					return
				}
				continue
			}
			if at := held.state.Load().fullAt; victim == nil || at < victimFullAt {
				victim, victimFullAt = held, at
			}
		}
		if victim == nil {
			continue
		}
		b.cell = victim.cell
		if l.cells[b.cell].CompareAndSwap(victim, b) {
			l.buckets.CompareAndDelete(victim.key, victim)
			return
		}
	}
}

// take is one token-bucket decision, as a pure function: given the bucket's
// current state (nil for a key never seen) at time nowNano, it returns the
// state to commit, whether the request is allowed, and when a denied request
// may retry. Refill is capped at the policy's burst.
func take(cur *bucketState, nowNano int64, policy Policy) (next *bucketState, allowed bool, retryAfter time.Duration) {
	burst := float64(policy.Burst)
	tokens := burst
	if cur != nil {
		elapsed := time.Duration(nowNano - cur.lastRefill)
		tokens = min(cur.tokens+elapsed.Seconds()*policy.RatePerSecond, burst)
	}
	if tokens < 1 {
		deficit := 1 - tokens
		wait := time.Duration(deficit / policy.RatePerSecond * float64(time.Second))
		return &bucketState{tokens: tokens, lastRefill: nowNano, lastAccess: nowNano, fullAt: fullAt(tokens, nowNano, policy)}, false, wait
	}
	tokens--
	return &bucketState{tokens: tokens, lastRefill: nowNano, lastAccess: nowNano, fullAt: fullAt(tokens, nowNano, policy)}, true, 0
}

// fullAt returns when a bucket holding tokens at nowNano will have refilled
// to policy's burst, saturating at math.MaxInt64 for a refill too slow for
// int64 nanoseconds to express (a rate as low as validation admits).
func fullAt(tokens float64, nowNano int64, policy Policy) int64 {
	refill := (float64(policy.Burst) - tokens) / policy.RatePerSecond * float64(time.Second)
	// Below 2^62 the conversion is exact enough to compare in integers,
	// where the bound is exact.
	if refill >= 1<<62 || int64(refill) > math.MaxInt64-nowNano {
		return math.MaxInt64
	}
	return nowNano + int64(refill)
}

// Close stops the background reaper, or keeps one from starting when no
// Allow has run yet. Safe to call more than once; only the first call has
// effect.
func (l *TokenBucketLimiter) Close() error {
	l.closeOnce.Do(func() {
		// Spending reapOnce here means an Allow after Close starts no reaper;
		// reaping is read after it, so it is the reaper's final state.
		l.reapOnce.Do(func() {})
		close(l.stop)
		if l.reaping {
			<-l.done
		}
	})
	return nil
}

// reap periodically evicts buckets that have not been touched within
// idleTTL, so a caller set that comes and goes gives its memory back instead
// of holding it up to maxKeys. It runs until Close closes l.stop.
func (l *TokenBucketLimiter) reap() {
	defer close(l.done)
	ticks := l.ticks
	if ticks == nil {
		ticker := time.NewTicker(l.sweepInterval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	for {
		select {
		case <-l.stop:
			return
		case <-ticks:
			l.sweep()
		}
	}
}

// sweep performs one reaper pass. It reclaims a bucket untouched for
// idleTTL that has also refilled to its burst, so reclaiming it is
// indistinguishable from keeping it.
//
// A bucket concurrently touched by Allow at the exact instant sweep reads it
// stale can be deleted just after that Allow call committed its own state --
// the next Allow for the same key then finds no entry and starts a fresh
// bucket at full burst instead of the one the racing call just consumed
// from. That only ever makes the NEXT request more permissive, never less:
// rate limiting is a capacity control here, not a security boundary (see
// package doc), so trading a vanishingly rare extra token for a sweep with
// no locking against Allow is the right side of that trade to fail open on.
func (l *TokenBucketLimiter) sweep() {
	now := l.clock()
	nowNano, deadline := now.UnixNano(), now.Add(-l.idleTTL).UnixNano()
	l.buckets.Range(func(key, value any) bool {
		b := asBucket(value)
		cur := b.state.Load()
		if cur.lastAccess < deadline && cur.fullAt <= nowNano && l.buckets.CompareAndDelete(key, b) {
			l.cells[b.cell].CompareAndSwap(b, nil)
		}
		return true
	})
}
