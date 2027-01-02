//go:build qrdb_sql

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

package provider

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// Planner row-count estimates
//
// go-mysql-server asks a table for its row count several times while it
// plans every statement -- for index costing, for table-scan statistics,
// and once more through DataLength -- and information_schema.tables asks
// again for every table it lists. Counting the table each time made every
// statement, a primary-key point lookup included, cost time proportional to
// the table's size. The planner needs an order of magnitude, not an exact
// figure, so it is served from a cached estimate per table generation,
// counted with a local (stale) read and refreshed in the background once it
// is older than rowEstimateTTL.
//
// A table that fills up within one TTL would be planned as the empty table
// it was counted as, and a join planned for empty tables scans every one of
// them for each row it joins. So a commit adds the rows it inserted, less
// the rows it deleted, to the estimate it finds cached, and once they are
// as many as the table was counted with, the estimate includes them. See
// docs/sql/engineering.md, "Planner statistics".
// ---------------------------------------------------------------------------

const (
	// rowEstimateTTL is how long an estimate is served before the next
	// request for it starts a background recount. The stale value keeps
	// being served while the recount runs, so no statement waits for one.
	rowEstimateTTL = 10 * time.Second

	// rowEstimateRefreshTimeout bounds one background recount.
	rowEstimateRefreshTimeout = 30 * time.Second

	// rowEstimateMaxEntries bounds how many table generations' estimates one
	// provider keeps. A TRUNCATE or DROP issued on another node leaves this
	// node's entry for the old generation behind; the bound, enforced by
	// evicting entries nobody asked for within rowEstimateIdle, is what
	// keeps those from accumulating.
	rowEstimateMaxEntries = 4096

	// rowEstimateIdle is how long an entry may go unrequested before it is
	// eligible for eviction once the cache is over rowEstimateMaxEntries.
	rowEstimateIdle = 6 * rowEstimateTTL
)

// rowEstimateKey names one generation of one relational table in one
// store. The generation is part of the key because a TRUNCATE moves the
// table to an empty keyspace: the new generation's count starts from
// scratch rather than inheriting the old one's.
type rowEstimateKey struct {
	store      storeID
	tableID    uint64
	generation uint64
}

// rowEstimate is one table generation's cached row count. Its entry is in
// the cache from the moment its first count starts, so that the rows
// committed while that count runs have a place to go.
type rowEstimate struct {
	count      atomic.Uint64
	grown      atomic.Int64 // rows this node's commits added since the count
	countedAt  atomic.Int64 // unix nanoseconds of the count being served, 0 before the first
	usedAt     atomic.Int64 // unix nanoseconds of the last request
	refreshing atomic.Bool

	// first lets one of several concurrent first counts settle the estimate.
	first sync.Mutex
}

// settle makes n the estimate's first count, taken when grown rows had been
// committed since the entry was made. Rows committed later stay in grown,
// as they do for a recount (see refresh). An estimate another request has
// settled already keeps its count, and the rows committed since with it.
func (est *rowEstimate) settle(n uint64, grown, now int64) {
	est.first.Lock()
	defer est.first.Unlock()
	if est.countedAt.Load() != 0 {
		return
	}
	est.count.Store(n)
	est.grown.Add(-grown)
	est.countedAt.Store(now)
}

// rows returns the estimate to serve: the counted rows, and with them the
// rows committed since once those have at least doubled the table. Fewer
// leave its order of magnitude, and so the plans made from it, as they were.
func (est *rowEstimate) rows() uint64 {
	n := est.count.Load()
	if grown := est.grown.Load(); grown > 0 && uint64(grown) >= n {
		return n + uint64(grown)
	}
	return n
}

// rowCounter counts a table generation's rows.
type rowCounter func(ctx context.Context) (uint64, error)

// rowEstimates is the planner's row-count estimate cache. Its zero value is
// not usable; see newRowEstimates. It is safe for concurrent use.
type rowEstimates struct {
	ttl time.Duration
	now func() time.Time

	entries sync.Map // rowEstimateKey -> *rowEstimate
	size    atomic.Int64

	// background counts the recounts and evictions in flight; tests wait on
	// it. evicting keeps one eviction running at a time.
	background sync.WaitGroup
	evicting   atomic.Bool
}

// newRowEstimates returns an empty estimate cache.
func newRowEstimates() *rowEstimates {
	return &rowEstimates{ttl: rowEstimateTTL, now: time.Now}
}

// estimate returns key's row-count estimate. The first request counts
// synchronously with count and caches the result; a later request is served
// from the cache, and one arriving after the estimate is older than the TTL
// starts a single background recount while the current value keeps being
// served. Only a failed first count is returned as an error: a failed
// recount leaves the previous estimate in place and is retried a TTL later.
func (e *rowEstimates) estimate(ctx context.Context, key rowEstimateKey, count rowCounter) (uint64, error) {
	now := e.now().UnixNano()
	est := e.entry(key, now)
	if countedAt := est.countedAt.Load(); countedAt != 0 {
		if now-countedAt >= int64(e.ttl) && est.refreshing.CompareAndSwap(false, true) {
			e.refresh(ctx, est, count)
		}
		return est.rows(), nil
	}

	grown := est.grown.Load()
	n, err := count(ctx)
	if err != nil {
		return 0, err
	}
	est.settle(n, grown, e.now().UnixNano())
	return est.rows(), nil
}

// refresh recounts est in the background. The recount is detached from the
// requesting statement's cancellation -- the statement does not wait for
// it -- and bounded by rowEstimateRefreshTimeout instead.
func (e *rowEstimates) refresh(ctx context.Context, est *rowEstimate, count rowCounter) {
	e.background.Add(1)
	go func() {
		defer e.background.Done()
		defer est.refreshing.Store(false)
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rowEstimateRefreshTimeout)
		defer cancel()
		// Rows committed while the recount runs may be in its result or not.
		// They stay in grown: an estimate may count them twice until the
		// next recount, and never misses them.
		grown := est.grown.Load()
		if n, err := count(rctx); err == nil {
			est.count.Store(n)
			est.grown.Add(-grown)
		}
		// A failed recount keeps serving the previous estimate and is not
		// retried before another TTL has passed, so a store that cannot
		// answer is not asked again on every statement.
		est.countedAt.Store(e.now().UnixNano())
	}()
}

// addRows adds the net number of rows a commit inserted to key's estimate.
// An estimate that is not cached needs none: its first count, yet to start,
// counts them.
func (e *rowEstimates) addRows(key rowEstimateKey, n int64) {
	if est, ok := e.load(key); ok {
		est.grown.Add(n)
	}
}

// rowChange is what a write-set does to one table generation's row count.
type rowChange struct {
	estimates *rowEstimates
	rows      int64
}

// notedRows is one call of noteRows, as the undo log keeps it.
type notedRows struct {
	table rowEstimateKey
	n     int64
}

// noteRows records that ws inserts n rows into key's table generation, or
// deletes them when n is negative. The change has its own place in the undo
// log, so undoing the statement or rolling back to a savepoint before it
// takes it back.
func (ws *WriteSet) noteRows(estimates *rowEstimates, key rowEstimateKey, n int64) {
	if ws.rowChanges == nil {
		ws.rowChanges = make(map[rowEstimateKey]rowChange)
	}
	change := ws.rowChanges[key]
	change.estimates = estimates
	change.rows += n
	ws.rowChanges[key] = change
	ws.undoLog = append(ws.undoLog, undoRecord{rows: &notedRows{table: key, n: n}})
}

// unnoteRows takes back one noted row change.
func (ws *WriteSet) unnoteRows(noted *notedRows) {
	if change, ok := ws.rowChanges[noted.table]; ok {
		change.rows -= noted.n
		ws.rowChanges[noted.table] = change
	}
}

// addCommittedRows adds the rows ws committed to the planner's estimates.
func (ws *WriteSet) addCommittedRows() {
	for key, change := range ws.rowChanges {
		change.estimates.addRows(key, change.rows)
	}
	ws.rowChanges = nil
}

// store records n as the number of rows key's table generation started
// with. An estimate that has been counted already stays as it is.
func (e *rowEstimates) store(key rowEstimateKey, n uint64) {
	now := e.now().UnixNano()
	e.entry(key, now).settle(n, 0, now)
}

// entry returns key's estimate, requested at now, and makes one that is yet
// to be counted when there is none.
func (e *rowEstimates) entry(key rowEstimateKey, now int64) *rowEstimate {
	if est, ok := e.load(key); ok {
		est.usedAt.Store(now)
		return est
	}
	est := &rowEstimate{}
	est.usedAt.Store(now)
	if v, loaded := e.entries.LoadOrStore(key, est); loaded {
		if cached, ok := v.(*rowEstimate); ok {
			cached.usedAt.Store(now)
			return cached
		}
	}
	if e.size.Add(1) > rowEstimateMaxEntries {
		e.evictInBackground()
	}
	return est
}

// evictInBackground starts an eviction unless one is already running. A
// statement that grows the cache past its bound is not made to walk it:
// the cache may sit a few entries over the bound until the eviction runs.
func (e *rowEstimates) evictInBackground() {
	if !e.evicting.CompareAndSwap(false, true) {
		return
	}
	e.background.Add(1)
	go func() {
		defer e.background.Done()
		defer e.evicting.Store(false)
		e.evict()
	}()
}

// forget drops key's estimate.
func (e *rowEstimates) forget(key rowEstimateKey) {
	if _, loaded := e.entries.LoadAndDelete(key); loaded {
		e.size.Add(-1)
	}
}

// forgetStore drops every estimate of the (tenant, database) store: the
// database was dropped, and a database later created under the same name
// starts its table IDs over.
func (e *rowEstimates) forgetStore(store storeID) {
	e.each(func(key rowEstimateKey, _ *rowEstimate) bool {
		if key.store == store {
			e.forget(key)
		}
		return true
	})
}

// evict brings the cache back under rowEstimateMaxEntries: entries nobody
// requested within rowEstimateIdle go first, then arbitrary ones. An
// evicted estimate is only a recount away.
func (e *rowEstimates) evict() {
	cutoff := e.now().Add(-rowEstimateIdle).UnixNano()
	e.each(func(key rowEstimateKey, est *rowEstimate) bool {
		if est.usedAt.Load() < cutoff {
			e.forget(key)
		}
		return true
	})
	e.each(func(key rowEstimateKey, _ *rowEstimate) bool {
		if e.size.Load() <= rowEstimateMaxEntries {
			return false
		}
		e.forget(key)
		return true
	})
}

// load returns key's cached estimate.
func (e *rowEstimates) load(key rowEstimateKey) (*rowEstimate, bool) {
	v, ok := e.entries.Load(key)
	if !ok {
		return nil, false
	}
	est, ok := v.(*rowEstimate)
	return est, ok
}

// each calls fn for every cached estimate until fn returns false.
func (e *rowEstimates) each(fn func(rowEstimateKey, *rowEstimate) bool) {
	e.entries.Range(func(k, v any) bool {
		key, kok := k.(rowEstimateKey)
		est, vok := v.(*rowEstimate)
		if !kok || !vok {
			return true
		}
		return fn(key, est)
	})
}
