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
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeClock is a settable clock for the estimate cache's TTL.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// newTestEstimates returns an estimate cache driven by clock.
func newTestEstimates(clock *fakeClock) *rowEstimates {
	e := newRowEstimates()
	e.now = clock.Now
	return e
}

// constCounter counts n every time and records how often it was asked.
func constCounter(n uint64, calls *atomic.Int32) rowCounter {
	return func(context.Context) (uint64, error) {
		calls.Add(1)
		return n, nil
	}
}

var testEstimateKey = rowEstimateKey{store: storeID{tenant: "acme", db: "shop"}, tableID: 7, generation: 0}

func TestRowEstimates_FirstRequestCountsThenServesFromCache(t *testing.T) {
	clock := newFakeClock()
	e := newTestEstimates(clock)
	var calls atomic.Int32

	for range 3 {
		n, err := e.estimate(context.Background(), testEstimateKey, constCounter(12, &calls))
		require.NoError(t, err)
		assert.Equal(t, uint64(12), n)
	}
	clock.Advance(rowEstimateTTL - time.Nanosecond)
	_, err := e.estimate(context.Background(), testEstimateKey, constCounter(99, &calls))
	require.NoError(t, err)
	e.background.Wait()
	assert.Equal(t, int32(1), calls.Load(), "within the TTL the table is never counted again")
}

func TestRowEstimates_StaleEstimateIsServedWhileOneRecountRuns(t *testing.T) {
	clock := newFakeClock()
	e := newTestEstimates(clock)
	var calls atomic.Int32
	_, err := e.estimate(context.Background(), testEstimateKey, constCounter(3, &calls))
	require.NoError(t, err)

	clock.Advance(rowEstimateTTL)
	release := make(chan struct{})
	var recounts atomic.Int32
	slow := func(context.Context) (uint64, error) {
		recounts.Add(1)
		<-release
		return 8, nil
	}
	for range 5 {
		n, err := e.estimate(context.Background(), testEstimateKey, slow)
		require.NoError(t, err)
		assert.Equal(t, uint64(3), n, "the statement is served the previous estimate, not made to wait")
	}
	close(release)
	e.background.Wait()

	assert.Equal(t, int32(1), recounts.Load(), "concurrent requests share one background recount")
	n, err := e.estimate(context.Background(), testEstimateKey, slow)
	require.NoError(t, err)
	assert.Equal(t, uint64(8), n)
}

func TestRowEstimates_RecountIsDetachedFromTheStatement(t *testing.T) {
	clock := newFakeClock()
	e := newTestEstimates(clock)
	var calls atomic.Int32
	_, err := e.estimate(context.Background(), testEstimateKey, constCounter(1, &calls))
	require.NoError(t, err)

	clock.Advance(rowEstimateTTL)
	stmt, cancel := context.WithCancel(context.Background())
	var recountErr error
	_, err = e.estimate(stmt, testEstimateKey, func(rctx context.Context) (uint64, error) {
		cancel() // the statement ends while its recount is still running
		recountErr = rctx.Err()
		return 2, nil
	})
	require.NoError(t, err)
	e.background.Wait()
	assert.NoError(t, recountErr, "a statement ending must not cancel the recount it started")
}

func TestRowEstimates_FailedFirstCountIsReturnedAndNotCached(t *testing.T) {
	e := newTestEstimates(newFakeClock())
	boom := errors.New("store unavailable")

	_, err := e.estimate(context.Background(), testEstimateKey, func(context.Context) (uint64, error) { return 0, boom })
	require.ErrorIs(t, err, boom)

	var calls atomic.Int32
	n, err := e.estimate(context.Background(), testEstimateKey, constCounter(4, &calls))
	require.NoError(t, err)
	assert.Equal(t, uint64(4), n)
	assert.Equal(t, int32(1), calls.Load(), "a failed count leaves nothing cached")
}

func TestRowEstimates_FailedRecountKeepsEstimateAndBacksOff(t *testing.T) {
	clock := newFakeClock()
	e := newTestEstimates(clock)
	var calls atomic.Int32
	_, err := e.estimate(context.Background(), testEstimateKey, constCounter(6, &calls))
	require.NoError(t, err)

	clock.Advance(rowEstimateTTL)
	var failures atomic.Int32
	failing := func(context.Context) (uint64, error) {
		failures.Add(1)
		return 0, errors.New("leader lost")
	}
	n, err := e.estimate(context.Background(), testEstimateKey, failing)
	require.NoError(t, err)
	assert.Equal(t, uint64(6), n)
	e.background.Wait()

	n, err = e.estimate(context.Background(), testEstimateKey, failing)
	require.NoError(t, err)
	e.background.Wait()
	assert.Equal(t, uint64(6), n, "a failed recount keeps serving the previous estimate")
	assert.Equal(t, int32(1), failures.Load(), "a failed recount is not retried before another TTL")
}

func TestRowEstimates_GenerationsAreIndependent(t *testing.T) {
	e := newTestEstimates(newFakeClock())
	var calls atomic.Int32
	_, err := e.estimate(context.Background(), testEstimateKey, constCounter(50, &calls))
	require.NoError(t, err)

	next := testEstimateKey
	next.generation++
	n, err := e.estimate(context.Background(), next, constCounter(0, &calls))
	require.NoError(t, err)
	assert.Zero(t, n, "a TRUNCATE's new generation does not inherit the old count")
	assert.Equal(t, int32(2), calls.Load())
}

func TestRowEstimates_ForgetAndForgetStore(t *testing.T) {
	e := newTestEstimates(newFakeClock())
	other := rowEstimateKey{store: storeID{tenant: "acme", db: "billing"}, tableID: 7}
	e.store(testEstimateKey, 1)
	e.store(rowEstimateKey{store: testEstimateKey.store, tableID: 8}, 2)
	e.store(other, 3)
	require.Equal(t, int64(3), e.size.Load())

	e.forget(testEstimateKey)
	e.forget(testEstimateKey) // idempotent
	assert.Equal(t, int64(2), e.size.Load())

	e.forgetStore(storeID{tenant: "acme", db: "shop"})
	assert.Equal(t, int64(1), e.size.Load())
	_, ok := e.entries.Load(other)
	assert.True(t, ok, "another database's estimates survive")
}

func TestRowEstimates_StoreKeepsACountedEstimate(t *testing.T) {
	e := newTestEstimates(newFakeClock())
	e.store(testEstimateKey, 1)
	e.addRows(testEstimateKey, 5)
	e.store(testEstimateKey, 0)
	assert.Equal(t, int64(1), e.size.Load())
	est, ok := e.load(testEstimateKey)
	require.True(t, ok)
	assert.Equal(t, uint64(6), est.rows())
}

// TestRowEstimates_AFirstCountKeepsTheRowsCommittedDuringIt runs a commit
// while a table is counted for the first time, with and without a second
// request that counts and settles the estimate in the meantime.
func TestRowEstimates_AFirstCountKeepsTheRowsCommittedDuringIt(t *testing.T) {
	var calls atomic.Int32
	cases := map[string]func(t *testing.T, e *rowEstimates){
		"one request": func(*testing.T, *rowEstimates) {},
		"a later request finishes first": func(t *testing.T, e *rowEstimates) {
			n, err := e.estimate(context.Background(), testEstimateKey, constCounter(0, &calls))
			require.NoError(t, err)
			require.Zero(t, n)
		},
	}
	for name, meanwhile := range cases {
		t.Run(name, func(t *testing.T) {
			e := newTestEstimates(newFakeClock())
			n, err := e.estimate(context.Background(), testEstimateKey, func(context.Context) (uint64, error) {
				meanwhile(t, e)
				e.addRows(testEstimateKey, 100)
				return 0, nil // counted before the commit
			})
			require.NoError(t, err)
			assert.Equal(t, uint64(100), n)

			n, err = e.estimate(context.Background(), testEstimateKey, constCounter(0, &calls))
			require.NoError(t, err)
			assert.Equal(t, uint64(100), n, "the committed rows are in the estimate served next")
			assert.Equal(t, int64(1), e.size.Load())
		})
	}
}

// TestRowEstimates_ARetriedFirstCountTakesOverTheCommittedRows holds that
// rows committed between a failed first count and the next are not counted
// twice.
func TestRowEstimates_ARetriedFirstCountTakesOverTheCommittedRows(t *testing.T) {
	e := newTestEstimates(newFakeClock())
	_, err := e.estimate(context.Background(), testEstimateKey, func(context.Context) (uint64, error) {
		return 0, errors.New("leader lost")
	})
	require.Error(t, err)
	e.addRows(testEstimateKey, 6)

	var calls atomic.Int32
	n, err := e.estimate(context.Background(), testEstimateKey, constCounter(6, &calls))
	require.NoError(t, err)
	assert.Equal(t, uint64(6), n)
}

func TestRowEstimates_BoundEvictsIdleEntriesFirst(t *testing.T) {
	clock := newFakeClock()
	e := newTestEstimates(clock)
	for i := range rowEstimateMaxEntries {
		e.store(rowEstimateKey{store: storeID{tenant: "idle"}, tableID: uint64(i)}, 1)
	}
	clock.Advance(rowEstimateIdle + time.Second)
	hot := rowEstimateKey{store: storeID{tenant: "hot"}, tableID: 1}
	e.store(hot, 5)
	e.background.Wait()

	assert.LessOrEqual(t, e.size.Load(), int64(rowEstimateMaxEntries))
	_, ok := e.entries.Load(hot)
	assert.True(t, ok, "the entry just stored is not the one evicted")
}

func TestRowEstimates_EvictionRunsOffTheCallersPath(t *testing.T) {
	e := newTestEstimates(newFakeClock())
	for i := range rowEstimateMaxEntries {
		e.store(rowEstimateKey{store: storeID{tenant: "busy"}, tableID: uint64(i)}, 1)
	}
	// An eviction already in flight: the next store past the bound must not
	// walk the cache itself, nor start a second walk.
	e.evicting.Store(true)
	e.store(rowEstimateKey{store: storeID{tenant: "busy"}, tableID: 1 << 40}, 1)
	assert.Equal(t, int64(rowEstimateMaxEntries+1), e.size.Load(), "the statement that grew the cache did not evict on its own path")

	e.evicting.Store(false)
	e.store(rowEstimateKey{store: storeID{tenant: "busy"}, tableID: 1 << 41}, 1)
	e.background.Wait()
	assert.LessOrEqual(t, e.size.Load(), int64(rowEstimateMaxEntries))
}

func TestRowEstimates_BoundHoldsWhenNothingIsIdle(t *testing.T) {
	e := newTestEstimates(newFakeClock())
	for i := range rowEstimateMaxEntries + 10 {
		e.store(rowEstimateKey{store: storeID{tenant: "busy"}, tableID: uint64(i)}, 1)
	}
	e.background.Wait()
	assert.LessOrEqual(t, e.size.Load(), int64(rowEstimateMaxEntries))
}

// ---------------------------------------------------------------------------
// Through the engine
// ---------------------------------------------------------------------------

// estimateConn is a connection over a provider whose estimate cache runs on
// clock.
func estimateConn(t *testing.T) (*txConn, *Provider, *fakeClock) {
	t.Helper()
	h := newDDLHarness()
	prov := h.newDDLProvider("shop")
	clock := newFakeClock()
	prov.estimates.now = clock.Now
	return newTxConn(t, prov, "shop"), prov, clock
}

// tableRows reads information_schema.tables' TABLE_ROWS and DATA_LENGTH for
// shop.name.
func tableRows(t *testing.T, c *txConn, name string) (rows, dataLength uint64) {
	t.Helper()
	_, got := c.mustExec(t, "SELECT TABLE_ROWS, DATA_LENGTH FROM information_schema.tables WHERE TABLE_SCHEMA = 'shop' AND TABLE_NAME = '"+name+"'")
	require.Len(t, got, 1)
	return toUint64(t, got[0][0]), toUint64(t, got[0][1])
}

func toUint64(t *testing.T, v any) uint64 {
	t.Helper()
	switch n := v.(type) {
	case uint64:
		return n
	case int64:
		return uint64(n)
	case int32:
		return uint64(n)
	}
	t.Fatalf("unexpected %T %v", v, v)
	return 0
}

// insertRows inserts ids [from, to) into shop.t.
func insertRows(t *testing.T, c *txConn, from, to int) {
	t.Helper()
	for id := from; id < to; id++ {
		c.mustExec(t, "INSERT INTO t (id, v) VALUES ("+strconv.Itoa(id)+", 'x')")
	}
}

func TestRowEstimate_FollowsInsertsAndDeletesAtTheTTL(t *testing.T) {
	c, prov, clock := estimateConn(t)
	c.mustExec(t, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(16))")
	insertRows(t, c, 1, 4)

	rows, length := tableRows(t, c, "t")
	assert.Equal(t, uint64(3), rows)
	assert.NotZero(t, length, "DATA_LENGTH is derived from the same estimate")

	insertRows(t, c, 4, 6)
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(3), rows, "within the TTL the estimate is not recounted")

	clock.Advance(rowEstimateTTL)
	tableRows(t, c, "t") // starts the recount
	prov.estimates.background.Wait()
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(5), rows)

	c.mustExec(t, "DELETE FROM t WHERE id < 5")
	clock.Advance(rowEstimateTTL)
	tableRows(t, c, "t")
	prov.estimates.background.Wait()
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(1), rows)
}

func TestRowEstimates_CommittedRowsCountOnceTheyDoubleTheTable(t *testing.T) {
	clock := newFakeClock()
	e := newTestEstimates(clock)
	var calls atomic.Int32
	estimate := func() uint64 {
		n, err := e.estimate(context.Background(), testEstimateKey, constCounter(4, &calls))
		require.NoError(t, err)
		return n
	}
	e.addRows(testEstimateKey, 9)
	require.Equal(t, uint64(4), estimate(), "rows committed before the first count are in it")

	e.addRows(testEstimateKey, 3)
	assert.Equal(t, uint64(4), estimate())
	e.addRows(testEstimateKey, 1)
	assert.Equal(t, uint64(8), estimate())
	e.addRows(testEstimateKey, -1)
	assert.Equal(t, uint64(4), estimate(), "deleted rows are taken off again")
	e.addRows(testEstimateKey, -9)
	assert.Equal(t, uint64(4), estimate(), "an estimate never falls below what was counted")
	assert.Equal(t, int32(1), calls.Load(), "no statement counts the table for it")
}

func TestRowEstimates_RecountTakesOverTheCommittedRows(t *testing.T) {
	clock := newFakeClock()
	e := newTestEstimates(clock)
	e.store(testEstimateKey, 0)
	e.addRows(testEstimateKey, 6)

	clock.Advance(rowEstimateTTL)
	_, err := e.estimate(context.Background(), testEstimateKey, func(context.Context) (uint64, error) {
		return 0, errors.New("leader lost")
	})
	require.NoError(t, err)
	e.background.Wait()
	var calls atomic.Int32
	n, err := e.estimate(context.Background(), testEstimateKey, constCounter(6, &calls))
	require.NoError(t, err)
	assert.Equal(t, uint64(6), n, "a failed recount keeps the committed rows")

	clock.Advance(rowEstimateTTL)
	_, err = e.estimate(context.Background(), testEstimateKey, func(context.Context) (uint64, error) {
		e.addRows(testEstimateKey, 7) // commits while the recount runs
		return 6, nil
	})
	require.NoError(t, err)
	e.background.Wait()
	n, err = e.estimate(context.Background(), testEstimateKey, constCounter(0, &calls))
	require.NoError(t, err)
	assert.Equal(t, uint64(13), n, "the recount replaces the rows committed before it and keeps the later ones")
	assert.Zero(t, calls.Load())
}

// TestRowEstimate_AFilledTableIsNotPlannedAsEmpty holds the estimate of a
// table that was counted while it was empty. Served until the TTL, a zero
// makes go-mysql-server plan joins as if scanning the table were free.
func TestRowEstimate_AFilledTableIsNotPlannedAsEmpty(t *testing.T) {
	c, prov, _ := estimateConn(t)
	c.mustExec(t, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(16))")
	rows, _ := tableRows(t, c, "t")
	require.Zero(t, rows)

	insertRows(t, c, 1, 4)
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(3), rows, "autocommit inserts reach the estimate")

	c.mustExec(t, "START TRANSACTION")
	insertRows(t, c, 4, 9)
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(3), rows, "uncommitted rows do not")
	c.mustExec(t, "ROLLBACK")
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(3), rows, "nor do rows rolled back")

	c.mustExec(t, "START TRANSACTION")
	insertRows(t, c, 4, 9)
	c.mustExec(t, "COMMIT")
	c.mustExec(t, "DELETE FROM t WHERE id = 1")
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(7), rows)
	prov.estimates.background.Wait()
}

// TestRowEstimate_UndoneRowsAreNotCounted commits a transaction part of
// which was undone: the estimate takes the rows that stayed, and only them.
func TestRowEstimate_UndoneRowsAreNotCounted(t *testing.T) {
	c, prov, _ := estimateConn(t)
	c.mustExec(t, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(16))")
	rows, _ := tableRows(t, c, "t")
	require.Zero(t, rows)

	c.mustExec(t, "START TRANSACTION")
	insertRows(t, c, 1, 4)
	c.mustExec(t, "SAVEPOINT sp")
	insertRows(t, c, 10, 30)
	c.mustExec(t, "ROLLBACK TO SAVEPOINT sp")
	c.mustExec(t, "COMMIT")
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(3), rows, "rows inserted after the savepoint are gone")

	c.mustExec(t, "START TRANSACTION")
	c.mustExec(t, "SAVEPOINT sp")
	c.mustExec(t, "DELETE FROM t WHERE id > 0")
	c.mustExec(t, "ROLLBACK TO SAVEPOINT sp")
	c.mustExec(t, "COMMIT")
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(3), rows, "rows whose deletion was undone are still there")

	_, _, err := c.exec("INSERT INTO t (id, v) VALUES (40, 'x'), (41, 'x'), (1, 'x')")
	require.Error(t, err)
	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(3), rows, "a statement that failed leaves no rows")
	prov.estimates.background.Wait()
}

func TestRowEstimate_TruncateStartsTheNewGenerationAtZero(t *testing.T) {
	c, prov, _ := estimateConn(t)
	c.mustExec(t, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(16))")
	insertRows(t, c, 1, 4)
	rows, _ := tableRows(t, c, "t")
	require.Equal(t, uint64(3), rows)
	require.Equal(t, int64(1), prov.estimates.size.Load())

	c.mustExec(t, "TRUNCATE TABLE t")

	rows, _ = tableRows(t, c, "t")
	assert.Zero(t, rows, "no TTL wait: the truncated table is known to be empty")
	assert.Equal(t, int64(1), prov.estimates.size.Load(), "the old generation's estimate is dropped, not kept beside the new one")
	insertRows(t, c, 10, 12)
	_, got := c.mustExec(t, "SELECT COUNT(*) FROM t")
	assert.Equal(t, int64(2), got[0][0])
}

func TestRowEstimate_DropForgetsTheTable(t *testing.T) {
	c, prov, _ := estimateConn(t)
	c.mustExec(t, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(16))")
	insertRows(t, c, 1, 3)
	tableRows(t, c, "t")
	require.Equal(t, int64(1), prov.estimates.size.Load())

	c.mustExec(t, "DROP TABLE t")
	assert.Zero(t, prov.estimates.size.Load())

	c.mustExec(t, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(16))")
	rows, _ := tableRows(t, c, "t")
	assert.Zero(t, rows, "a table re-created under the same name starts from its own count")
}

// TestCountStar_StaysExactWhileTheEstimateIsStale is the guard on the
// estimate being reported inexact: if go-mysql-server were told it was
// exact, it would answer COUNT(*) with it, and every count below would read
// the 7 the estimate still holds.
func TestCountStar_StaysExactWhileTheEstimateIsStale(t *testing.T) {
	c, _, _ := estimateConn(t)
	c.mustExec(t, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(16))")
	insertRows(t, c, 1, 8)
	rows, _ := tableRows(t, c, "t")
	require.Equal(t, uint64(7), rows)

	count := func() int64 {
		_, got := c.mustExec(t, "SELECT COUNT(*) FROM t")
		require.Len(t, got, 1)
		return got[0][0].(int64)
	}
	assert.Equal(t, int64(7), count())
	insertRows(t, c, 8, 13)
	assert.Equal(t, int64(12), count())
	c.mustExec(t, "DELETE FROM t WHERE id > 10")
	assert.Equal(t, int64(10), count())

	c.mustExec(t, "START TRANSACTION")
	c.mustExec(t, "INSERT INTO t (id, v) VALUES (100, 'tx')")
	c.mustExec(t, "DELETE FROM t WHERE id = 1")
	c.mustExec(t, "DELETE FROM t WHERE id = 2")
	assert.Equal(t, int64(9), count(), "the transaction counts its own uncommitted rows")
	c.mustExec(t, "ROLLBACK")
	assert.Equal(t, int64(10), count())

	rows, _ = tableRows(t, c, "t")
	assert.Equal(t, uint64(7), rows, "the estimate itself was never recounted")
}

func TestRowCount_PlanningAPointLookupDoesNotCountTheTable(t *testing.T) {
	h := newDDLHarness()
	prov := h.newDDLProvider("shop")
	c := newTxConn(t, prov, "shop")
	c.mustExec(t, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(16))")
	insertRows(t, c, 1, 6)

	var counts atomic.Int32
	h.store.onCountOnly = func() { counts.Add(1) }
	for i := 1; i < 6; i++ {
		_, got := c.mustExec(t, "SELECT v FROM t WHERE id = "+strconv.Itoa(i))
		require.Len(t, got, 1)
		c.mustExec(t, "UPDATE t SET v = 'y' WHERE id = "+strconv.Itoa(i))
	}
	c.mustExec(t, "DELETE FROM t WHERE id = 1")
	assert.Equal(t, int32(1), counts.Load(), "the table is counted once, not on every statement")
}

func TestLookupFailure_KeepsTheClientClassification(t *testing.T) {
	stale := sqle.ErrLockDeadlock.New("t")
	assert.Same(t, stale, lookupFailure("e", stale), "a retryable serialization failure is not hidden")

	wire := mysql.NewSQLError(1205, "HY000", "%s", "Lock wait timeout exceeded")
	assert.Same(t, wire, lookupFailure("e", wire), "a lock-wait timeout keeps its MySQL number")

	nowait := mysql.NewSQLError(3572, "HY000", "%s", "NOWAIT is set")
	assert.Same(t, nowait, lookupFailure("e", nowait), "a NOWAIT refusal keeps its MySQL number")

	plain := errors.New("disk")
	got := lookupFailure("e", plain)
	var lookupErr *IndexLookupError
	require.ErrorAs(t, got, &lookupErr)
	assert.Equal(t, "e", lookupErr.IndexName)
	assert.ErrorIs(t, got, plain)

	// A classified error buried under an unclassified one is classified by
	// nobody: the client tests the outermost error only, so it is wrapped
	// like any other.
	buried := &wrappedError{err: sqle.ErrLockDeadlock.New("t")}
	require.ErrorAs(t, lookupFailure("e", buried), &lookupErr)
}

// wrappedError is an unclassified error wrapping another.
type wrappedError struct{ err error }

func (e *wrappedError) Error() string { return "wrapped: " + e.err.Error() }
func (e *wrappedError) Unwrap() error { return e.err }
