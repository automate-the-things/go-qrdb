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

package rowlock

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/util/metrics"
)

// requestCount reads qrdb_sql_row_lock_requests_total{mode, outcome} from the
// registry the metric is exported through.
func requestCount(t *testing.T, mode Mode, outcome string) float64 {
	t.Helper()
	families, err := metrics.Registry().Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != "qrdb_sql_row_lock_requests_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["mode"] == mode.String() && labels["outcome"] == outcome {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// waiterCount reads the row_lock_waiters gauge.
func waiterCount(t *testing.T) float64 {
	t.Helper()
	families, err := metrics.Registry().Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() == "qrdb_sql_row_lock_waiters" {
			for _, m := range f.GetMetric() {
				return m.GetGauge().GetValue()
			}
		}
	}
	return 0
}

// waitWaiting blocks until the row_lock_waiters gauge reads n, the signal
// that an owner has passed enqueue's lease check and is in wait. A queued
// record alone does not say so: an owner that holds nothing and finds its
// lease gone at enqueue starts over on a new one rather than losing.
func waitWaiting(t *testing.T, n float64) {
	t.Helper()
	require.Eventuallyf(t, func() bool { return waiterCount(t) == n }, 5*time.Second, time.Millisecond, "row_lock_waiters never reached %v", n)
}

// A victim chosen because the lock table was too large to search is not a
// detected deadlock, and an operator must be able to tell the two apart: the
// first means the table outgrew MaxDetectionRecords.
func TestMetrics_UnsearchedVictimHasItsOwnOutcome(t *testing.T) {
	s := newStack(t)
	tbl := s.table(t)
	bulk, a, b := NewSession().NewOwner(), NewSession().NewOwner(), NewSession().NewOwner()
	t.Cleanup(func() {
		for _, o := range []*Owner{bulk, a, b} {
			_ = o.Release(context.Background())
		}
	})

	keys := make([]string, MaxDetectionRecords)
	for i := range keys {
		keys[i] = "__tbl:shop/9/0/bulk-" + strconv.Itoa(i)
	}
	require.NoError(t, bulk.Acquire(context.Background(), tbl, keys, ModeShared, 0))
	require.NoError(t, a.Acquire(context.Background(), tbl, []string{keyA}, ModeExclusive, 0))

	unsearched := requestCount(t, ModeExclusive, outcomeUnsearched)
	deadlock := requestCount(t, ModeExclusive, outcomeDeadlock)

	var dl *DeadlockError
	require.ErrorAs(t, b.Acquire(context.Background(), tbl, []string{keyA}, ModeExclusive, 5*time.Second), &dl)
	require.True(t, dl.Unsearched)

	assert.Equal(t, unsearched+1, requestCount(t, ModeExclusive, outcomeUnsearched))
	assert.Equal(t, deadlock, requestCount(t, ModeExclusive, outcomeDeadlock))
}

func TestMetrics_DetectedDeadlockCountsAsDeadlock(t *testing.T) {
	s := newStack(t)
	tbl := s.table(t)
	a, b := NewSession().NewOwner(), NewSession().NewOwner()
	t.Cleanup(func() { _ = a.Release(context.Background()); _ = b.Release(context.Background()) })

	require.NoError(t, a.Acquire(context.Background(), tbl, []string{keyA}, ModeExclusive, 0))
	require.NoError(t, b.Acquire(context.Background(), tbl, []string{keyB}, ModeExclusive, 0))
	aDone := acquireAsync(a, tbl, []string{keyB}, ModeExclusive, 5*time.Second)
	waitQueued(t, tbl, keyB, 2)

	unsearched := requestCount(t, ModeExclusive, outcomeUnsearched)
	deadlock := requestCount(t, ModeExclusive, outcomeDeadlock)
	var dl *DeadlockError
	require.ErrorAs(t, b.Acquire(context.Background(), tbl, []string{keyA}, ModeExclusive, 5*time.Second), &dl)
	require.False(t, dl.Unsearched)
	require.NoError(t, mustReturn(t, aDone, "survivor"))

	assert.Equal(t, deadlock+1, requestCount(t, ModeExclusive, outcomeDeadlock))
	assert.Equal(t, unsearched, requestCount(t, ModeExclusive, outcomeUnsearched))
}
