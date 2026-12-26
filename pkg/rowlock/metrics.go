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
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/util/metrics"
)

// Request outcomes, the values of the outcome label on
// qrdb_sql_row_lock_requests_total.
const (
	outcomeGranted  = "granted"
	outcomeWaited   = "waited"
	outcomeTimeout  = "timeout"
	outcomeNowait   = "nowait"
	outcomeDeadlock = "deadlock"
	outcomeLost     = "lost"
	outcomeCanceled = "canceled"

	// outcomeUnsearched is a requester made the deadlock victim because the
	// lock table held more than MaxDetectionRecords records, so the
	// wait-for graph was not searched. It is kept apart from deadlock: a
	// rising count means the lock table outgrew the search bound, not that
	// the application deadlocks.
	outcomeUnsearched = "unsearched"
)

// requestsTotal counts lock requests by mode and outcome.
var requestsTotal = sync.OnceValue(func() *metrics.CounterVec {
	return metrics.NewCounterVec(metrics.CounterOpts{
		Namespace: "qrdb",
		Subsystem: "sql",
		Name:      "row_lock_requests_total",
		Help:      "SQL row-lock requests by lock mode and outcome.",
	}, []string{"mode", "outcome"})
})

// waitSecondsHist observes how long requests that waited spent waiting.
var waitSecondsHist = sync.OnceValue(func() *metrics.HistogramVec {
	return metrics.NewHistogramVec(metrics.HistogramOpts{
		Namespace: "qrdb",
		Subsystem: "sql",
		Name:      "row_lock_wait_seconds",
		Help:      "Time SQL row-lock requests that had to wait spent waiting.",
		Buckets:   []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60},
	}, []string{"mode"})
})

// waitersGauge is the number of requests currently waiting on this node.
var waitersGauge = sync.OnceValue(func() *metrics.Gauge {
	return metrics.NewGauge(metrics.GaugeOpts{
		Namespace: "qrdb",
		Subsystem: "sql",
		Name:      "row_lock_waiters",
		Help:      "SQL row-lock requests currently waiting on this node.",
	})
})

// requests returns the counter for mode and outcome.
func requests(mode Mode, outcome string) *metrics.Counter {
	return requestsTotal().With(mode.String(), outcome)
}

// waitSeconds returns the wait histogram for mode.
func waitSeconds(mode Mode) *metrics.Histogram {
	return waitSecondsHist().With(mode.String())
}

// waiters returns the waiting-requests gauge.
func waiters() *metrics.Gauge {
	return waitersGauge()
}
