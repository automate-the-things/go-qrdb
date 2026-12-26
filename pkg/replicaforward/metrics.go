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

package replicaforward

import (
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/util/metrics"
)

// Forward outcomes, the outcome label of qrdb_replica_forward_total.
const (
	// outcomeOK: the first target served.
	outcomeOK = "ok"
	// outcomeRetriedOK: a target after the first served.
	outcomeRetriedOK = "retried_ok"
	// outcomeRefused: no target served; the caller got the refusal.
	outcomeRefused = "refused"
	// outcomeError: the forward failed after it may have reached a target,
	// or the member records could not be read.
	outcomeError = "error"
)

// forwardTotal counts forwards by protocol and outcome.
var forwardTotal = sync.OnceValue(func() *metrics.CounterVec {
	return metrics.NewCounterVec(metrics.CounterOpts{
		Namespace: "qrdb",
		Subsystem: "replica_forward",
		Name:      "total",
		Help:      "Requests a node holding no replica forwarded to a replica, by protocol and outcome (ok, retried_ok, refused, error).",
	}, []string{"protocol", "outcome"})
})

// forwardDuration times forwards by protocol, from the first send to the
// answer or the refusal.
var forwardDuration = sync.OnceValue(func() *metrics.HistogramVec {
	return metrics.NewHistogramVec(metrics.HistogramOpts{
		Namespace: "qrdb",
		Subsystem: "replica_forward",
		Name:      "duration_seconds",
		Help:      "Time a forward to a replica took, by protocol.",
		Buckets:   metrics.Buckets.Seconds(),
	}, []string{"protocol"})
})

// observe records one forward's outcome and duration.
func observe(proto cluster.APIProtocol, outcome string, start time.Time) {
	forwardTotal().With(string(proto), outcome).Inc()
	forwardDuration().With(string(proto)).Observe(time.Since(start).Seconds())
}
