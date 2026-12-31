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

package engine

import (
	"errors"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// MetricLimitResult reports whether err is a time-series write refused by
// the shard's metric cap (timeseries.AdmitMetrics) and, if it is, the
// application result that carries the refusal back to the proposer. The
// refusal is a deterministic consequence of committed state, so it is an
// application result rather than an error that would stall consensus.
func MetricLimitResult(err error) (sm.Result, bool) {
	var limit *timeseries.MetricLimitError
	if !errors.As(err, &limit) {
		return sm.Result{}, false
	}
	return sm.Result{Data: protocol.EncodeLimitRefusal(protocol.LimitMetrics, limit.Max)}, true
}

// tsRefusal reports whether err is a time-series command refused on its own
// merits, by the metric cap or as invalid input (a reversed range, no metric,
// a point key that is too long), and the application result that carries the
// refusal. Each is decided from the command and committed state before
// anything is staged, so every replica refuses the same entry; any other
// error is a fault of this replica.
func tsRefusal(err error) (sm.Result, bool) {
	if refusal, ok := MetricLimitResult(err); ok {
		return refusal, true
	}
	if statemachine.RefusalKind(err) != protocol.AppErrorInvalid {
		return sm.Result{}, false
	}
	return statemachine.RefusalResult(err), true
}

// TSBatchMetrics returns the metric name of every point in points, the
// names a batch write asks timeseries.AdmitMetrics to admit.
func TSBatchMetrics(points []protocol.TSWriteParams) []string {
	metrics := make([]string, len(points))
	for i, p := range points {
		metrics[i] = p.Metric
	}
	return metrics
}
