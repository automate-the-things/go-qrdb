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

package statemachine

import (
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// exactRangeDeleter is a TimeSeriesStore that takes the bounds of a delete
// literally: both are included, 0 is 1970 like any other time, and a missing
// start or end is math.MinInt64 or math.MaxInt64. It is apart from
// TimeSeriesStore because a store that reads a 0 as no bound compiles all the
// same, and would delete points outside the range.
type exactRangeDeleter interface {
	DeleteSeriesRange(metric string, startNs, endNs int64, tags map[string]string) error
}

// applyTSDelete applies an OpTSDeleteSeries payload to ts.
//
// A command with the compound-keys marker names both bounds, and 0 is 1970
// there. DeleteSeries has always been called with 0 for a missing bound, so
// such a command goes to the store's DeleteSeriesRange (exactRangeDeleter) and
// is refused when ts has none. A command without the marker goes to
// DeleteSeries with the bounds it carries, as it did before the marker: its
// two times are compared only when it names both.
//
// A reversed range, and a delete ts refuses as invalid input, is a
// deterministic consequence of the committed command: it is answered as a
// refusal, so the next command applies. Any other store error halts.
func applyTSDelete(ts TimeSeriesStore, payload []byte, revision uint64) (sm.Result, error) {
	p, compound, err := protocol.DecodeTSDeleteSeries(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "ts delete series: " + err.Error()}
	}
	bothBounds := compound || (p.StartNs != 0 && p.EndNs != 0)
	if bothBounds && p.StartNs > p.EndNs {
		return RefusalResult(&timeseries.InvalidTimeRangeError{Start: time.Unix(0, p.StartNs), End: time.Unix(0, p.EndNs)}), nil
	}
	remove := ts.DeleteSeries
	if compound {
		exact, ok := ts.(exactRangeDeleter)
		if !ok {
			return CapabilityResult("the time-series store does not take exact delete bounds (DeleteSeriesRange)"), nil
		}
		remove = exact.DeleteSeriesRange
	}
	if err := remove(p.Metric, p.StartNs, p.EndNs, p.Tags); err != nil {
		if RefusalKind(err) == protocol.AppErrorInvalid {
			return RefusalResult(err), nil
		}
		return sm.Result{}, &StorageError{Op: "ts-delete-series", Inner: err}
	}
	return sm.Result{Value: revision}, nil
}

// tsMetricCapRefusal decides a time-series write naming metrics against the
// shard's metric cap (protocol.AppendTSMetricCap) in the apply path, over the
// store the write applies to, so every replica reaches the same verdict in log
// order (go-qrdb#1088). It returns the refusal result and true when the write
// would take the store past maxMetrics distinct metric names; a maxMetrics of
// zero is no cap, and a write naming only held metrics is always admitted.
//
// The refusal is an application result, not an error, so consensus advances.
// ListMetrics returns names in key order, so an exact name is the first one
// its own prefix lists.
func tsMetricCapRefusal(ts TimeSeriesStore, metrics []string, maxMetrics uint32) (sm.Result, bool, error) {
	if maxMetrics == 0 {
		return sm.Result{}, false, nil
	}
	fresh := make(map[string]struct{}, len(metrics))
	for _, metric := range metrics {
		if metric == "" {
			continue
		}
		if _, seen := fresh[metric]; seen {
			continue
		}
		names, err := ts.ListMetrics(metric, 1)
		if err != nil {
			return sm.Result{}, false, &StorageError{Op: "ts-metric-cap", Inner: err}
		}
		if len(names) == 0 || names[0] != metric {
			fresh[metric] = struct{}{}
		}
	}
	if len(fresh) == 0 {
		return sm.Result{}, false, nil
	}
	refusal := sm.Result{Data: protocol.EncodeLimitRefusal(protocol.LimitMetrics, maxMetrics)}
	if uint64(len(fresh)) > uint64(maxMetrics) {
		return refusal, true, nil
	}
	room := int(maxMetrics) - len(fresh)
	held, err := ts.ListMetrics("", room+1)
	if err != nil {
		return sm.Result{}, false, &StorageError{Op: "ts-metric-cap", Inner: err}
	}
	if len(held) > room {
		return refusal, true, nil
	}
	return sm.Result{}, false, nil
}

// tsBatchMetrics returns the metric name of every point in points.
func tsBatchMetrics(points []protocol.TSWriteParams) []string {
	metrics := make([]string, len(points))
	for i, p := range points {
		metrics[i] = p.Metric
	}
	return metrics
}
