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

package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// boundsGatedHost is a clustered host on which every feature but
// timeSeriesCompoundKeys is active, and that one as active says: a group with
// a member that ignores the marker.
type boundsGatedHost struct {
	*mockHost
	active bool
}

func (h *boundsGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != timeSeriesCompoundKeys || h.active
}

var _ FeatureGatedHost = (*boundsGatedHost)(nil)

// The proposer asks for the feature by a name of its own; were it not the
// name the gate advertises, the marker would never be proposed.
func TestTimeSeriesCompoundKeys_IsAdvertised(t *testing.T) {
	if !slices.Contains(featuregate.Supported(), timeSeriesCompoundKeys) {
		t.Fatalf("featuregate.Supported() lacks %q", timeSeriesCompoundKeys)
	}
}

func TestTimeSeriesService_MarkerFollowsTheGate(t *testing.T) {
	var proposed []byte
	inner := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			proposed = bytes.Clone(cmd)
			return sm.Result{Value: 1}, nil
		},
	}
	cutoff := time.Unix(0, 1700000000000000000)
	encode := func(cmd []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		return cmd
	}
	for _, tc := range []struct {
		name   string
		host   Host
		marked bool
	}{
		{name: "not active", host: &boundsGatedHost{mockHost: inner}, marked: false},
		{name: "active", host: &boundsGatedHost{mockHost: inner, active: true}, marked: true},
		{name: "host that gates nothing", host: inner, marked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := NewTimeSeriesService(tc.host, 1)

			if err := svc.DeleteSeries(context.Background(), &DeleteRequest{Metric: "disk", EndTime: cutoff}); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			var start int64
			if tc.marked {
				start = math.MinInt64
			}
			if want := encode(protocol.EncodeTSDeleteSeries("disk", start, cutoff.UnixNano(), nil, tc.marked)); !bytes.Equal(proposed, want) {
				t.Fatalf("DeleteSeries proposed %x, want %x", proposed, want)
			}

			if err := svc.ApplyRetention(context.Background(), "disk", cutoff); err != nil {
				t.Fatalf("ApplyRetention: %v", err)
			}
			if want := encode(protocol.EncodeTSApplyRetention("disk", cutoff.UnixNano(), tc.marked)); !bytes.Equal(proposed, want) {
				t.Fatalf("ApplyRetention proposed %x, want %x", proposed, want)
			}
		})
	}
}

// TestTimeSeriesService_DeleteBoundOfZero: a command without the marker cannot
// tell a bound of 0 from no bound, so the delete is refused instead of
// removing points outside the range. With the marker, 0 is carried as written.
func TestTimeSeriesService_DeleteBoundOfZero(t *testing.T) {
	var proposed []byte
	inner := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			proposed = bytes.Clone(cmd)
			return sm.Result{Value: 1}, nil
		},
	}
	epoch, later := time.Unix(0, 0), time.Unix(0, 5)
	for _, tc := range []struct {
		name               string
		start, end         time.Time
		wantStart, wantEnd int64
	}{
		{name: "end", end: epoch, wantStart: math.MinInt64},
		{name: "start", start: epoch, wantEnd: math.MaxInt64},
		{name: "start, with an end", start: epoch, end: later, wantEnd: 5},
		{name: "both", start: epoch, end: epoch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proposed = nil
			req := &DeleteRequest{Metric: "disk", StartTime: tc.start, EndTime: tc.end}
			err := NewTimeSeriesService(&boundsGatedHost{mockHost: inner}, 7).DeleteSeries(context.Background(), req)
			var notActive *feature.NotActiveError
			if !errors.As(err, &notActive) || notActive.Feature != timeSeriesCompoundKeys || notActive.ShardID != 7 {
				t.Fatalf("DeleteSeries = %v, want %q not active on shard 7", err, timeSeriesCompoundKeys)
			}
			if proposed != nil {
				t.Fatalf("a refused delete was proposed: %x", proposed)
			}

			open := NewTimeSeriesService(&boundsGatedHost{mockHost: inner, active: true}, 7)
			if err := open.DeleteSeries(context.Background(), req); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			want, err := protocol.EncodeTSDeleteSeries("disk", tc.wantStart, tc.wantEnd, nil, true)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			if !bytes.Equal(proposed, want) {
				t.Fatalf("DeleteSeries proposed %x, want %x", proposed, want)
			}
		})
	}
}

// dataGatedHost is a group in which the compound keys are active and the
// time-series data feature is not.
type dataGatedHost struct{ *mockHost }

func (h *dataGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.TimeSeriesData
}

// TestTimeSeriesService_MarkedCommandsNeedTheDataFeature: the first marked
// command stores the layout record, so a delete and a retention wait for the
// data feature like a write does.
func TestTimeSeriesService_MarkedCommandsNeedTheDataFeature(t *testing.T) {
	proposals := 0
	svc := NewTimeSeriesService(&dataGatedHost{mockHost: &mockHost{
		syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			proposals++
			return sm.Result{Value: 1}, nil
		},
	}}, 7)
	ctx, at := context.Background(), time.Unix(0, 5)
	for name, err := range map[string]error{
		"Write":          svc.Write(ctx, "disk", 1, at, nil),
		"DeleteSeries":   svc.DeleteSeries(ctx, &DeleteRequest{Metric: "disk", StartTime: at, EndTime: at}),
		"ApplyRetention": svc.ApplyRetention(ctx, "disk", at),
	} {
		var notActive *feature.NotActiveError
		if !errors.As(err, &notActive) || notActive.Feature != featuregate.TimeSeriesData || notActive.ShardID != 7 {
			t.Errorf("%s = %v, want %q not active on shard 7", name, err, featuregate.TimeSeriesData)
		}
	}
	if proposals != 0 {
		t.Errorf("%d commands were proposed, want none", proposals)
	}
}

// TestTimeSeriesService_CutoffPastTheLastTime_IsRefused: the nearest cutoff a
// command can carry would keep the point at the last timestamp, so a later one
// is the caller's fault. The last timestamp itself is a cutoff like any other.
func TestTimeSeriesService_CutoffPastTheLastTime_IsRefused(t *testing.T) {
	proposals := 0
	inner := &mockHost{
		syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			proposals++
			return sm.Result{Value: 1}, nil
		},
	}
	last := time.Unix(0, math.MaxInt64)
	for _, active := range []bool{false, true} {
		proposals = 0
		svc := NewTimeSeriesService(&boundsGatedHost{mockHost: inner, active: active}, 7)
		err := svc.ApplyRetention(context.Background(), "disk", last.Add(1))
		var encErr *EncodeRequestError
		var tooLate *RetentionCutoffError
		if !errors.As(err, &encErr) || !errors.As(err, &tooLate) || !tooLate.Cutoff.Equal(last.Add(1)) {
			t.Errorf("active %v: ApplyRetention = %v, want *RetentionCutoffError as invalid input", active, err)
		}
		if err != nil && !strings.Contains(err.Error(), "2262-04-11T23:47:16.854775808Z") {
			t.Errorf("active %v: error %q does not name the cutoff", active, err)
		}
		if proposals != 0 {
			t.Errorf("active %v: %d commands were proposed, want none", active, proposals)
		}
		if err := svc.ApplyRetention(context.Background(), "disk", last); err != nil || proposals != 1 {
			t.Errorf("active %v: cutoff at the last time: %v with %d proposals, want one", active, err, proposals)
		}
	}
}

// TestTimeSeriesService_RangesTheOldKeysCannotHold: the previous keys order a
// time before 1970 after every later one, so a range that reaches across 1970
// selects other points than it names, a bound of 0 is none, and a delete
// without an end depends on the clock of each replica. Until the feature is
// active such a delete or retention is refused, and nothing is proposed.
func TestTimeSeriesService_RangesTheOldKeysCannotHold(t *testing.T) {
	proposals := 0
	inner := &mockHost{
		syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			proposals++
			return sm.Result{Value: 1}, nil
		},
	}
	at := func(ns int64) time.Time { return time.Unix(0, ns) }
	var none time.Time
	remove := func(start, end time.Time) func(TimeSeriesServicer) error {
		return func(svc TimeSeriesServicer) error {
			return svc.DeleteSeries(context.Background(), &DeleteRequest{Metric: "disk", StartTime: start, EndTime: end})
		}
	}
	retain := func(cutoff time.Time) func(TimeSeriesServicer) error {
		return func(svc TimeSeriesServicer) error {
			return svc.ApplyRetention(context.Background(), "disk", cutoff)
		}
	}
	for _, tc := range []struct {
		name    string
		call    func(TimeSeriesServicer) error
		refused bool
	}{
		{name: "no start, end before 1970", call: remove(none, at(-2)), refused: true},
		{name: "no start, end one before 1970", call: remove(none, at(-1)), refused: true},
		{name: "start before 1970, no end", call: remove(at(-5), none), refused: true},
		{name: "start before and end after 1970", call: remove(at(-5), at(5)), refused: true},
		{name: "end one before 1970", call: remove(at(-5), at(-1)), refused: true},
		{name: "start before every point time", call: remove(time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC), at(5)), refused: true},
		{name: "both before 1970", call: remove(at(-5), at(-2))},
		{name: "both after 1970", call: remove(at(2), at(5))},
		{name: "end at the last point time", call: remove(at(2), at(math.MaxInt64))},
		{name: "no bounds", call: remove(none, none), refused: true},
		{name: "no end", call: remove(at(2), none), refused: true},
		{name: "start at 1970", call: remove(at(0), at(5)), refused: true},
		{name: "no start, end after 1970", call: remove(none, at(5))},
		{name: "cutoff before 1970", call: retain(at(-1)), refused: true},
		{name: "cutoff before every point time", call: retain(time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC)), refused: true},
		{name: "cutoff at 1970", call: retain(at(0)), refused: true},
		{name: "cutoff after 1970", call: retain(at(1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proposals = 0
			err := tc.call(NewTimeSeriesService(&boundsGatedHost{mockHost: inner}, 7))
			var notActive *feature.NotActiveError
			if refused := errors.As(err, &notActive); refused != tc.refused || (!refused && err != nil) {
				t.Fatalf("not active: %v, want refused %v", err, tc.refused)
			}
			if want := map[bool]int{true: 0, false: 1}[tc.refused]; proposals != want {
				t.Fatalf("not active: %d proposals, want %d", proposals, want)
			}
			if err := tc.call(NewTimeSeriesService(&boundsGatedHost{mockHost: inner, active: true}, 7)); err != nil {
				t.Fatalf("active: %v", err)
			}
		})
	}
}

// TestTimeSeriesService_DeleteOutsideThePointTimes: a command carries a bound
// as a timestamp, and the one nearest to a range that lies whole before or
// after every point time can be the time of a point. Such a delete has nothing
// to remove and is not proposed.
func TestTimeSeriesService_DeleteOutsideThePointTimes(t *testing.T) {
	proposals := 0
	inner := &mockHost{
		syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			proposals++
			return sm.Result{Value: 1}, nil
		},
	}
	var none time.Time
	smallest, largest := time.Unix(0, math.MinInt64), time.Unix(0, math.MaxInt64)
	early, late := time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		start, end time.Time
		proposed   bool
	}{
		{name: "before", start: early, end: smallest.Add(-1)},
		{name: "before, no start", end: early},
		{name: "after", start: largest.Add(1), end: late},
		{name: "after, no end", start: late, end: none},
		{name: "up to the smallest", start: early, end: smallest, proposed: true},
		{name: "from the largest", start: largest, end: late, proposed: true},
	} {
		for _, active := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/active %v", tc.name, active), func(t *testing.T) {
				proposals = 0
				svc := NewTimeSeriesService(&boundsGatedHost{mockHost: inner, active: active}, 7)
				if err := svc.DeleteSeries(context.Background(), &DeleteRequest{Metric: "disk", StartTime: tc.start, EndTime: tc.end}); err != nil {
					t.Fatalf("DeleteSeries: %v", err)
				}
				if got := proposals == 1; got != tc.proposed {
					t.Fatalf("%d proposals, want proposed = %v", proposals, tc.proposed)
				}
			})
		}
	}
}

// TestTimeSeriesService_ReversedRange_IsRefused: a range whose end lies before
// its start, and a request without a metric, are the caller's fault and are
// never proposed, whether or not the feature is active.
func TestTimeSeriesService_ReversedRange_IsRefused(t *testing.T) {
	proposals := 0
	inner := &mockHost{
		syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			proposals++
			return sm.Result{Value: 1}, nil
		},
	}
	ctx := context.Background()
	for _, active := range []bool{false, true} {
		svc := NewTimeSeriesService(&boundsGatedHost{mockHost: inner, active: active}, 7)
		for _, end := range []int64{0, 4, -1} {
			err := svc.DeleteSeries(ctx, &DeleteRequest{Metric: "disk", StartTime: time.Unix(0, 5), EndTime: time.Unix(0, end)})
			var reversed *timeseries.InvalidTimeRangeError
			if !errors.As(err, &reversed) {
				t.Errorf("active %v, end %d: %v, want *timeseries.InvalidTimeRangeError", active, end, err)
			}
		}
		for name, err := range map[string]error{
			"DeleteSeries":   svc.DeleteSeries(ctx, &DeleteRequest{}),
			"ApplyRetention": svc.ApplyRetention(ctx, "", time.Unix(0, 5)),
		} {
			var invalid *timeseries.InvalidMetricError
			if !errors.As(err, &invalid) {
				t.Errorf("active %v: %s without a metric: %v, want *timeseries.InvalidMetricError", active, name, err)
			}
		}
	}
	if proposals != 0 {
		t.Errorf("%d commands were proposed, want none", proposals)
	}
}

// TestTimeSeriesService_WriteKeysFollowTheGate: a write carries the marker once
// the feature is active in the group, and at once on a host that gates nothing.
func TestTimeSeriesService_WriteKeysFollowTheGate(t *testing.T) {
	var proposed []byte
	inner := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			proposed = bytes.Clone(cmd)
			return sm.Result{Value: 1}, nil
		},
	}

	ctx := context.Background()
	at := time.Unix(0, 1700000000000000000)
	for _, tc := range []struct {
		name   string
		host   Host
		marked bool
	}{
		{name: "not active", host: &boundsGatedHost{mockHost: inner}, marked: false},
		{name: "active", host: &boundsGatedHost{mockHost: inner, active: true}, marked: true},
		{name: "host that gates nothing", host: inner, marked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := NewTimeSeriesService(tc.host, 1)
			point := DataPoint{Metric: "disk", Value: 1, Timestamp: at}
			for name, write := range map[string]func() error{
				"Write":      func() error { return svc.Write(ctx, "disk", 1, at, nil) },
				"WritePoint": func() error { return svc.WritePoint(ctx, &point) },
				"WriteBatch": func() error { return svc.WriteBatch(ctx, []DataPoint{point}) },
			} {
				if err := write(); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				var params protocol.TSWriteParams
				var err error
				if proposed[0] == protocol.OpTSWriteBatch {
					var batch []protocol.TSWriteParams
					if batch, _, err = protocol.DecodeTSWriteBatch(proposed[1:]); err == nil {
						params = batch[0]
					}
				} else {
					params, err = protocol.DecodeTSWrite(proposed[1:])
				}
				if err != nil {
					t.Fatalf("%s: decode the proposal: %v", name, err)
				}
				if params.CompoundKeys != tc.marked {
					t.Errorf("%s proposed marker %v, want %v", name, params.CompoundKeys, tc.marked)
				}
			}
		})
	}
}

// TestTimeSeriesService_ConsistencyReads_ReturnFailures: a read the host
// refuses, or answers with another type, is an error and not an empty result.
func TestTimeSeriesService_ConsistencyReads_ReturnFailures(t *testing.T) {
	refused := errors.New("read refused")
	ctx := context.Background()
	at := time.Unix(0, 1700000000000000000)
	var opts consistency.ReadOptions
	for name, read := range map[string]func(svc TimeSeriesServicer) error{
		"QueryWithConsistency": func(svc TimeSeriesServicer) error {
			_, err := svc.QueryWithConsistency(ctx, "disk", at, at, opts)
			return err
		},
		"AggregateWithConsistency": func(svc TimeSeriesServicer) error {
			_, err := svc.AggregateWithConsistency(ctx, "disk", at, at, AggSum, time.Second, opts)
			return err
		},
		"QueryRichWithConsistency": func(svc TimeSeriesServicer) error {
			_, err := svc.QueryRichWithConsistency(ctx, &QueryRequest{Metric: "disk"}, opts)
			return err
		},
		"ListMetricsWithConsistency": func(svc TimeSeriesServicer) error {
			_, err := svc.ListMetricsWithConsistency(ctx, "", 1, opts)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			var answer any
			var answerErr error
			svc := NewTimeSeriesService(&mockHost{
				readWithConsistencyFn: func(context.Context, uint64, any, consistency.ReadOptions) (any, error) {
					return answer, answerErr
				},
			}, 1)

			answerErr = refused
			if err := read(svc); !errors.Is(err, refused) {
				t.Errorf("refused read = %v, want %v", err, refused)
			}
			answer, answerErr = "another type", nil
			var typeErr *unexpectedResultTypeError
			if err := read(svc); !errors.As(err, &typeErr) {
				t.Errorf("read answered with another type = %v, want *unexpectedResultTypeError", err)
			}
		})
	}
}

// TestTimeSeriesService_MetricTooLongForItsField_IsRefused: a metric the
// command's length field cannot describe is refused before it is proposed.
func TestTimeSeriesService_MetricTooLongForItsField_IsRefused(t *testing.T) {
	proposals := 0
	svc := NewTimeSeriesService(&mockHost{
		syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			proposals++
			return sm.Result{Value: 1}, nil
		},
	}, 1)
	ctx := context.Background()
	at := time.Unix(0, 1700000000000000000)
	metric := strings.Repeat("m", 1<<16)
	for name, err := range map[string]error{
		"Write":          svc.Write(ctx, metric, 1, at, nil),
		"WritePoint":     svc.WritePoint(ctx, &DataPoint{Metric: metric, Value: 1, Timestamp: at}),
		"WriteBatch":     svc.WriteBatch(ctx, []DataPoint{{Metric: metric, Value: 1, Timestamp: at}}),
		"DeleteSeries":   svc.DeleteSeries(ctx, &DeleteRequest{Metric: metric}),
		"ApplyRetention": svc.ApplyRetention(ctx, metric, at),
	} {
		var encErr *EncodeRequestError
		if !errors.As(err, &encErr) {
			t.Errorf("%s = %v, want *EncodeRequestError", name, err)
		}
	}
	if proposals != 0 {
		t.Errorf("%d commands were proposed, want none", proposals)
	}
}
