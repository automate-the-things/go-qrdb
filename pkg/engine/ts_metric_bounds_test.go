//go:build qrdb_ts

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
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// TestMVCCEngine_TSCompoundKeys applies each command with and without the
// compound-keys marker. With it the points of "disk:0" stay; without it they
// go with the points of "disk", as on a member from before the marker, so a
// group of both kinds holds the same points while the gate is off.
func TestMVCCEngine_TSCompoundKeys(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		cmd  func(marked bool) []byte
	}{
		{name: "delete", cmd: func(marked bool) []byte {
			start, end := deleteBounds(marked)
			return mustEncode(protocol.EncodeTSDeleteSeries("disk", start, end, nil, marked))
		}},
		{name: "delete with a tag", cmd: func(marked bool) []byte {
			start, end := deleteBounds(marked)
			return mustEncode(protocol.EncodeTSDeleteSeries("disk", start, end, map[string]string{"host": "a"}, marked))
		}},
		{name: "retention", cmd: func(marked bool) []byte {
			return mustEncode(protocol.EncodeTSApplyRetention("disk", math.MaxInt64, marked))
		}},
	} {
		for _, side := range []struct {
			name   string
			marked bool
			remain int
		}{
			{name: "marked", marked: true, remain: 1},
			{name: "unmarked", marked: false, remain: 0},
		} {
			t.Run(tc.name+"/"+side.name, func(t *testing.T) {
				stg := memory.NewStorage()
				defer func() { _ = stg.Close() }()
				eng, err := NewMVCCEngine(stg, WithMVCCTimeSeries(newTS(t, stg)))
				if err != nil {
					t.Fatalf("NewMVCCEngine: %v", err)
				}
				defer func() { _ = eng.Close(context.Background()) }()

				tags := map[string]string{"host": "a"}
				entries := []sm.Entry{
					{Index: 1, Cmd: protocol.AppendTSMetricCap(mustEncode(protocol.EncodeTSWrite("disk", at.UnixNano(), 1, tags)), 0, side.marked)},
					{Index: 2, Cmd: protocol.AppendTSMetricCap(mustEncode(protocol.EncodeTSWrite("disk:0", at.UnixNano(), 2, tags)), 0, side.marked)},
					{Index: 3, Cmd: tc.cmd(side.marked)},
				}
				results := make([]sm.Result, len(entries))
				if err := eng.Update(context.Background(), entries, results); err != nil {
					t.Fatalf("Update: %v", err)
				}
				if results[2].Value != 1 {
					t.Fatalf("command result = %+v, want 1", results[2])
				}
				for metric, want := range map[string]int{"disk": 0, "disk:0": side.remain} {
					got, err := eng.Lookup(context.Background(), service.TSQueryRequest{
						Metric: metric, Start: at.Add(-time.Hour), End: at.Add(time.Hour),
					})
					if err != nil {
						t.Fatalf("query %s: %v", metric, err)
					}
					if points, ok := got.([]timeseries.DataPoint); !ok || len(points) != want {
						t.Fatalf("query %s = %+v, want %d points", metric, got, want)
					}
				}
			})
		}
	}
}

// TestMVCCEngine_TSWrite_CompoundKeys applies every write command with two tag
// sets that share a key in the previous release's layout. The marker must
// reach the store: with it both points stay, without it the second replaces
// the first, as on a member from before the marker.
func TestMVCCEngine_TSWrite_CompoundKeys(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first, second := map[string]string{"a": "1;b:2"}, map[string]string{"a": "1", "b": "2"}
	for _, tc := range []struct {
		name string
		cmds [][]byte
	}{
		{name: "write", cmds: [][]byte{
			mustEncode(protocol.EncodeTSWrite("m", at.UnixNano(), 1, first)),
			mustEncode(protocol.EncodeTSWrite("m", at.UnixNano(), 2, second)),
		}},
		{name: "write point", cmds: [][]byte{
			mustEncode(protocol.EncodeTSWritePoint("m", at.UnixNano(), 1, first)),
			mustEncode(protocol.EncodeTSWritePoint("m", at.UnixNano(), 2, second)),
		}},
		{name: "write batch", cmds: [][]byte{
			mustEncode(protocol.EncodeTSWriteBatch([]protocol.TSWriteParams{
				{Metric: "m", Timestamp: at.UnixNano(), Value: 1, Tags: first},
				{Metric: "m", Timestamp: at.UnixNano(), Value: 2, Tags: second},
			})),
		}},
	} {
		for _, side := range []struct {
			name   string
			marked bool
			count  int64
			sum    float64
		}{
			{name: "marked", marked: true, count: 2, sum: 3},
			{name: "unmarked", marked: false, count: 1, sum: 2},
		} {
			t.Run(tc.name+"/"+side.name, func(t *testing.T) {
				eng := newTSEngine(t)
				var entries []sm.Entry
				for i, cmd := range tc.cmds {
					entries = append(entries, sm.Entry{
						Index: uint64(i + 1), Cmd: protocol.AppendTSMetricCap(cmd, 5, side.marked),
					})
				}
				updateTS(t, eng, entries)

				lookup := func(query any) any {
					t.Helper()
					got, err := eng.Lookup(context.Background(), query)
					if err != nil {
						t.Fatalf("Lookup(%T): %v", query, err)
					}
					return got
				}
				points, ok := lookup(service.TSQueryRequest{
					Metric: "m", Start: at, End: at,
				}).([]timeseries.DataPoint)
				if !ok || int64(len(points)) != side.count {
					t.Errorf("query = %+v, want %d points", points, side.count)
				}
				agg, ok := lookup(service.TSAggregateRequest{
					Metric: "m", Start: at, End: at, Func: timeseries.AggSum,
				}).([]timeseries.AggResult)
				if !ok || len(agg) != 1 || agg[0].Value != side.sum {
					t.Errorf("aggregate = %+v, want the sum %v", agg, side.sum)
				}
				rich, ok := lookup(service.TSRichQueryRequest{
					Request: &timeseries.QueryRequest{Metric: "m", StartTime: at, EndTime: at.Add(1)},
				}).(*timeseries.QueryResult)
				if !ok || int64(len(rich.Points)) != side.count {
					t.Errorf("rich query = %+v, want %d points", rich, side.count)
				}
			})
		}
	}
}

// tooLongPointKeyLen is the length of the compound key of a point of "m" with
// tooLongTags: the prefix, the metric, the timestamp and the tag.
const tooLongPointKeyLen = len("ts:") + len("m\x00\x00") + 8 + len("k\x00\x00") + 2*(protocol.MaxClientKeyLength/2) + 2

// deleteBounds returns the bounds of a delete without any, as a command with
// or without the compound-keys marker carries them.
func deleteBounds(marked bool) (startNs, endNs int64) {
	if marked {
		return math.MinInt64, math.MaxInt64
	}
	return 0, 0
}

// TestMVCCEngine_TSDeleteSeries_ZeroIsABound: the first nanosecond of 1970 bounds a
// delete like any other time, from the service call to the stored points, and
// only a missing bound is none.
func TestMVCCEngine_TSDeleteSeries_ZeroIsABound(t *testing.T) {
	for _, tc := range []struct {
		name       string
		start, end time.Time
		want       []int64
	}{
		{name: "start", start: time.Unix(0, 0), want: []int64{-2, -1}},
		{name: "end", end: time.Unix(0, 0), want: []int64{1}},
		{name: "both", start: time.Unix(0, 0), end: time.Unix(0, 0), want: []int64{-2, -1, 1}},
		{name: "before 1970", start: time.Unix(0, -2), end: time.Unix(0, -1), want: []int64{0, 1}},
		{name: "after every point time", start: time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC), want: []int64{-2, -1, 0, 1}},
		{name: "none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			state := newTSEngine(t)
			svc := service.NewTimeSeriesService(&tsApplyHost{state: state}, 1)
			for ns := int64(-2); ns <= 1; ns++ {
				if err := svc.Write(ctx, "m", 1, time.Unix(0, ns), nil); err != nil {
					t.Fatalf("Write at %d ns: %v", ns, err)
				}
			}
			if err := svc.DeleteSeries(ctx, &service.DeleteRequest{Metric: "m", StartTime: tc.start, EndTime: tc.end}); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			got, err := state.Lookup(ctx, service.TSQueryRequest{Metric: "m", Start: time.Unix(0, -9), End: time.Unix(0, 9)})
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			var left []int64
			for _, p := range got.([]timeseries.DataPoint) {
				left = append(left, p.Timestamp.UnixNano())
			}
			if !slices.Equal(left, tc.want) {
				t.Fatalf("points left at %v ns, want %v", left, tc.want)
			}
		})
	}
}

// tsMemberHost is one member's view of a group: members share the applied state
// and differ in whether they have seen the compound keys become active. The
// data feature is active on all of them, so that every write is served.
type tsMemberHost struct {
	*tsApplyHost
	active bool
}

func (h *tsMemberHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return h.active || f == featuregate.TimeSeriesData
}

func (h *tsMemberHost) SyncRead(ctx context.Context, _ uint64, query any) (any, error) {
	return h.state.Lookup(ctx, query)
}

// TestMVCCEngine_TSRead_KeysFollowTheAppliedState: members that disagree
// on whether the feature is active answer every read alike at one applied
// index. The keys change with the first command that carries the marker.
func TestMVCCEngine_TSRead_KeysFollowTheAppliedState(t *testing.T) {
	ctx := context.Background()
	group := &tsApplyHost{state: newTSEngine(t)}
	behind := service.NewTimeSeriesService(&tsMemberHost{tsApplyHost: group}, 1)
	ahead := service.NewTimeSeriesService(&tsMemberHost{tsApplyHost: group, active: true}, 1)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	check := func(when string, want ...float64) {
		t.Helper()
		for member, svc := range map[string]service.TimeSeriesServicer{"behind": behind, "ahead": ahead} {
			points, err := svc.Query(ctx, "m", at, at.Add(time.Minute))
			if err != nil {
				t.Fatalf("%s: %s: Query: %v", when, member, err)
			}
			rich, err := svc.QueryRich(ctx, &service.QueryRequest{Metric: "m", StartTime: at, EndTime: at.Add(time.Minute)})
			if err != nil {
				t.Fatalf("%s: %s: QueryRich: %v", when, member, err)
			}
			agg, err := svc.Aggregate(ctx, "m", at, at.Add(time.Minute), timeseries.AggSum, time.Hour)
			if err != nil {
				t.Fatalf("%s: %s: Aggregate: %v", when, member, err)
			}
			var sum float64
			for _, v := range want {
				sum += v
			}
			if len(points) != len(want) || len(rich.Points) != len(want) || len(agg) != 1 || agg[0].Value != sum {
				t.Errorf("%s: %s: query %+v, rich query %+v, aggregate %+v, want the values %v", when, member, points, rich.Points, agg, want)
			}
		}
	}

	if err := behind.Write(ctx, "m", 1, at, nil); err != nil {
		t.Fatalf("Write without the marker: %v", err)
	}
	check("before the first marked command", 1)
	if err := ahead.Write(ctx, "m", 2, at.Add(time.Second), nil); err != nil {
		t.Fatalf("Write with the marker: %v", err)
	}
	check("after the first marked command", 2)
	if err := behind.Write(ctx, "m", 4, at.Add(2*time.Second), nil); err != nil {
		t.Fatalf("second Write without the marker: %v", err)
	}
	check("after a late command without the marker", 2, 4)
}

// gatedTSHost is a tsApplyHost in a group in which only the data feature is
// active.
type gatedTSHost struct{ tsApplyHost }

func (h *gatedTSHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f == featuregate.TimeSeriesData
}

// TestMVCCEngine_TSDelete_BeforeTheGate_KeepsLaterPoints: while the previous keys
// are in use, a delete that ends before 1970 removes no later point, whether
// it is refused or served.
func TestMVCCEngine_TSDelete_BeforeTheGate_KeepsLaterPoints(t *testing.T) {
	ctx := context.Background()
	state := newTSEngine(t)
	svc := service.NewTimeSeriesService(&gatedTSHost{tsApplyHost{state: state}}, 1)
	for ns := int64(-4); ns <= 2; ns++ {
		if err := svc.Write(ctx, "m", 1, time.Unix(0, ns), nil); err != nil {
			t.Fatalf("Write at %d ns: %v", ns, err)
		}
	}
	var notActive *feature.NotActiveError
	if err := svc.DeleteSeries(ctx, &service.DeleteRequest{Metric: "m", EndTime: time.Unix(0, -2)}); !errors.As(err, &notActive) {
		t.Errorf("DeleteSeries without a start = %v, want *feature.NotActiveError", err)
	}
	if err := svc.DeleteSeries(ctx, &service.DeleteRequest{Metric: "m", StartTime: time.Unix(0, -4), EndTime: time.Unix(0, -3)}); err != nil {
		t.Errorf("DeleteSeries before 1970: %v", err)
	}
	var left []int64
	for ns := int64(-4); ns <= 2; ns++ {
		got, err := state.Lookup(ctx, service.TSQueryRequest{Metric: "m", Start: time.Unix(0, ns), End: time.Unix(0, ns)})
		if err != nil {
			t.Fatalf("query at %d ns: %v", ns, err)
		}
		if len(got.([]timeseries.DataPoint)) > 0 {
			left = append(left, ns)
		}
	}
	// The previous keys cannot be read at -1 ns alone: that range ends at 1970.
	if want := []int64{-2, 0, 1, 2}; !slices.Equal(left, want) {
		t.Errorf("points left at %v ns, want %v", left, want)
	}
}

// TestMVCCEngine_TSRefusedCommand_NextApplies: a committed command whose range is
// reversed, or that names no metric, is answered as invalid input, and the
// command after it applies.
func TestMVCCEngine_TSRefusedCommand_NextApplies(t *testing.T) {
	for name, cmd := range map[string][]byte{
		"marked delete, end of zero": mustEncode(protocol.EncodeTSDeleteSeries("m", 5, 0, nil, true)),
		"marked delete, reversed":    mustEncode(protocol.EncodeTSDeleteSeries("m", 5, 4, nil, true)),
		"unmarked delete, reversed":  mustEncode(protocol.EncodeTSDeleteSeries("m", 5, 4, nil, false)),
		"delete without a metric":    mustEncode(protocol.EncodeTSDeleteSeries("", 1, 2, nil, true)),
		"retention without a metric": mustEncode(protocol.EncodeTSApplyRetention("", 5, true)),
		"write without a metric":     protocol.AppendTSMetricCap(mustEncode(protocol.EncodeTSWrite("", 5, 1, nil)), 0, true),
		"point without a metric":     protocol.AppendTSMetricCap(mustEncode(protocol.EncodeTSWritePoint("", 5, 1, nil)), 0, true),
		"batch without a metric": protocol.AppendTSMetricCap(
			mustEncode(protocol.EncodeTSWriteBatch([]protocol.TSWriteParams{{Timestamp: 5, Value: 1}})), 0, true),
	} {
		t.Run(name, func(t *testing.T) {
			state := newTSEngine(t)
			next := protocol.AppendTSMetricCap(mustEncode(protocol.EncodeTSWrite("n", 5, 1, nil)), 0, true)
			results := make([]sm.Result, 2)
			err := state.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}, {Index: 2, Cmd: next}}, results)
			if err != nil {
				t.Fatalf("Update = %v, want the refusal in the result", err)
			}
			if _, kind, ok := protocol.DecodeAppErrorKind(results[0].Data); !ok || kind != protocol.AppErrorInvalid {
				t.Errorf("result = %+v (kind %d), want a refusal as invalid input", results[0], kind)
			}
			if results[1].Value != 1 {
				t.Errorf("next command = %+v, want 1", results[1])
			}
		})
	}
}

// tooLongTags returns a tag that every write command can carry and no point
// key can: each zero byte of its value takes two in the key.
func tooLongTags() map[string]string {
	return map[string]string{"k": strings.Repeat("\x00", protocol.MaxClientKeyLength/2)}
}

// tsApplyHost is a group of one: a proposal is applied to state at once.
type tsApplyHost struct {
	service.Host // the methods these tests never call

	state *MVCCEngine
	index uint64
}

func (h *tsApplyHost) SyncPropose(ctx context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	h.index++
	results := make([]sm.Result, 1)
	err := h.state.Update(ctx, []sm.Entry{{Index: h.index, Cmd: cmd}}, results)
	return results[0], err
}

// TestMVCCEngine_TSWrite_TooLongKeyIsTheCallersFault: a caller of every write gets
// the typed key-length error with the length of the key, the class every
// transport answers as a bad request, and the promise that nothing is stored.
func TestMVCCEngine_TSWrite_TooLongKeyIsTheCallersFault(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	svc := service.NewTimeSeriesService(&tsApplyHost{state: newTSEngine(t)}, 1)
	point := service.DataPoint{Metric: "m", Value: 1, Timestamp: at, Tags: tooLongTags()}
	for name, err := range map[string]error{
		"Write":      svc.Write(context.Background(), point.Metric, point.Value, at, point.Tags),
		"WritePoint": svc.WritePoint(context.Background(), &point),
		"WriteBatch": svc.WriteBatch(context.Background(), []service.DataPoint{point}),
	} {
		var tooLong *protocol.KeyTooLongError
		if !errors.As(err, &tooLong) || tooLong.Length != tooLongPointKeyLen {
			t.Errorf("%s = %T (%v), want *protocol.KeyTooLongError with length %d", name, err, err, tooLongPointKeyLen)
		}
		if got := errclass.Classify(err); got != errclass.InvalidArgument {
			t.Errorf("%s: class = %v, want %v", name, got, errclass.InvalidArgument)
		}
		if !errors.Is(err, service.ErrNotStored) {
			t.Errorf("%s = %v, want it to report that nothing is stored", name, err)
		}
	}
}

// TestMVCCEngine_TSWrite_RefusesTooLongKey: a point key over the limit is an
// application refusal, not an error that would stall the group, and the next
// entry applies.
func TestMVCCEngine_TSWrite_RefusesTooLongKey(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tags := tooLongTags()
	for name, cmd := range map[string][]byte{
		"write":       mustEncode(protocol.EncodeTSWrite("m", at.UnixNano(), 1, tags)),
		"write point": mustEncode(protocol.EncodeTSWritePoint("m", at.UnixNano(), 1, tags)),
		"write batch": mustEncode(protocol.EncodeTSWriteBatch([]protocol.TSWriteParams{
			{Metric: "m", Timestamp: at.UnixNano(), Value: 1},
			{Metric: "m", Timestamp: at.UnixNano(), Value: 1, Tags: tags},
		})),
	} {
		t.Run(name, func(t *testing.T) {
			eng := newTSEngine(t)
			results := updateTS(t, eng, []sm.Entry{
				{Index: 1, Cmd: protocol.AppendTSMetricCap(cmd, 0, true)},
				{Index: 2, Cmd: protocol.AppendTSMetricCap(mustEncode(protocol.EncodeTSWrite("n", at.UnixNano(), 1, nil)), 0, true)},
			})
			refusal := &protocol.KeyTooLongError{Length: tooLongPointKeyLen}
			if msg, kind, ok := protocol.DecodeAppErrorKind(results[0].Data); results[0].Value != 0 ||
				!ok || kind != protocol.AppErrorInvalid || msg != refusal.Error() {
				t.Errorf("result = %+v (kind %d), want the refusal %q as invalid input", results[0], kind, refusal)
			}
			if results[1].Value != 1 {
				t.Errorf("next entry = %+v, want 1", results[1])
			}
			for metric, want := range map[string]int{"m": 0, "n": 1} {
				got, err := eng.Lookup(context.Background(), service.TSQueryRequest{Metric: metric, Start: at, End: at})
				if err != nil {
					t.Fatalf("query %s: %v", metric, err)
				}
				if points, ok := got.([]timeseries.DataPoint); !ok || len(points) != want {
					t.Errorf("query %s = %+v, want %d points", metric, got, want)
				}
			}
		})
	}
}

func newTSEngine(t *testing.T) *MVCCEngine {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg, WithMVCCTimeSeries(newTS(t, stg)))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	return eng
}

func updateTS(t *testing.T, eng *MVCCEngine, entries []sm.Entry) []sm.Result {
	t.Helper()
	results := make([]sm.Result, len(entries))
	if err := eng.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}
	return results
}
