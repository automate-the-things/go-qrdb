//go:build qrdb_ts

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package engine

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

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
		cmd  func(marker ...bool) []byte
	}{
		{name: "delete", cmd: func(m ...bool) []byte {
			return mustEncode(protocol.EncodeTSDeleteSeries("disk", 0, 0, nil, m...))
		}},
		{name: "delete with a tag", cmd: func(m ...bool) []byte {
			return mustEncode(protocol.EncodeTSDeleteSeries("disk", 0, 0, map[string]string{"host": "a"}, m...))
		}},
		{name: "retention", cmd: func(m ...bool) []byte {
			return mustEncode(protocol.EncodeTSApplyRetention("disk", math.MaxInt64, m...))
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
						Metric: metric, Start: at.Add(-time.Hour), End: at.Add(time.Hour), PreviousKeys: !side.marked,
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
					Metric: "m", Start: at, End: at, PreviousKeys: !side.marked,
				}).([]timeseries.DataPoint)
				if !ok || int64(len(points)) != side.count {
					t.Errorf("query = %+v, want %d points", points, side.count)
				}
				agg, ok := lookup(service.TSAggregateRequest{
					Metric: "m", Start: at, End: at, Func: timeseries.AggSum, PreviousKeys: !side.marked,
				}).([]timeseries.AggResult)
				if !ok || len(agg) != 1 || agg[0].Value != side.sum {
					t.Errorf("aggregate = %+v, want the sum %v", agg, side.sum)
				}
				rich, ok := lookup(service.TSRichQueryRequest{
					Request:      &timeseries.QueryRequest{Metric: "m", StartTime: at, EndTime: at.Add(1)},
					PreviousKeys: !side.marked,
				}).(*timeseries.QueryResult)
				if !ok || int64(len(rich.Points)) != side.count {
					t.Errorf("rich query = %+v, want %d points", rich, side.count)
				}
			})
		}
	}
}

// TestMVCCEngine_TSWrite_RefusesTooLongKey: a point key over the limit is an
// application refusal, not an error that would stall the group, and the next
// entry applies.
func TestMVCCEngine_TSWrite_RefusesTooLongKey(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// Every zero byte takes two in the key.
	tags := map[string]string{"k": strings.Repeat("\x00", protocol.MaxClientKeyLength/2)}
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
			if results[0].Value != 0 || !strings.Contains(string(results[0].Data), "key") {
				t.Errorf("result = %+v, want the key-length refusal", results[0])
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
