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

package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// TestPebbleStateMachine_TSDeleteSeries_CompoundKeysMarker applies one delete with
// and without the compound-keys marker. Without it the points of "disk:0" go
// with the points of "disk", as on a member from before the marker.
func TestPebbleStateMachine_TSDeleteSeries_CompoundKeysMarker(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		marked bool
		remain int
	}{
		{name: "marked", marked: true, remain: 1},
		{name: "unmarked", marked: false, remain: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openStoreWithTS(t)
			results := applyExtEntries(t, s, []sm.Entry{
				{Index: 1, Cmd: protocol.AppendTSMetricCap(mustEncode(protocol.EncodeTSWrite("disk", at.UnixNano(), 1, nil)), 0, tc.marked)},
				{Index: 2, Cmd: protocol.AppendTSMetricCap(mustEncode(protocol.EncodeTSWrite("disk:0", at.UnixNano(), 2, nil)), 0, tc.marked)},
				{Index: 3, Cmd: mustEncode(protocol.EncodeTSDeleteSeries("disk", 0, 0, nil, tc.marked))},
			})
			if results[2].Value != 1 {
				t.Fatalf("delete result = %+v, want 1", results[2])
			}
			for metric, want := range map[string]int{"disk": 0, "disk:0": tc.remain} {
				got, err := s.Lookup(context.Background(), service.TSQueryRequest{
					Metric: metric, Start: at.Add(-time.Hour), End: at.Add(time.Hour), PreviousKeys: !tc.marked,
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

// TestPebbleStateMachine_TSWrite_CompoundKeys applies every write command with
// two tag sets that share a key in the previous release's layout, with and
// without the marker, and reads them back through every query.
func TestPebbleStateMachine_TSWrite_CompoundKeys(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first, second := map[string]string{"a": "1;b:2"}, map[string]string{"a": "1", "b": "2"}
	for name, cmds := range map[string][][]byte{
		"write": {
			mustEncode(protocol.EncodeTSWrite("m", at.UnixNano(), 1, first)),
			mustEncode(protocol.EncodeTSWrite("m", at.UnixNano(), 2, second)),
		},
		"write point": {
			mustEncode(protocol.EncodeTSWritePoint("m", at.UnixNano(), 1, first)),
			mustEncode(protocol.EncodeTSWritePoint("m", at.UnixNano(), 2, second)),
		},
		"write batch": {
			mustEncode(protocol.EncodeTSWriteBatch([]protocol.TSWriteParams{
				{Metric: "m", Timestamp: at.UnixNano(), Value: 1, Tags: first},
				{Metric: "m", Timestamp: at.UnixNano(), Value: 2, Tags: second},
			})),
		},
	} {
		for _, side := range []struct {
			name   string
			marked bool
			count  int
			sum    float64
		}{
			{name: "marked", marked: true, count: 2, sum: 3},
			{name: "unmarked", marked: false, count: 1, sum: 2},
		} {
			t.Run(name+"/"+side.name, func(t *testing.T) {
				s := openStoreWithTS(t)
				var entries []sm.Entry
				for i, cmd := range cmds {
					entries = append(entries, sm.Entry{
						Index: uint64(i + 1), Cmd: protocol.AppendTSMetricCap(cmd, 5, side.marked),
					})
				}
				applyExtEntries(t, s, entries)

				lookup := func(query any) any {
					t.Helper()
					got, err := s.Lookup(context.Background(), query)
					if err != nil {
						t.Fatalf("Lookup(%T): %v", query, err)
					}
					return got
				}
				points, ok := lookup(service.TSQueryRequest{
					Metric: "m", Start: at, End: at, PreviousKeys: !side.marked,
				}).([]timeseries.DataPoint)
				if !ok || len(points) != side.count {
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
				if !ok || len(rich.Points) != side.count {
					t.Errorf("rich query = %+v, want %d points", rich, side.count)
				}
			})
		}
	}
}

// TestPebbleStateMachine_TSWrite_RefusesTooLongKey: a point key over the limit
// is a refusal that stages nothing, and the next entry of the update applies.
func TestPebbleStateMachine_TSWrite_RefusesTooLongKey(t *testing.T) {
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
			s := openStoreWithTS(t)
			results := applyExtEntries(t, s, []sm.Entry{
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
				got, err := s.Lookup(context.Background(), service.TSQueryRequest{Metric: metric, Start: at, End: at})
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
