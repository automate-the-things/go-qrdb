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

package timeseries

import (
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// A metric name may contain ':', which is also the separator between the
// name and the timestamp in a point key. The keys of "cpu:user" therefore
// lie inside a wide time range of "cpu". These tests write both and require
// every scan of one to leave the other alone.

// largestTime is the largest time a point key can hold.
var largestTime = time.Unix(0, math.MaxInt64)

// storedValues returns the value of every stored point whose metric is
// metric, in time order, read from the keys directly and not through a scan
// under test.
func storedValues(t *testing.T, s *Storage, metric string) []float64 {
	t.Helper()
	iter := s.stg.NewIterator(nil)
	defer func() { _ = iter.Close() }()
	var out []float64
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		key := string(iter.Key())
		if len(key) < len(KeyPrefixPoints) || key[:len(KeyPrefixPoints)] != KeyPrefixPoints || key == string(layoutRecordKey) {
			continue
		}
		dp, err := decodeDataPoint(iter.Value())
		if err != nil {
			t.Fatalf("decode stored point: %v", err)
		}
		if dp.Metric == metric {
			out = append(out, dp.Value)
		}
	}
	if err := iter.Error(); err != nil {
		t.Fatalf("scan stored points: %v", err)
	}
	return out
}

func requireStored(t *testing.T, s *Storage, metric string, want ...float64) {
	t.Helper()
	if got := storedValues(t, s, metric); !slices.Equal(got, want) {
		t.Fatalf("stored points of %q = %v, want %v", metric, got, want)
	}
}

// writeSeries writes one point per value, one second apart from at.
func writeSeries(t *testing.T, s *Storage, metric string, at time.Time, tags map[string]string, values ...float64) {
	t.Helper()
	for i, v := range values {
		if err := write(t, s, metric, v, at.Add(time.Duration(i)*time.Second), tags); err != nil {
			t.Fatalf("write %q: %v", metric, err)
		}
	}
}

func pointValues(points []DataPoint) []float64 {
	out := make([]float64, 0, len(points))
	for _, p := range points {
		out = append(out, p.Value)
	}
	return out
}

func TestStorage_DeleteSeries_KeepsMetricWithLongerName(t *testing.T) {
	at := ts(2026, 1, 1, 0, 0, 0)
	tags := map[string]string{"host": "a"}
	for _, tc := range []struct {
		name string
		tags map[string]string
	}{
		{name: "no tag filter"},
		{name: "tag filter", tags: tags},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStorage(t)
			writeSeries(t, s, "disk", at, tags, 1, 2)
			writeSeries(t, s, "disk:0", at, tags, 10, 20)

			if err := deleteSeries(t, s, &DeleteRequest{Metric: "disk", Tags: tc.tags}); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			requireStored(t, s, "disk")
			requireStored(t, s, "disk:0", 10, 20)
		})
	}
}

func TestStorage_Query_SkipsMetricWithLongerName(t *testing.T) {
	s := newStorage(t)
	at := ts(2026, 1, 1, 0, 0, 0)
	writeSeries(t, s, "cpu", at, nil, 1, 2, 3)
	writeSeries(t, s, "cpu:user", at, nil, 10, 20, 30)
	// "cpu:\x10" sorts before the points of "cpu", so an ascending limit
	// meets its points first.
	writeSeries(t, s, "cpu:\x10", at, nil, 40, 50)

	for _, tc := range []struct {
		name string
		opts []TSQueryOption
		want []float64
	}{
		{name: "whole range", want: []float64{1, 2, 3}},
		{name: "limit", opts: []TSQueryOption{WithTSLimit(2)}, want: []float64{1, 2}},
		{name: "descending", opts: []TSQueryOption{WithDescending()}, want: []float64{3, 2, 1}},
		{name: "descending limit", opts: []TSQueryOption{WithDescending(), WithTSLimit(2)}, want: []float64{3, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.Query("cpu", time.Unix(0, 0), largestTime, tc.opts...)
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			if v := pointValues(got); !slices.Equal(v, tc.want) {
				t.Fatalf("Query = %v, want %v", v, tc.want)
			}
		})
	}
}

func TestStorage_QueryRich_SkipsMetricWithLongerName(t *testing.T) {
	s := newStorage(t)
	at := ts(2026, 1, 1, 0, 0, 0)
	writeSeries(t, s, "cpu", at, nil, 1, 2, 3)
	writeSeries(t, s, "cpu:user", at, nil, 10, 20, 30)
	writeSeries(t, s, "cpu:\x10", at, nil, 40, 50)

	raw, err := s.QueryRich(&QueryRequest{
		Metric: "cpu", StartTime: time.Unix(0, 0), EndTime: largestTime, Limit: 2,
	})
	if err != nil {
		t.Fatalf("QueryRich: %v", err)
	}
	var values []float64
	for _, p := range raw.Points {
		values = append(values, p.Value)
	}
	if !slices.Equal(values, []float64{1, 2}) {
		t.Fatalf("QueryRich with limit 2 = %v, want [1 2]", values)
	}

	sum, err := s.QueryRich(&QueryRequest{
		Metric: "cpu", StartTime: time.Unix(0, 0), EndTime: largestTime, Aggregation: AggSum,
	})
	if err != nil {
		t.Fatalf("QueryRich sum: %v", err)
	}
	if sum.AggregatedValue == nil || *sum.AggregatedValue != 6 {
		t.Fatalf("QueryRich sum = %v, want 6", sum.AggregatedValue)
	}
}

func TestStorage_Aggregate_SkipsMetricWithLongerName(t *testing.T) {
	s := newStorage(t)
	at := ts(2026, 1, 1, 0, 0, 0)
	writeSeries(t, s, "cpu", at, nil, 1, 2, 3)
	writeSeries(t, s, "cpu:user", at, nil, 10, 20, 30)

	got, err := s.Aggregate("cpu", time.Unix(0, 0), largestTime, AggSum, 0)
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	if len(got) != 1 || got[0].Value != 6 || got[0].Count != 3 {
		t.Fatalf("Aggregate = %+v, want one bucket with sum 6 of 3 points", got)
	}
}

func TestStorage_ApplyRetention_KeepsMetricWithLongerName(t *testing.T) {
	at := ts(2026, 1, 1, 0, 0, 0)
	for _, tc := range []struct {
		name   string
		other  string
		cutoff time.Time
	}{
		// 0x10 sorts below the first timestamp byte of any present date, so
		// an ordinary cutoff reaches this name.
		{name: "control byte after the separator", other: "cpu:\x10", cutoff: at.Add(time.Hour)},
		{name: "printable name with a far cutoff", other: "cpu:user", cutoff: largestTime},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStorage(t)
			writeSeries(t, s, "cpu", at, nil, 1, 2)
			writeSeries(t, s, tc.other, at, nil, 10, 20)

			if err := applyRetention(t, s, "cpu", tc.cutoff); err != nil {
				t.Fatalf("ApplyRetention: %v", err)
			}
			requireStored(t, s, "cpu")
			requireStored(t, s, tc.other, 10, 20)
		})
	}
}

// TestStorage_ApplyRetention_BoundCountsOwnPoints puts a full bound's worth
// of another metric's points ahead of the swept metric's own: were they
// counted, every sweep would stop before it reached an expired point.
func TestStorage_ApplyRetention_BoundCountsOwnPoints(t *testing.T) {
	s := newStorage(t)
	at := ts(2026, 1, 1, 0, 0, 0)
	points := make([]DataPoint, MaxRetentionDeletesPerApply)
	for i := range points {
		points[i] = DataPoint{Metric: "cpu:\x10", Value: 1, Timestamp: at.Add(time.Duration(i))}
	}
	if err := writeBatch(t, s, points); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	writeSeries(t, s, "cpu", at, nil, 1, 2)

	if err := applyRetention(t, s, "cpu", at.Add(time.Hour)); err != nil {
		t.Fatalf("ApplyRetention: %v", err)
	}
	requireStored(t, s, "cpu")
	if got := len(storedValues(t, s, "cpu:\x10")); got != MaxRetentionDeletesPerApply {
		t.Fatalf("other metric holds %d points, want %d", got, MaxRetentionDeletesPerApply)
	}
}

// TestStorage_Legacy_KeepsTheOldRules pins what a state machine asks for when
// a command carries no compound-keys marker: exactly what a member from
// before the marker does with it, so that both hold the same points.
func TestStorage_Legacy_KeepsTheOldRules(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		at := time.Now()
		beyond := at.AddDate(102, 0, 0)
		s := SelectKeys(newStorage(t), false)
		writeSeries(t, s, "disk", at, nil, 1)
		writeSeries(t, s, "disk", beyond, nil, 2)
		writeSeries(t, s, "disk:0", at, nil, 10)
		writeSeries(t, s, "cpu", at, nil, 3)
		writeSeries(t, s, "cpu:user", at, nil, 30)

		b := s.stg.Batch()
		defer func() { _ = b.Close() }()
		if err := s.DeleteSeries(b, &DeleteRequest{Metric: "disk"}); err != nil {
			t.Fatalf("DeleteSeries: %v", err)
		}
		if err := s.ApplyRetention(b, "cpu", largestTime); err != nil {
			t.Fatalf("ApplyRetention: %v", err)
		}
		if err := b.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		requireStored(t, s, "disk", 2)
		requireStored(t, s, "disk:0")
		requireStored(t, s, "cpu")
		requireStored(t, s, "cpu:user")
	})
}

// TestStorage_DeleteSeries_SamePointsAtEveryClock applies one delete with no
// end at two clock times five years apart, as two replicas, or one replica
// and its log replay, may. The far point lies between the two "now + 100
// years" bounds.
func TestStorage_DeleteSeries_SamePointsAtEveryClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		far := time.Now().AddDate(102, 0, 0)
		var left [2][]float64
		for i := range left {
			s := newStorage(t)
			writeSeries(t, s, "disk", ts(2026, 1, 1, 0, 0, 0), nil, 1)
			writeSeries(t, s, "disk", far, nil, 2)
			writeSeries(t, s, "disk", largestTime, nil, 3)
			if err := deleteSeries(t, s, &DeleteRequest{Metric: "disk"}); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			left[i] = storedValues(t, s, "disk")
			time.Sleep(5 * 365 * 24 * time.Hour)
		}
		if !slices.Equal(left[0], left[1]) {
			t.Fatalf("points left by the same delete: %v at the first clock, %v at the second", left[0], left[1])
		}
		if len(left[0]) != 0 {
			t.Fatalf("a delete of the whole series left %v", left[0])
		}
	})
}
