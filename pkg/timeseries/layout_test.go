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

package timeseries

import (
	"bytes"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// smallestTime is the smallest time a point key can hold.
var smallestTime = time.Unix(0, math.MinInt64)

// The two tag sets of collidingTags have one key in the previous release's
// layout, which joins tags as "key:value;".
var collidingTags = [2]map[string]string{
	{"a": "1;b:2"},
	{"a": "1", "b": "2"},
}

// storedKeys returns every key of s under prefix.
func storedKeys(t *testing.T, s *Storage, prefix string) []string {
	t.Helper()
	iter := s.stg.NewIterator(nil)
	defer func() { _ = iter.Close() }()
	var out []string
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		if key := string(iter.Key()); strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	if err := iter.Error(); err != nil {
		t.Fatalf("scan keys: %v", err)
	}
	return out
}

// TestCompoundPointKey_Bytes pins the stored form. A change of these bytes
// makes every stored point unreadable.
func TestCompoundPointKey_Bytes(t *testing.T) {
	got := compoundPointKey("m:\x00x", time.Unix(0, 2), map[string]string{"b": "2;", "a": "1"})
	want := "ts:" + "m:\x00\xFFx\x00\x00" + "\x80\x00\x00\x00\x00\x00\x00\x02" +
		"a\x00\x00" + "1\x00\x00" + "b\x00\x00" + "2;\x00\x00"
	if string(got) != want {
		t.Fatalf("point key = %q, want %q", got, want)
	}
	if got, want := string(tagIndexKey("a:b", "c", false)), "idx:tag:a:b\x00\x00c\x00\x00"; got != want {
		t.Fatalf("tag index key = %q, want %q", got, want)
	}
}

// TestStoredPoint_StaysUnderItsDatabasePrefix is what a database drop relies
// on: it deletes the points under KeyPrefixPoints + "<tenant>/<db>/".
func TestStoredPoint_StaysUnderItsDatabasePrefix(t *testing.T) {
	s := newStorage(t)
	for _, metric := range []string{"acme/reports/disk:0", "acme/reports/a;\x00b", "acme/other/disk"} {
		if err := write(t, s, metric, 1, time.Unix(0, 1), collidingTags[0]); err != nil {
			t.Fatalf("write %q: %v", metric, err)
		}
	}
	if got := storedKeys(t, s, KeyPrefixPoints+"acme/reports/"); len(got) != 2 {
		t.Fatalf("keys of the database = %q, want its two points", got)
	}
}

func TestCompoundPointKey_OrdersByTime(t *testing.T) {
	times := []time.Time{
		smallestTime, time.Unix(-1, 0), time.Unix(0, -1), time.Unix(0, 0), time.Unix(0, 1),
		time.Unix(1_700_000_000, 0), largestTime,
	}
	for i := 1; i < len(times); i++ {
		a, b := compoundPointKey("m", times[i-1], nil), compoundPointKey("m", times[i], nil)
		if bytes.Compare(a, b) >= 0 {
			t.Errorf("key of %v does not sort before key of %v", times[i-1], times[i])
		}
	}
}

func TestStorage_CollidingTagSets_StayApart(t *testing.T) {
	at := ts(2026, 1, 1, 0, 0, 0)
	if a, b := buildDataPointKey("m", at, collidingTags[0]), buildDataPointKey("m", at, collidingTags[1]); !bytes.Equal(a, b) {
		t.Fatalf("the pair no longer collides in the previous layout: %q and %q", a, b)
	}

	writers := map[string]func(t *testing.T, s *Storage, points []DataPoint) error{
		"Write": func(t *testing.T, s *Storage, points []DataPoint) error {
			for _, p := range points {
				if err := write(t, s, p.Metric, p.Value, p.Timestamp, p.Tags); err != nil {
					return err
				}
			}
			return nil
		},
		"WritePoint": func(t *testing.T, s *Storage, points []DataPoint) error {
			for i := range points {
				if err := writePoint(t, s, &points[i]); err != nil {
					return err
				}
			}
			return nil
		},
		"WriteBatch": writeBatch,
	}
	for name, writeAll := range writers {
		t.Run(name, func(t *testing.T) {
			s := newStorage(t)
			if err := writeAll(t, s, []DataPoint{
				{Metric: "m", Value: 1, Timestamp: at, Tags: collidingTags[0]},
				{Metric: "m", Value: 2, Timestamp: at, Tags: collidingTags[1]},
			}); err != nil {
				t.Fatalf("write: %v", err)
			}

			for i, tags := range collidingTags {
				want := []float64{float64(i + 1)}
				got, err := s.Query("m", at, at, WithTags(tags))
				if err != nil {
					t.Fatalf("Query: %v", err)
				}
				if v := pointValues(got); !slices.Equal(v, want) {
					t.Errorf("Query with %v = %v, want %v", tags, v, want)
				}
				rich, err := s.QueryRich(&QueryRequest{Metric: "m", StartTime: at, EndTime: at, Tags: tags})
				if err != nil {
					t.Fatalf("QueryRich: %v", err)
				}
				if len(rich.Points) != 1 || rich.Points[0].Value != want[0] {
					t.Errorf("QueryRich with %v = %+v, want value %v", tags, rich.Points, want)
				}
			}
			agg, err := s.Aggregate("m", at, at, AggSum, 0)
			if err != nil {
				t.Fatalf("Aggregate: %v", err)
			}
			if len(agg) != 1 || agg[0].Value != 3 || agg[0].Count != 2 {
				t.Errorf("Aggregate = %+v, want the sum 3 of 2 points", agg)
			}

			if err := deleteSeries(t, s, &DeleteRequest{Metric: "m", Tags: collidingTags[0]}); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			requireStored(t, s, "m", 2)
			if err := applyRetention(t, s, "m", at.Add(1)); err != nil {
				t.Fatalf("ApplyRetention: %v", err)
			}
			requireStored(t, s, "m")
		})
	}
}

func TestStorage_SeparatorsAreOrdinaryCharacters(t *testing.T) {
	at := ts(2026, 1, 1, 0, 0, 0)
	metrics := []string{"a", "a:", "a:b", "a;", "a;b:c", ":", ";", "a\x00", "a\x00:b", "a\x00\xFF"}
	tags := map[string]string{"k:1;": "v:2;", ":": ";", "": "", "z\x00": "\x00"}

	for i, metric := range metrics {
		t.Run(metric, func(t *testing.T) {
			s := newStorage(t)
			for j, m := range metrics {
				if err := write(t, s, m, float64(j), at, tags); err != nil {
					t.Fatalf("write %q: %v", m, err)
				}
			}
			got, err := s.Query(metric, smallestTime, largestTime, WithTags(tags))
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			if v := pointValues(got); !slices.Equal(v, []float64{float64(i)}) {
				t.Fatalf("Query = %v, want [%d]", v, i)
			}
			if i%2 == 0 {
				err = deleteSeries(t, s, &DeleteRequest{Metric: metric})
			} else {
				err = applyRetention(t, s, metric, largestTime)
			}
			if err != nil {
				t.Fatalf("remove %q: %v", metric, err)
			}
			for j, m := range metrics {
				if j == i {
					requireStored(t, s, m)
				} else {
					requireStored(t, s, m, float64(j))
				}
			}
		})
	}
}

func TestStorage_TagIndex_PairsStayApart(t *testing.T) {
	s := newStorage(t)
	at := ts(2026, 1, 1, 0, 0, 0)
	for _, tags := range []map[string]string{{"a:b": "c"}, {"a": "b:c"}} {
		if err := write(t, s, "m", 1, at, tags); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	want := []string{"idx:tag:a\x00\x00b:c\x00\x00", "idx:tag:a:b\x00\x00c\x00\x00"}
	if got := storedKeys(t, s, KeyPrefixTagIndex); !slices.Equal(got, want) {
		t.Fatalf("tag index keys = %q, want %q", got, want)
	}
}

func TestStorage_TimesAtBothEnds(t *testing.T) {
	s := newStorage(t)
	for i, at := range []time.Time{smallestTime, time.Unix(-1, 0), time.Unix(0, 0), largestTime} {
		if err := write(t, s, "m", float64(i), at, nil); err != nil {
			t.Fatalf("write: %v", err)
		}
	}

	got, err := s.Query("m", time.Unix(-1<<40, 0), time.Unix(1<<40, 0))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if v := pointValues(got); !slices.Equal(v, []float64{0, 1, 2, 3}) {
		t.Fatalf("Query past both ends = %v, want every point in time order", v)
	}
	got, err = s.Query("m", smallestTime, time.Unix(0, -1))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if v := pointValues(got); !slices.Equal(v, []float64{0, 1}) {
		t.Fatalf("Query before 1970 = %v, want [0 1]", v)
	}

	if err := applyRetention(t, s, "m", time.Unix(0, 0)); err != nil {
		t.Fatalf("ApplyRetention: %v", err)
	}
	requireStored(t, s, "m", 2, 3)
	if err := deleteSeries(t, s, &DeleteRequest{Metric: "m"}); err != nil {
		t.Fatalf("DeleteSeries: %v", err)
	}
	requireStored(t, s, "m")
}

// TestStorage_RangeOutsideThePointTimes: no point has a time before the
// smallest or after the largest timestamp, so a range that lies there whole
// selects none, not the point at that end.
func TestStorage_RangeOutsideThePointTimes(t *testing.T) {
	var none time.Time
	early, late := time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		start, end time.Time
	}{
		{name: "before", start: early, end: early.Add(time.Hour)},
		{name: "just before", start: early, end: smallestTime.Add(-1)},
		{name: "after", start: late, end: late.Add(time.Hour)},
		{name: "just after", start: largestTime.Add(1), end: late},
		{name: "before, no start", start: none, end: early},
		{name: "after, no end", start: late, end: none},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStorage(t)
			for i, at := range []time.Time{smallestTime, largestTime} {
				if err := write(t, s, "m", float64(i), at, nil); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
			if err := deleteSeries(t, s, &DeleteRequest{Metric: "m", StartTime: tc.start, EndTime: tc.end}); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			requireStored(t, s, "m", 0, 1)
			if tc.start.IsZero() || tc.end.IsZero() {
				return // a read names both bounds
			}
			got, err := s.Query("m", tc.start, tc.end)
			if err != nil || len(got) != 0 {
				t.Errorf("Query = %+v, %v, want no point", got, err)
			}
			rich, err := s.QueryRich(&QueryRequest{Metric: "m", StartTime: tc.start, EndTime: tc.end})
			if err != nil || len(rich.Points) != 0 {
				t.Errorf("QueryRich = %+v, %v, want no point", rich, err)
			}
			agg, err := s.Aggregate("m", tc.start, tc.end, AggCount, 0)
			if err != nil || len(agg) != 0 {
				t.Errorf("Aggregate = %+v, %v, want no bucket", agg, err)
			}
		})
	}
}

// TestStorage_BucketsAround1970: every bucket is one interval wide and starts
// at a multiple of it, so times on the two sides of 1970 never share one. A
// bucket that would start before the smallest timestamp starts there.
func TestStorage_BucketsAround1970(t *testing.T) {
	s := newStorage(t)
	for _, at := range []time.Time{
		smallestTime, time.Unix(0, -11), time.Unix(0, -10), time.Unix(0, -1), time.Unix(0, 0), time.Unix(0, 1), time.Unix(0, 10),
	} {
		if err := write(t, s, "m", 1, at, nil); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	starts := []int64{math.MinInt64, -20, -10, 0, 10}
	sums := []float64{1, 1, 2, 2, 1}

	agg, err := s.Aggregate("m", smallestTime, largestTime, AggSum, 10)
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	var gotStarts []int64
	var gotSums []float64
	for _, b := range agg {
		gotStarts, gotSums = append(gotStarts, b.Timestamp.UnixNano()), append(gotSums, b.Value)
	}
	if !slices.Equal(gotStarts, starts) || !slices.Equal(gotSums, sums) {
		t.Errorf("Aggregate = %v at %v ns, want %v at %v ns", gotSums, gotStarts, sums, starts)
	}

	rich, err := s.QueryRich(&QueryRequest{
		Metric: "m", StartTime: smallestTime, EndTime: largestTime, Aggregation: AggSum, Interval: 10,
	})
	if err != nil {
		t.Fatalf("QueryRich: %v", err)
	}
	gotStarts, gotSums = nil, nil
	for _, p := range rich.Points {
		gotStarts, gotSums = append(gotStarts, p.Timestamp.UnixNano()), append(gotSums, p.Value)
	}
	if !slices.Equal(gotStarts, starts) || !slices.Equal(gotSums, sums) {
		t.Errorf("QueryRich = %v at %v ns, want %v at %v ns", gotSums, gotStarts, sums, starts)
	}
}

// tagsForKeyLen returns tags that make the key of a point of metric "m"
// exactly n bytes long.
func tagsForKeyLen(t *testing.T, n int) map[string]string {
	t.Helper()
	empty := len(compoundPointKey("m", time.Unix(0, 0), map[string]string{"k": ""}))
	tags := map[string]string{"k": strings.Repeat("v", n-empty)}
	if got := len(compoundPointKey("m", time.Unix(0, 0), tags)); got != n {
		t.Fatalf("key is %d bytes long, want %d", got, n)
	}
	return tags
}

func TestStorage_Write_RefusesTooLongKey(t *testing.T) {
	at := ts(2026, 1, 1, 0, 0, 0)
	fits := tagsForKeyLen(t, protocol.MaxClientKeyLength)
	tooLong := tagsForKeyLen(t, protocol.MaxClientKeyLength+1)

	s := newStorage(t)
	if err := write(t, s, "m", 1, at, fits); err != nil {
		t.Fatalf("write with the longest key: %v", err)
	}
	requireStored(t, s, "m", 1)

	for name, stage := range map[string]func(s *Storage, b storage.Batch) error{
		"Write": func(s *Storage, b storage.Batch) error {
			return s.Write(b, "m", 2, at, tooLong)
		},
		"WritePoint": func(s *Storage, b storage.Batch) error {
			return s.WritePoint(b, &DataPoint{Metric: "m", Value: 2, Timestamp: at, Tags: tooLong})
		},
		"WriteBatch": func(s *Storage, b storage.Batch) error {
			return s.WriteBatch(b, []DataPoint{
				{Metric: "m", Value: 2, Timestamp: at},
				{Metric: "m", Value: 3, Timestamp: at, Tags: tooLong},
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStorage(t)
			b := s.stg.Batch()
			defer func() { _ = b.Close() }()
			err := stage(s, b)
			var refused *protocol.KeyTooLongError
			if !errors.As(err, &refused) {
				t.Fatalf("error = %v, want *protocol.KeyTooLongError", err)
			}
			if err := b.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if keys := storedKeys(t, s, ""); len(keys) != 0 {
				t.Fatalf("a refused write staged %d keys", len(keys))
			}
		})
	}
}

// TestSelectKeys_UntilTheFirstCompoundCommand follows one store through the
// gate: the previous keys while no command used the compound ones, and the
// compound keys for every command and read after the first that did.
func TestSelectKeys_UntilTheFirstCompoundCommand(t *testing.T) {
	at := ts(2026, 1, 1, 0, 0, 0)
	tags := map[string]string{"host": "a"}
	query := func(t *testing.T, s *Storage) []float64 {
		t.Helper()
		got, err := s.Query("cpu", time.Unix(0, 0), at.Add(time.Hour))
		if err != nil {
			t.Fatalf("Query: %v", err)
		}
		return pointValues(got)
	}

	for name, first := range map[string]func(t *testing.T, s *Storage) error{
		"Write": func(t *testing.T, s *Storage) error {
			return write(t, s, "other", 1, at, nil)
		},
		"WriteBatch": func(t *testing.T, s *Storage) error {
			return writeBatch(t, s, []DataPoint{{Metric: "other", Value: 1, Timestamp: at}})
		},
		"DeleteSeries": func(t *testing.T, s *Storage) error {
			return deleteSeries(t, s, &DeleteRequest{Metric: "other"})
		},
		"ApplyRetention": func(t *testing.T, s *Storage) error {
			return applyRetention(t, s, "other", at)
		},
	} {
		t.Run(name, func(t *testing.T) {
			compound := newStorage(t)
			previous := SelectKeys(compound, false)

			if err := write(t, previous, "cpu", 1, at, tags); err != nil {
				t.Fatalf("write: %v", err)
			}
			oldKeys := []string{string(buildDataPointKey("cpu", at, tags))}
			if got := storedKeys(t, compound, KeyPrefixPoints); !slices.Equal(got, oldKeys) {
				t.Fatalf("keys before the change = %q, want %q", got, oldKeys)
			}
			if got := storedKeys(t, compound, KeyPrefixTagIndex); !slices.Equal(got, []string{"idx:tag:host:a"}) {
				t.Fatalf("tag index before the change = %q", got)
			}
			if got := query(t, previous); !slices.Equal(got, []float64{1}) {
				t.Fatalf("Query before the change = %v, want [1]", got)
			}

			if err := first(t, compound); err != nil {
				t.Fatalf("first compound command: %v", err)
			}

			// A command proposed before the change and ordered after it.
			if err := write(t, previous, "cpu", 2, at.Add(time.Second), tags); err != nil {
				t.Fatalf("write: %v", err)
			}
			for _, s := range []*Storage{previous, compound, previous.View(compound.stg)} {
				if got := query(t, s); !slices.Equal(got, []float64{2}) {
					t.Fatalf("Query after the change = %v, want [2]", got)
				}
			}
			// The old point is neither returned nor removed.
			if err := deleteSeries(t, previous, &DeleteRequest{Metric: "cpu"}); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			if err := applyRetention(t, previous, "cpu", largestTime); err != nil {
				t.Fatalf("ApplyRetention: %v", err)
			}
			requireStored(t, compound, "cpu", 1)
		})
	}
}

// TestSelectKeys_LateDeleteBeginsAt1970: a delete proposed without the marker
// and without a start asked for the points since 1970. Ordered after the
// change to the compound keys it still removes no earlier one, and the metric
// stays listed for it.
func TestSelectKeys_LateDeleteBeginsAt1970(t *testing.T) {
	s := newStorage(t)
	writeSeries(t, s, "cpu", time.Unix(-1, 0), nil, 1, 2, 3)
	if err := deleteSeries(t, SelectKeys(s, false), &DeleteRequest{Metric: "cpu"}); err != nil {
		t.Fatalf("DeleteSeries: %v", err)
	}
	requireStored(t, s, "cpu", 1)
	if got := storedKeys(t, s, KeyPrefixMetricIndex); !slices.Equal(got, []string{KeyPrefixMetricIndex + "cpu"}) {
		t.Fatalf("metric index = %q, want the metric", got)
	}

	// The same delete with bounds that name every time removes both.
	if err := deleteSeries(t, s, &DeleteRequest{Metric: "cpu", StartTime: time.Unix(0, math.MinInt64), EndTime: time.Unix(0, math.MaxInt64)}); err != nil {
		t.Fatalf("DeleteSeries: %v", err)
	}
	requireStored(t, s, "cpu")
	if got := storedKeys(t, s, KeyPrefixMetricIndex); len(got) != 0 {
		t.Fatalf("metric index = %q, want none", got)
	}
}

// TestStorage_ApplyRetention_AtTheLastTime: a point can have the largest
// timestamp, and only a cutoff past that one expires it, in either keys.
func TestStorage_ApplyRetention_AtTheLastTime(t *testing.T) {
	for name, compound := range map[string]bool{"compound": true, "previous": false} {
		t.Run(name, func(t *testing.T) {
			s := SelectKeys(newStorage(t), compound)
			for v, at := range []time.Time{time.Unix(0, 1), largestTime.Add(-1), largestTime} {
				if err := write(t, s, "m", float64(v), at, nil); err != nil {
					t.Fatalf("write at %v: %v", at, err)
				}
			}
			if err := applyRetention(t, s, "m", largestTime); err != nil {
				t.Fatalf("ApplyRetention at the last time: %v", err)
			}
			requireStored(t, s, "m", 2)
			if err := applyRetention(t, s, "m", largestTime.Add(1)); err != nil {
				t.Fatalf("ApplyRetention past the last time: %v", err)
			}
			requireStored(t, s, "m")
		})
	}
}

// TestKeyLayoutRecord_IsReserved: the record lies in the namespace the state
// machines keep from clients, outside every key a point or an index has.
func TestKeyLayoutRecord_IsReserved(t *testing.T) {
	s := newStorage(t)
	if err := write(t, s, "m", 1, time.Unix(0, 1), nil); err != nil {
		t.Fatalf("write: %v", err)
	}
	if keyLayoutRecord[0] != 0 || !IsLayoutRecord([]byte(keyLayoutRecord)) || IsLayoutRecord([]byte("ts:")) {
		t.Fatalf("keyLayoutRecord = %q, want one reserved key", keyLayoutRecord)
	}
	if got := storedKeys(t, s, keyLayoutRecord); len(got) != 1 {
		t.Errorf("records after the first write = %q, want one", got)
	}
	if got := storedKeys(t, s, KeyPrefixPoints); len(got) != 1 {
		t.Errorf("keys under %q = %q, want the point alone", KeyPrefixPoints, got)
	}
}

// TestSelectKeys_PreviousReads covers each read of the previous keys, with a
// metric whose name continues the one asked for.
func TestSelectKeys_PreviousReads(t *testing.T) {
	at := ts(2026, 1, 1, 0, 0, 0)
	s := SelectKeys(newStorage(t), false)
	points := []DataPoint{
		{Metric: "cpu", Value: 1, Timestamp: at},
		{Metric: "cpu", Value: 2, Timestamp: at.Add(time.Second)},
		{Metric: "cpu:\x10", Value: 10, Timestamp: at},
	}
	if err := writeBatch(t, s, points); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	end := at.Add(time.Hour)
	got, err := s.Query("cpu", time.Unix(0, 0), end)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if v := pointValues(got); !slices.Equal(v, []float64{1, 2}) {
		t.Errorf("Query = %v, want [1 2]", v)
	}
	agg, err := s.Aggregate("cpu", time.Unix(0, 0), end, AggSum, 0)
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	if len(agg) != 1 || agg[0].Value != 3 {
		t.Errorf("Aggregate = %+v, want the sum 3", agg)
	}
	rich, err := s.QueryRich(&QueryRequest{Metric: "cpu", StartTime: time.Unix(0, 0), EndTime: end})
	if err != nil {
		t.Fatalf("QueryRich: %v", err)
	}
	if len(rich.Points) != 2 {
		t.Errorf("QueryRich = %+v, want 2 points", rich.Points)
	}
}

// TestStorage_PreviousPointInACompoundRange: a point stored before the change
// stays in the store, and its key can lie in the compound range of a metric
// its own name, or its name and its time, begins with. No query of that metric
// returns it, and no delete or retention of that metric removes it.
func TestStorage_PreviousPointInACompoundRange(t *testing.T) {
	at := ts(2026, 1, 1, 0, 0, 0)
	inRange := string(timestampMember(at.UnixNano()))
	for name, tc := range map[string]struct {
		metric string
		old    DataPoint
	}{
		"name goes on with a time and more": {
			metric: "disk:0", old: DataPoint{Metric: "disk:0\x00\x00" + inRange + "x", Value: 7, Timestamp: at},
		},
		"name goes on with a time": {
			metric: "disk:0", old: DataPoint{Metric: "disk:0\x00\x00" + inRange, Value: 7, Timestamp: at},
		},
		"name goes on with a time and zero bytes": {
			metric: "disk:0", old: DataPoint{Metric: "disk:0\x00\x00" + inRange + "a\x00\x00b\x00\x00", Value: 7, Timestamp: at,
				Tags: map[string]string{"host": "a"}},
		},
		"name ends with the end of the shorter": {
			metric: "disk:0", old: DataPoint{Metric: "disk:0\x00\x00", Value: 7, Timestamp: at},
		},
		"time begins with the end of the shorter": {
			metric: "disk:", old: DataPoint{Metric: "disk", Value: 7, Timestamp: time.Unix(0, 5)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStorage(t)
			if err := writeBatch(t, SelectKeys(s, false), []DataPoint{tc.old}); err != nil {
				t.Fatalf("write in the previous keys: %v", err)
			}
			oldKey := buildDataPointKey(tc.old.Metric, tc.old.Timestamp, tc.old.Tags)
			keys := compoundPointRange(tc.metric, math.MinInt64, math.MaxInt64)
			if bytes.Compare(oldKey, keys.lower) < 0 || bytes.Compare(oldKey, keys.upper) >= 0 {
				t.Fatalf("the key %q is no longer in the range of %q; the test shows nothing", oldKey, tc.metric)
			}
			requireOldPoint := func(after string) {
				t.Helper()
				if !slices.Contains(storedKeys(t, s, KeyPrefixPoints), string(oldKey)) {
					t.Fatalf("%s of %q removed the point of %q", after, tc.metric, tc.old.Metric)
				}
			}
			points := []DataPoint{
				{Metric: tc.metric, Value: 1, Timestamp: at},
				{Metric: tc.metric, Value: 2, Timestamp: at, Tags: map[string]string{"host": "a", "z": ""}},
			}
			if err := writeBatch(t, s, points); err != nil {
				t.Fatalf("write: %v", err)
			}

			got, err := s.Query(tc.metric, smallestTime, largestTime)
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			if v := pointValues(got); !slices.Equal(v, []float64{1, 2}) {
				t.Errorf("Query = %v, want [1 2]", v)
			}
			agg, err := s.Aggregate(tc.metric, smallestTime, largestTime, AggSum, 0)
			if err != nil {
				t.Fatalf("Aggregate: %v", err)
			}
			if len(agg) != 1 || agg[0].Value != 3 {
				t.Errorf("Aggregate = %+v, want the sum 3", agg)
			}
			rich, err := s.QueryRich(&QueryRequest{Metric: tc.metric, StartTime: smallestTime, EndTime: largestTime})
			if err != nil {
				t.Fatalf("QueryRich: %v", err)
			}
			if len(rich.Points) != 2 {
				t.Errorf("QueryRich = %+v, want 2 points", rich.Points)
			}

			if err := applyRetention(t, s, tc.metric, largestTime); err != nil {
				t.Fatalf("ApplyRetention: %v", err)
			}
			requireStored(t, s, tc.metric)
			requireOldPoint("retention")

			if err := writeBatch(t, s, points); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := deleteSeries(t, s, &DeleteRequest{Metric: tc.metric, Tags: map[string]string{"host": "a"}}); err != nil {
				t.Fatalf("DeleteSeries with a tag: %v", err)
			}
			requireStored(t, s, tc.metric, 1)
			requireOldPoint("a delete with a tag")
			if err := deleteSeries(t, s, &DeleteRequest{Metric: tc.metric}); err != nil {
				t.Fatalf("DeleteSeries: %v", err)
			}
			requireStored(t, s, tc.metric)
			requireOldPoint("a delete")
		})
	}
}

// failingLayoutReader fails the read of the layout record.
type failingLayoutReader struct {
	storage.Reader
	err error
}

func (r failingLayoutReader) Get([]byte) ([]byte, error) { return nil, r.err }

// TestSelectKeys_ReadErrorIsNotAChoice: a store that cannot say which keys it
// uses answers with the failure, not with the points of a guessed layout.
func TestSelectKeys_ReadErrorIsNotAChoice(t *testing.T) {
	s := newStorage(t)
	failure := errors.New("disk failure")
	view := SelectKeys(s, false).View(failingLayoutReader{Reader: s.stg, err: failure})
	at := time.Unix(0, 0)

	_, queryErr := view.Query("cpu", at, at)
	_, aggErr := view.Aggregate("cpu", at, at, AggSum, 0)
	_, richErr := view.QueryRich(&QueryRequest{Metric: "cpu", StartTime: at, EndTime: at.Add(1)})
	for name, err := range map[string]error{"Query": queryErr, "Aggregate": aggErr, "QueryRich": richErr} {
		var readErr *ReadError
		if !errors.As(err, &readErr) || !errors.Is(err, failure) {
			t.Errorf("%s error = %v, want a *ReadError around %v", name, err, failure)
		}
	}
}

// failingBatch fails every Get when getErr is set, and the Set that comes
// after `sets` successful ones.
type failingBatch struct {
	storage.Batch
	getErr, setErr error
	sets           int
}

func (b *failingBatch) Get(key []byte) ([]byte, error) {
	if b.getErr != nil {
		return nil, b.getErr
	}
	return b.Batch.Get(key)
}

func (b *failingBatch) Set(key, value []byte) error {
	if b.sets == 0 {
		return b.setErr
	}
	b.sets--
	return b.Batch.Set(key, value)
}

func TestStorage_StagingFailuresAreReported(t *testing.T) {
	at := ts(2026, 1, 1, 0, 0, 0)
	tags := map[string]string{"host": "a"}
	failure := errors.New("disk failure")
	for _, tc := range []struct {
		name string
		// sets is how many keys the command stages with Set.
		sets  int
		stage func(s *Storage, b storage.Batch) error
	}{
		{name: "Write", sets: 4, stage: func(s *Storage, b storage.Batch) error {
			return s.Write(b, "m", 1, at, tags)
		}},
		{name: "WriteBatch", sets: 4, stage: func(s *Storage, b storage.Batch) error {
			return s.WriteBatch(b, []DataPoint{{Metric: "m", Value: 1, Timestamp: at, Tags: tags}})
		}},
		{name: "DeleteSeries", sets: 1, stage: func(s *Storage, b storage.Batch) error {
			return s.DeleteSeries(b, &DeleteRequest{Metric: "m"})
		}},
		{name: "ApplyRetention", sets: 1, stage: func(s *Storage, b storage.Batch) error {
			return s.ApplyRetention(b, "m", at)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStorage(t)
			run := func(s *Storage, b *failingBatch) error {
				b.Batch = s.stg.Batch()
				defer func() { _ = b.Batch.Close() }()
				return tc.stage(s, b)
			}
			for n := range tc.sets {
				var writeErr *WriteError
				err := run(s, &failingBatch{setErr: failure, sets: n})
				if !errors.As(err, &writeErr) || !errors.Is(err, failure) {
					t.Errorf("error of Set %d = %v, want a *WriteError around %v", n, err, failure)
				}
			}
			if err := run(s, &failingBatch{setErr: failure, sets: tc.sets}); err != nil {
				t.Errorf("error with every Set accepted = %v", err)
			}
			var readErr *ReadError
			err := run(SelectKeys(s, false), &failingBatch{getErr: failure})
			if !errors.As(err, &readErr) || !errors.Is(err, failure) {
				t.Errorf("error of the record read = %v, want a *ReadError around %v", err, failure)
			}
		})
	}
}
