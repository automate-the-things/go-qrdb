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

package mvcc

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// pageStore writes twenty keys whose versions, revisions and values do not
// follow key order: some keys are rewritten, some deleted, and each value
// sorts apart from its key. It returns the store and a revision before the
// last writes, for a historical page.
func pageStore(t *testing.T) (*Store, int64) {
	t.Helper()
	s := newTestStore(t)
	put := func(i, round int) {
		t.Helper()
		key := []byte(fmt.Sprintf("k%02d", i))
		value := []byte(fmt.Sprintf("v%02d-%d", (i*7)%20, round))
		if _, err := s.Put(key, value, 0); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	for i := 0; i < 20; i++ {
		put(i, 0)
	}
	for _, i := range []int{3, 11, 5, 17, 3} {
		put(i, 1)
	}
	if _, err := s.Delete([]byte("k08")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	past := s.CurrentRevision()
	for _, i := range []int{2, 13} {
		put(i, 2)
	}
	if _, err := s.Delete([]byte("k15")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	return s, past
}

// TestRangePage_AnswersAsTheWholeRange proves a page answers what the whole
// range cut to the page answers -- count, keys, values, revisions and
// whether more keys lie past it -- for every sort, revision bound, limit,
// keys-only and historical read, and that only the page's keys carry
// values.
func TestRangePage_AnswersAsTheWholeRange(t *testing.T) {
	s, past := pageStore(t)
	start, end := []byte("k"), []byte("l")

	sorts := []struct {
		order  service.SortOrder
		target service.SortTarget
	}{
		{service.SortNone, service.SortByKey},
		{service.SortDescend, service.SortByKey},
		{service.SortAscend, service.SortByVersion},
		{service.SortDescend, service.SortByCreateRevision},
		{service.SortAscend, service.SortByModRevision},
		{service.SortDescend, service.SortByModRevision},
		{service.SortAscend, service.SortByValue},
		{service.SortDescend, service.SortByValue},
	}
	pages := []service.RangePage{
		{},
		{MinModRevision: 10},
		{MaxModRevision: 22},
		{MinCreateRevision: 4, MaxCreateRevision: 15},
	}
	for _, rev := range []int64{0, past} {
		for _, sorted := range sorts {
			for _, bounds := range pages {
				for _, limit := range []int64{1, 3, 7, 100} {
					for _, keysOnly := range []bool{false, true} {
						page := bounds
						page.Limit = limit
						name := fmt.Sprintf("rev%d/sort%d-%d/%+v/keysOnly=%t", rev, sorted.order, sorted.target, page, keysOnly)
						t.Run(name, func(t *testing.T) {
							opts := []service.RangeOption{service.WithSort(sorted.order, sorted.target)}
							if rev != 0 {
								opts = append(opts, service.WithRevision(rev))
							}
							if keysOnly {
								opts = append(opts, service.WithKeysOnly())
							}
							checkPage(t, s, start, end, opts, page)
						})
					}
				}
			}
		}
	}
}

// checkPage compares the page of [start, end) under opts with the whole
// range under opts, bounded and cut to the page.
func checkPage(t *testing.T, s *Store, start, end []byte, opts []service.RangeOption, page service.RangePage) {
	t.Helper()
	whole, wantCount, wantRev, err := s.Range(start, end, opts...)
	if err != nil {
		t.Fatalf("whole range: %v", err)
	}
	var bounded []*service.KeyValue
	for _, kv := range whole {
		if page.Holds(kv.ModRevision, kv.CreateRevision) {
			bounded = append(bounded, kv)
		}
	}
	wantMore := int64(len(bounded)) > page.Limit
	want := bounded
	if wantMore {
		want = bounded[:page.Limit]
	}

	got, count, rev, err := s.Range(start, end, append(opts, service.WithPage(page))...)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if count != wantCount || rev != wantRev {
		t.Fatalf("count, revision = %d, %d; want %d, %d", count, rev, wantCount, wantRev)
	}
	answered := got
	if wantMore {
		if len(got) != len(want)+1 {
			t.Fatalf("page holds %d keys; want %d and the key past it", len(got), len(want))
		}
		past := got[len(want)]
		if !bytes.Equal(past.Key, bounded[page.Limit].Key) || past.Value != nil {
			t.Fatalf("key past the page = %q (value %q); want %q without its value", past.Key, past.Value, bounded[page.Limit].Key)
		}
		answered = got[:len(want)]
	}
	if len(answered) != len(want) {
		t.Fatalf("page answers %d keys; want %d", len(answered), len(want))
	}
	for i, kv := range answered {
		w := want[i]
		if !bytes.Equal(kv.Key, w.Key) || !bytes.Equal(kv.Value, w.Value) ||
			kv.CreateRevision != w.CreateRevision || kv.ModRevision != w.ModRevision ||
			kv.Version != w.Version || kv.LeaseID != w.LeaseID {
			t.Fatalf("page key %d = %+v; want %+v", i, kv, w)
		}
	}
	var values int64
	for _, kv := range got {
		if kv.Value != nil {
			values++
		}
	}
	if values > page.Limit {
		t.Fatalf("page carries %d values; want at most its limit %d", values, page.Limit)
	}
}

// TestRangePage_CountOnlyAndSingleKeyIgnorePage proves a page leaves a
// count-only range and a single-key read as they answer without it.
func TestRangePage_CountOnlyAndSingleKeyIgnorePage(t *testing.T) {
	s, _ := pageStore(t)
	page := service.WithPage(service.RangePage{Limit: 2})

	kvs, count, _, err := s.Range([]byte("k"), []byte("l"), service.WithCountOnly(), page)
	if err != nil || kvs != nil || count != 18 {
		t.Fatalf("count-only page = %d keys, count %d, %v; want none, 18", len(kvs), count, err)
	}
	kvs, count, _, err = s.Range([]byte("k03"), nil, page)
	if err != nil || count != 1 || len(kvs) != 1 || string(kvs[0].Value) != "v01-1" {
		t.Fatalf("single-key page = %+v, count %d, %v; want k03 = v01-1", kvs, count, err)
	}
}

// TestRangePage_MaxResultBytesCountsThePage proves a page's result bound
// counts the page's keys and values.
func TestRangePage_MaxResultBytesCountsThePage(t *testing.T) {
	s, _ := pageStore(t)
	_, _, _, err := s.Range([]byte("k"), []byte("l"),
		service.WithPage(service.RangePage{Limit: 5}), service.WithMaxResultBytes(20))
	var tooLarge *service.RangeResultTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("page over its byte bound: err = %v; want *RangeResultTooLargeError", err)
	}
	kvs, _, _, err := s.Range([]byte("k"), []byte("l"),
		service.WithPage(service.RangePage{Limit: 1}), service.WithMaxResultBytes(20))
	if err != nil || len(kvs) != 2 {
		t.Fatalf("page within its byte bound = %d keys, %v; want the key and the one past it", len(kvs), err)
	}
}

// TestRangePage_UncountedReadsOnlyThePage proves an uncounted page, unsorted
// or by key ascending, answers the keys, values and continuation key the
// counted page answers, at the current and a past revision and over keys of
// several lengths, while reading no further than the page and the key past
// it in each key length's run.
func TestRangePage_UncountedReadsOnlyThePage(t *testing.T) {
	s, past := pageStore(t)
	for i := 0; i < 12; i++ {
		if _, err := s.Put([]byte(fmt.Sprintf("k-long-%03d", i)), []byte("long"), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	const lengths = 2
	sorts := []struct {
		order  service.SortOrder
		target service.SortTarget
	}{
		{service.SortNone, service.SortByKey},
		{service.SortAscend, service.SortByKey},
	}
	for _, sort := range sorts {
		for _, rev := range []int64{0, past} {
			for _, limit := range []int64{1, 3, 7, 40} {
				for _, start := range []string{"k", "k05", "k-long-004"} {
					opts := []service.RangeOption{service.WithRevision(rev), service.WithSort(sort.order, sort.target)}
					counted, _, _, err := s.Range([]byte(start), []byte("l"),
						append(opts, service.WithPage(service.RangePage{Limit: limit}))...)
					if err != nil {
						t.Fatalf("counted page: %v", err)
					}
					got, count, _, err := s.Range([]byte(start), []byte("l"),
						append(opts, service.WithPage(service.RangePage{Limit: limit, Uncounted: true}))...)
					if err != nil {
						t.Fatalf("uncounted page: %v", err)
					}
					name := fmt.Sprintf("sort %v/%v rev %d limit %d start %s", sort.order, sort.target, rev, limit, start)
					if len(got) != len(counted) {
						t.Fatalf("%s: uncounted page = %d keys, want %d", name, len(got), len(counted))
					}
					for i := range got {
						if !bytes.Equal(got[i].Key, counted[i].Key) || !bytes.Equal(got[i].Value, counted[i].Value) {
							t.Fatalf("%s: key %d = %s=%s, want %s=%s", name, i, got[i].Key, got[i].Value, counted[i].Key, counted[i].Value)
						}
					}
					if count > lengths*(limit+1) {
						t.Fatalf("%s: uncounted page read %d keys, want at most %d", name, count, lengths*(limit+1))
					}
				}
			}
		}
	}
}

// TestRangePage_SortedUncountedStopsAcrossKeyLengths: a page by key
// ascending over many key lengths, each holding fewer keys than the page,
// keeps only the range's first Limit+1 keys and leaves every run at its
// first key past them, instead of reading Limit+1 keys of every run; it
// still answers what the counted page answers.
func TestRangePage_SortedUncountedStopsAcrossKeyLengths(t *testing.T) {
	s := newTestStore(t)
	const lengths = 40
	for n := 3; n < 3+lengths; n++ {
		for _, c := range []string{"a", "b", "c"} {
			if _, err := s.Put([]byte(c+strings.Repeat("x", n-1)), []byte("v"), 0); err != nil {
				t.Fatalf("put: %v", err)
			}
		}
	}
	const limit = 5
	opts := []service.RangeOption{service.WithSort(service.SortAscend, service.SortByKey)}
	counted, _, _, err := s.Range([]byte("a"), []byte("d"), append(opts, service.WithPage(service.RangePage{Limit: limit}))...)
	if err != nil {
		t.Fatalf("counted page: %v", err)
	}
	got, read, _, err := s.Range([]byte("a"), []byte("d"), append(opts, service.WithPage(service.RangePage{Limit: limit, Uncounted: true}))...)
	if err != nil {
		t.Fatalf("uncounted page: %v", err)
	}
	if len(got) != len(counted) {
		t.Fatalf("uncounted page = %d keys, want %d", len(got), len(counted))
	}
	for i := range got {
		if !bytes.Equal(got[i].Key, counted[i].Key) {
			t.Fatalf("key %d = %s, want %s", i, got[i].Key, counted[i].Key)
		}
	}
	// Every run's three keys fit under Limit+1, so a per-run bound reads
	// all 3*lengths of them; the page's own bound reads about one per run.
	if read >= 2*lengths {
		t.Fatalf("uncounted page read %d keys, want under %d", read, 2*lengths)
	}
}


// TestRangePage_MaxLimitAnswersTheWholeRange: a page whose limit is the
// largest int64, counted or not, sorted by key or not, answers every key of
// the range, as the range without a page does; the limit is never overflowed
// into dropping the page's keys.
func TestRangePage_MaxLimitAnswersTheWholeRange(t *testing.T) {
	s, _ := pageStore(t)
	whole, _, _, err := s.Range([]byte("k"), []byte("l"))
	if err != nil || len(whole) == 0 {
		t.Fatalf("whole range = %d keys, %v; want keys", len(whole), err)
	}
	for _, order := range []service.SortOrder{service.SortNone, service.SortAscend} {
		for _, uncounted := range []bool{false, true} {
			got, _, _, err := s.Range([]byte("k"), []byte("l"), service.WithSort(order, service.SortByKey),
				service.WithPage(service.RangePage{Limit: math.MaxInt64, Uncounted: uncounted}))
			if err != nil {
				t.Fatalf("sort %v uncounted %t: %v", order, uncounted, err)
			}
			if len(got) != len(whole) {
				t.Fatalf("sort %v uncounted %t: page = %d keys, want the range's %d", order, uncounted, len(got), len(whole))
			}
		}
	}
}
