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
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// valueReader reads through to its Reader and counts the data-entry values
// it read: an iterator's Value at a data key, or a Get of one. A hook, when
// set, runs before the first Get of a data key.
type valueReader struct {
	storage.Reader
	values int
	onGet  func()
}

func (r *valueReader) Get(key []byte) ([]byte, error) {
	if len(key) > 0 && key[0] == prefixData {
		r.values++
		if hook := r.onGet; hook != nil {
			r.onGet = nil
			hook()
		}
	}
	return r.Reader.Get(key)
}

func (r *valueReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &valueIterator{Iterator: r.Reader.NewIterator(opts), r: r}
}

type valueIterator struct {
	storage.Iterator
	r *valueReader
}

func (it *valueIterator) Value() []byte {
	if k := it.Key(); len(k) > 0 && k[0] == prefixData {
		it.r.values++
	}
	return it.Iterator.Value()
}

// TestRangePage_ReadsThePageValuesFromStorage proves, at the storage reader,
// that a page of L keys out of N reads the values of its L keys and no
// others, at the current and at a past revision, in the default ascending
// key order and in a metadata sort; and that a count-only range at a past
// revision reads each counted key's value once, so a value fetch fault
// fails it, and no older entry's (#2620).
func TestRangePage_ReadsThePageValuesFromStorage(t *testing.T) {
	s := newTestStore(t)
	const n, limit = 40, 5
	for i := 0; i < n; i++ {
		if _, err := s.Put([]byte(fmt.Sprintf("k%02d", i)), []byte(fmt.Sprintf("value-%02d", i)), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	past := s.CurrentRevision()
	for i := 0; i < n; i += 3 {
		if _, err := s.Put([]byte(fmt.Sprintf("k%02d", i)), []byte("rewritten"), 0); err != nil {
			t.Fatalf("rewrite: %v", err)
		}
	}
	current := s.CurrentRevision()

	for _, rev := range []int64{0, past} {
		for _, target := range []service.SortTarget{service.SortByKey, service.SortByModRevision} {
			r := &valueReader{Reader: s.Storage()}
			opts := []service.RangeOption{
				service.WithSort(service.SortAscend, target),
				service.WithPage(service.RangePage{Limit: limit}),
			}
			if rev != 0 {
				opts = append(opts, service.WithRevision(rev))
			}
			kvs, count, _, err := s.RangeFrom(r, current, []byte("k"), []byte("l"), opts...)
			if err != nil {
				t.Fatalf("rev %d sort %d: %v", rev, target, err)
			}
			if count != n || len(kvs) != limit+1 {
				t.Fatalf("rev %d sort %d: count %d keys %d; want %d and %d", rev, target, count, len(kvs), n, limit+1)
			}
			if r.values != limit {
				t.Fatalf("rev %d sort %d: read %d values from storage; want the page's %d", rev, target, r.values, limit)
			}
		}
	}

	r := &valueReader{Reader: s.Storage()}
	_, count, _, err := s.RangeFrom(r, current, []byte("k"), []byte("l"), service.WithCountOnly(), service.WithRevision(past))
	if err != nil || count != n {
		t.Fatalf("count-only at %d = %d, %v; want %d", past, count, err, n)
	}
	if r.values != n {
		t.Fatalf("count-only at a past revision read %d values; want one per key, %d", r.values, n)
	}
}

// TestRangePage_SelectsByTheHistoricalEntry proves a page at a past
// revision selects, sorts and answers with the metadata the keys had at
// that revision, not their metadata now, against the known history
// (#2620).
func TestRangePage_SelectsByTheHistoricalEntry(t *testing.T) {
	s := newTestStore(t)
	put := func(key, value string) {
		t.Helper()
		if _, err := s.Put([]byte(key), []byte(value), 0); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	put("ka", "a1") // 1: ka created
	put("kb", "b1") // 2: kb created
	put("kb", "b2") // 3: kb version 2
	at := s.CurrentRevision()
	if _, err := s.Delete([]byte("ka")); err != nil { // 4
		t.Fatalf("delete: %v", err)
	}
	put("ka", "a2") // 5: ka recreated
	for i := 0; i < 3; i++ {
		put("ka", fmt.Sprintf("a%d", i+3)) // 6-8: ka version 4 now
	}

	want := map[string]service.KeyValue{
		"ka": {Key: []byte("ka"), Value: []byte("a1"), CreateRevision: 1, ModRevision: 1, Version: 1},
		"kb": {Key: []byte("kb"), Value: []byte("b2"), CreateRevision: 2, ModRevision: 3, Version: 2},
	}
	check := func(name string, kvs []*service.KeyValue, keys ...string) {
		t.Helper()
		if len(kvs) != len(keys) {
			t.Fatalf("%s: %d keys; want %v", name, len(kvs), keys)
		}
		for i, kv := range kvs {
			w := want[keys[i]]
			if string(kv.Key) != keys[i] || string(kv.Value) != string(w.Value) ||
				kv.CreateRevision != w.CreateRevision || kv.ModRevision != w.ModRevision || kv.Version != w.Version {
				t.Fatalf("%s: key %d = %+v; want %+v", name, i, kv, w)
			}
		}
	}

	rev := service.WithRevision(at)
	kvs, count, _, err := s.Range([]byte("k"), []byte("l"), rev,
		service.WithPage(service.RangePage{Limit: 5, MaxCreateRevision: 1}))
	if err != nil || count != 2 {
		t.Fatalf("page by create revision: count %d, %v", count, err)
	}
	check("max create revision 1", kvs, "ka")

	kvs, _, _, err = s.Range([]byte("k"), []byte("l"), rev,
		service.WithSort(service.SortDescend, service.SortByVersion), service.WithPage(service.RangePage{Limit: 1}))
	if err != nil {
		t.Fatalf("page by version: %v", err)
	}
	if len(kvs) != 2 || kvs[1].Value != nil {
		t.Fatalf("page by version = %d keys; want kb and the key past it", len(kvs))
	}
	check("descending version", kvs[:1], "kb")

	kvs, _, _, err = s.Range([]byte("k"), []byte("l"), rev)
	if err != nil {
		t.Fatalf("whole range: %v", err)
	}
	check("whole range", kvs, "ka", "kb")
}

// TestRangePage_HistoricalEntryAfterCompaction proves a past revision's
// entry that a compaction kept, without its revision-index record, answers
// the metadata it had: that of the key's next change, one version back.
func TestRangePage_HistoricalEntryAfterCompaction(t *testing.T) {
	s := newTestStore(t)
	for _, w := range [][2]string{{"ka", "v1"}, {"ka", "v2"}, {"kx", "x"}, {"ka", "v3"}} {
		if _, err := s.Put([]byte(w[0]), []byte(w[1]), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	if err := s.CompactPrefix([]byte("k"), 2); err != nil {
		t.Fatalf("compact: %v", err)
	}
	for _, opts := range [][]service.RangeOption{
		{service.WithRevision(3)},
		{service.WithRevision(3), service.WithPage(service.RangePage{Limit: 5})},
	} {
		kvs, _, _, err := s.Range([]byte("ka"), []byte("kb"), opts...)
		if err != nil || len(kvs) != 1 {
			t.Fatalf("range at 3 = %d keys, %v; want ka", len(kvs), err)
		}
		if kv := kvs[0]; string(kv.Value) != "v2" || kv.CreateRevision != 1 || kv.ModRevision != 2 || kv.Version != 2 {
			t.Fatalf("ka at 3 = %+v; want v2 created at 1, version 2", kv)
		}
	}
}

// TestRangePage_MaxResultBytesBoundsTheRead proves a page's result bound
// counts the key past the page, and stops a sort by value's collection when
// it is crossed rather than after the range is read (#2620).
func TestRangePage_MaxResultBytesBoundsTheRead(t *testing.T) {
	s, _ := pageStore(t)
	// k00 and v00-0 are 8 bytes; the key past the page, k01, is 3 more.
	page := service.WithPage(service.RangePage{Limit: 1})
	_, _, _, err := s.Range([]byte("k"), []byte("l"), page, service.WithMaxResultBytes(10))
	var tooLarge *service.RangeResultTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("page and the key past it over the bound: err = %v; want *RangeResultTooLargeError", err)
	}
	if kvs, _, _, err := s.Range([]byte("k"), []byte("l"), page, service.WithMaxResultBytes(11)); err != nil || len(kvs) != 2 {
		t.Fatalf("page within the bound = %d keys, %v; want 2", len(kvs), err)
	}

	// Each key holds 3 + 5 bytes: a bound of 20 is crossed by the third
	// key a sort by value holds.
	r := &valueReader{Reader: s.Storage()}
	_, _, _, err = s.RangeFrom(r, s.CurrentRevision(), []byte("k"), []byte("l"),
		service.WithSort(service.SortAscend, service.SortByValue),
		service.WithPage(service.RangePage{Limit: 100}), service.WithMaxResultBytes(20))
	if !errors.As(err, &tooLarge) {
		t.Fatalf("sort by value over the bound: err = %v; want *RangeResultTooLargeError", err)
	}
	if r.values > 3 {
		t.Fatalf("sort by value read %d values before it refused; want the 3 that crossed the bound", r.values)
	}

	// A small page of a sort by value holds its page, not the range.
	if kvs, _, _, err := s.Range([]byte("k"), []byte("l"),
		service.WithSort(service.SortAscend, service.SortByValue),
		service.WithPage(service.RangePage{Limit: 1}), service.WithMaxResultBytes(20)); err != nil || len(kvs) != 2 {
		t.Fatalf("sort by value page of 1 = %d keys, %v; want 2", len(kvs), err)
	}
}

// TestRangePage_CompactionDuringValueLoad proves a compaction that removes
// a selected entry between the page's scan and its value load refuses the
// read with the compaction error, as the scan does (#2620).
func TestRangePage_CompactionDuringValueLoad(t *testing.T) {
	s := newTestStore(t)
	for _, w := range [][2]string{{"ka", "v1"}, {"ka", "v2"}, {"kb", "b"}} {
		if _, err := s.Put([]byte(w[0]), []byte(w[1]), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	r := &valueReader{Reader: s.Storage()}
	r.onGet = func() {
		if err := s.CompactPrefix([]byte("k"), 2); err != nil {
			t.Errorf("compact: %v", err)
		}
	}
	_, _, _, err := s.RangeFrom(r, s.CurrentRevision(), []byte("k"), []byte("l"),
		service.WithRevision(1), service.WithPage(service.RangePage{Limit: 1}))
	var compacted *RevisionCompactedError
	if !errors.As(err, &compacted) {
		t.Fatalf("page whose entry was compacted during its load: err = %v; want *RevisionCompactedError", err)
	}
}

// TestRangePage_SingleKeyAppliesThePageBounds proves a single-key read under
// a page applies the page's revision bounds to the key's metadata before it
// reads the value: a key outside them is counted and not answered (#2620).
func TestRangePage_SingleKeyAppliesThePageBounds(t *testing.T) {
	s, _ := pageStore(t)
	// k03 was last written at revision 25.
	r := &valueReader{Reader: s.Storage()}
	kvs, count, _, err := s.RangeFrom(r, s.CurrentRevision(), []byte("k03"), nil,
		service.WithPage(service.RangePage{Limit: 1, MaxModRevision: 24}))
	if err != nil || count != 1 || len(kvs) != 0 {
		t.Fatalf("single key outside the page = %d keys, count %d, %v; want none, count 1", len(kvs), count, err)
	}
	if r.values != 0 {
		t.Fatalf("single key outside the page read %d values; want none", r.values)
	}
	kvs, count, _, err = s.Range([]byte("k03"), nil, service.WithPage(service.RangePage{Limit: 1, MinModRevision: 25}))
	if err != nil || count != 1 || len(kvs) != 1 || string(kvs[0].Value) != "v01-1" {
		t.Fatalf("single key inside the page = %+v, count %d, %v; want k03 = v01-1", kvs, count, err)
	}
}
