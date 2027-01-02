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

package mvcc

import (
	"bytes"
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

	// A limited count-only range, of a range or of one key, counts from the
	// keys' metadata and reads no value (#2786 review).
	for _, tc := range []struct {
		start, end []byte
		want       int64
	}{
		{start: []byte("k"), end: []byte("l"), want: n},
		{start: []byte("k00"), want: 1},
	} {
		r := &valueReader{Reader: s.Storage()}
		_, count, _, err := s.RangeFrom(r, current, tc.start, tc.end, service.WithCountOnly(),
			service.WithRevision(past), service.WithPage(service.RangePage{Limit: limit}))
		if err != nil || count != tc.want {
			t.Fatalf("limited count-only of [%q, %q) at %d = %d, %v; want %d", tc.start, tc.end, past, count, err, tc.want)
		}
		if r.values != 0 {
			t.Fatalf("limited count-only of [%q, %q) at a past revision read %d values; want none", tc.start, tc.end, r.values)
		}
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
// TestRangePage_SingleKeyRewrittenUnderTheRead: a single-key page at the
// latest revision answers a live key whose entry a rewrite and a compaction
// removed between the page's selection and its value load, as the rewrite
// left it; a key deleted there is a miss (#3865).
func TestRangePage_SingleKeyRewrittenUnderTheRead(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		s := newTestStore(t)
		if _, err := s.Put([]byte("ka"), []byte("v1"), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
		r := &valueReader{Reader: s.Storage(), onGet: func() {
			var err error
			if deleted {
				_, err = s.Delete([]byte("ka"))
			} else {
				_, err = s.Put([]byte("ka"), []byte("v2"), 0)
			}
			if err != nil {
				t.Fatalf("write under the read: %v", err)
			}
			if err := s.CompactPrefix([]byte("k"), 2); err != nil {
				t.Fatalf("compact under the read: %v", err)
			}
		}}
		kvs, count, rev, err := s.RangeFrom(r, 1, []byte("ka"), nil, service.WithPage(service.RangePage{Limit: 1}))
		if err != nil {
			t.Fatalf("deleted %v: page: %v", deleted, err)
		}
		if deleted {
			if count != 0 || len(kvs) != 0 {
				t.Fatalf("page of a deleted key = %v, count %d; want a miss", kvs, count)
			}
			continue
		}
		if count != 1 || len(kvs) != 1 || string(kvs[0].Value) != "v2" || kvs[0].ModRevision != 2 || rev != 2 {
			t.Fatalf("page = %v, count %d at %d; want ka = v2 at 2", kvs, count, rev)
		}
	}
}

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

// TestRangePage_CompactionKeepsTheEntrysOwnMetadata: a compaction keeps the
// metadata of the entry live at its floor, so a read above the floor answers
// that entry with its own create revision, version and lease -- not ones
// guessed from the key's next change -- and a page's revision bounds select
// it as the revision stood (#2786 review).
func TestRangePage_CompactionKeepsTheEntrysOwnMetadata(t *testing.T) {
	type write struct {
		key, value string
		lease      int64
		del        bool
	}
	for _, tc := range []struct {
		name   string
		writes []write
		want   service.KeyValue // ka at revision 3
	}{
		{
			// ka created at 1, rewritten at 2, deleted at 4: at 3 it is live
			// at version 2, created at 1.
			name:   "later delete",
			writes: []write{{key: "ka", value: "v1"}, {key: "ka", value: "v2"}, {key: "kx", value: "x"}, {key: "ka", del: true}},
			want:   service.KeyValue{CreateRevision: 1, ModRevision: 2, Version: 2},
		},
		{
			// ka written at 1 without a lease, rewritten at 4 with one: at 3
			// it holds no lease.
			name:   "lease-changing rewrite",
			writes: []write{{key: "ka", value: "v1"}, {key: "kx", value: "x2"}, {key: "kx", value: "x3"}, {key: "ka", value: "v4", lease: 7}},
			want:   service.KeyValue{CreateRevision: 1, ModRevision: 1, Version: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStore(t)
			for _, w := range tc.writes {
				var err error
				if w.del {
					_, err = s.Delete([]byte(w.key))
				} else {
					_, err = s.Put([]byte(w.key), []byte(w.value), w.lease)
				}
				if err != nil {
					t.Fatalf("write %+v: %v", w, err)
				}
			}
			if err := s.CompactPrefix([]byte("k"), 2); err != nil {
				t.Fatalf("compact: %v", err)
			}
			bounds := service.RangePage{
				Limit:             5,
				MinCreateRevision: tc.want.CreateRevision, MaxCreateRevision: tc.want.CreateRevision,
				MinModRevision: tc.want.ModRevision, MaxModRevision: tc.want.ModRevision,
			}
			for name, read := range map[string]func() ([]*service.KeyValue, error){
				"range": func() ([]*service.KeyValue, error) {
					kvs, _, _, err := s.Range([]byte("ka"), []byte("kb"), service.WithRevision(3))
					return kvs, err
				},
				"keys-only range": func() ([]*service.KeyValue, error) {
					kvs, _, _, err := s.Range([]byte("ka"), []byte("kb"), service.WithRevision(3), service.WithKeysOnly())
					return kvs, err
				},
				"bounded page": func() ([]*service.KeyValue, error) {
					kvs, _, _, err := s.Range([]byte("ka"), []byte("kb"), service.WithRevision(3), service.WithPage(bounds))
					return kvs, err
				},
				"bounded single key": func() ([]*service.KeyValue, error) {
					kvs, _, _, err := s.Range([]byte("ka"), nil, service.WithRevision(3), service.WithPage(bounds))
					return kvs, err
				},
			} {
				kvs, err := read()
				if err != nil || len(kvs) != 1 {
					t.Fatalf("%s at 3 = %d keys, %v; want ka", name, len(kvs), err)
				}
				if kv := kvs[0]; kv.CreateRevision != tc.want.CreateRevision || kv.ModRevision != tc.want.ModRevision ||
					kv.Version != tc.want.Version || kv.LeaseID != tc.want.LeaseID {
					t.Fatalf("%s: ka at 3 = %+v; want created %d, mod %d, version %d, lease %d", name, kv,
						tc.want.CreateRevision, tc.want.ModRevision, tc.want.Version, tc.want.LeaseID)
				}
			}

			// The kept record is metadata, not a change: a change scan
			// skips it.
			if err := s.ScanChanges(1, 2, nil, func(c Change) bool {
				t.Fatalf("change scan at or below the floor yielded %+v", c)
				return true
			}); err != nil {
				t.Fatalf("ScanChanges: %v", err)
			}
		})
	}
}

// TestCompaction_SupersededKeptEntryTakesItsRecord: an entry an earlier
// compaction kept, superseded at a later one, goes with its kept record.
func TestCompaction_SupersededKeptEntryTakesItsRecord(t *testing.T) {
	s := newTestStore(t)
	for _, w := range [][2]string{{"ka", "v1"}, {"kx", "x"}, {"ka", "v3"}, {"kx", "x4"}} {
		if _, err := s.Put([]byte(w[0]), []byte(w[1]), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	if err := s.CompactPrefix([]byte("k"), 2); err != nil {
		t.Fatalf("compact 2: %v", err)
	}
	if v, err := s.Storage().Get(EncodeRevIndexKey(1, []byte("ka"))); err != nil || v == nil {
		t.Fatalf("ka's record at 1 after compacting to 2 = %v, %v; want it kept", v, err)
	}
	if err := s.CompactPrefix([]byte("k"), 3); err != nil {
		t.Fatalf("compact 3: %v", err)
	}
	if v, err := s.Storage().Get(EncodeRevIndexKey(1, []byte("ka"))); err != nil || v != nil {
		t.Fatalf("ka's record at 1 after compacting to 3 = %v, %v; want it gone with its entry", v, err)
	}
	kvs, _, _, err := s.Range([]byte("ka"), []byte("kb"), service.WithRevision(4), service.WithKeysOnly())
	if err != nil || len(kvs) != 1 || kvs[0].ModRevision != 3 || kvs[0].CreateRevision != 1 || kvs[0].Version != 2 {
		t.Fatalf("ka at 4 after compacting to 3 = %v, %v; want mod 3, created 1, version 2", kvs, err)
	}
}

// metaDeleteReader reads through to its Reader; its first Get of the
// metadata of key first runs del, a delete committing between a range's
// enumeration of the key and its read of the key's metadata.
type metaDeleteReader struct {
	storage.Reader
	key []byte
	del func()
}

func (r *metaDeleteReader) Get(k []byte) ([]byte, error) {
	if del := r.del; del != nil && bytes.Equal(k, EncodeMetaKey(r.key)) {
		r.del = nil
		del()
	}
	return r.Reader.Get(k)
}

// TestRangePage_ConcurrentDeleteKeepsTheKey: a page read through live
// storage at a revision answers a key a delete removed after that revision,
// between the page's enumeration of the key and its read of the key's
// metadata, as the revision stood (#2786 review).
func TestRangePage_ConcurrentDeleteKeepsTheKey(t *testing.T) {
	s := newTestStore(t)
	for _, k := range []string{"ka", "kb", "kc"} {
		if _, err := s.Put([]byte(k), []byte("v-"+k), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	current := s.CurrentRevision()
	r := &metaDeleteReader{Reader: s.Storage(), key: []byte("kb"), del: func() {
		if _, err := s.Delete([]byte("kb")); err != nil {
			t.Fatalf("delete: %v", err)
		}
	}}
	kvs, count, _, err := s.RangeFrom(r, current, []byte("k"), []byte("l"), service.WithPage(service.RangePage{Limit: 10}))
	if err != nil || count != 3 || len(kvs) != 3 {
		t.Fatalf("page at %d = %d keys, count %d, %v; want ka, kb, kc", current, len(kvs), count, err)
	}
	if kv := kvs[1]; string(kv.Key) != "kb" || string(kv.Value) != "v-kb" || kv.ModRevision != 2 || kv.Version != 1 {
		t.Fatalf("page key 1 = %+v; want kb as it stood at %d", kv, current)
	}
}

// legacyTombstoneFixture writes the on-disk state a v0.10.0-alpha
// compaction left: it kept a key's newest entry at or below the floor even
// when that entry was a tombstone, and deleted the change records at or
// below the floor. At consecutive revisions:
//
//	rev 1  ka = v1   (deleted by the compaction)
//	rev 2  ka deleted (its tombstone kept, its record deleted)
//	rev 3  kx = x3
//	rev 4  kx = x4
//
// compacted to 2 under prefix "k". The store is reopened over the state, as
// an upgraded binary opens it.
func legacyTombstoneFixture(t *testing.T) *Store {
	t.Helper()
	s := newTestStore(t)
	if _, err := s.Put([]byte("ka"), []byte("v1"), 0); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := s.Delete([]byte("ka")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	for _, v := range []string{"x3", "x4"} {
		if _, err := s.Put([]byte("kx"), []byte(v), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	b := s.Storage().Batch()
	defer func() { _ = b.Close() }()
	for _, k := range [][]byte{
		EncodeDataKey([]byte("ka"), 1),
		EncodeRevIndexKey(1, []byte("ka")),
		EncodeRevIndexKey(2, []byte("ka")),
	} {
		if err := b.Delete(k); err != nil {
			t.Fatalf("fixture delete: %v", err)
		}
	}
	if err := b.Set(CompactionFloorKey([]byte("k")), EncodeRevision(2)); err != nil {
		t.Fatalf("fixture floor: %v", err)
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("fixture commit: %v", err)
	}
	reopened, err := New(s.Storage())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	return reopened
}

// TestRange_LegacyKeptTombstoneIsADeletedKey: on a store an older compaction
// left with a key's newest tombstone and no change record, every read above
// the floor -- metadata-only ones included -- finds the key deleted (#2786
// review).
func TestRange_LegacyKeptTombstoneIsADeletedKey(t *testing.T) {
	s := legacyTombstoneFixture(t)
	page := service.WithPage(service.RangePage{Limit: 5})
	for _, tc := range []struct {
		name       string
		start, end string
		opts       []service.RangeOption
		want       int64
	}{
		{name: "keys-only range", start: "k", end: "l", opts: []service.RangeOption{service.WithKeysOnly()}, want: 1},
		{name: "range", start: "k", end: "l", want: 1},
		{name: "page", start: "k", end: "l", opts: []service.RangeOption{page}, want: 1},
		{name: "limited count", start: "k", end: "l", opts: []service.RangeOption{service.WithCountOnly(), page}, want: 1},
		{name: "single-key count", start: "ka", opts: []service.RangeOption{service.WithCountOnly()}, want: 0},
		{name: "limited single-key count", start: "ka", opts: []service.RangeOption{service.WithCountOnly(), page}, want: 0},
		{name: "keys-only single key", start: "ka", opts: []service.RangeOption{service.WithKeysOnly()}, want: 0},
		{name: "paged single key", start: "ka", opts: []service.RangeOption{page}, want: 0},
	} {
		var end []byte
		if tc.end != "" {
			end = []byte(tc.end)
		}
		opts := append([]service.RangeOption{service.WithRevision(3)}, tc.opts...)
		kvs, count, _, err := s.Range([]byte(tc.start), end, opts...)
		if err != nil || count != tc.want {
			t.Fatalf("%s at 3 = %v, count %d, %v; want count %d", tc.name, kvs, count, err, tc.want)
		}
		for _, kv := range kvs {
			if string(kv.Key) == "ka" {
				t.Fatalf("%s at 3 answered ka, deleted at 2: %+v", tc.name, kv)
			}
		}
	}
}

// legacyCompact applies to s, under prefix "k", what a compaction to floor
// did before records were retained: it deletes the data entries in drop and
// the change records of key at revs, and sets the floor. The store is
// reopened over the state.
func legacyCompact(t *testing.T, s *Store, floor int64, key string, drop, revs []int64) *Store {
	t.Helper()
	b := s.Storage().Batch()
	defer func() { _ = b.Close() }()
	for _, rev := range drop {
		if err := b.Delete(EncodeDataKey([]byte(key), rev)); err != nil {
			t.Fatalf("legacy delete entry: %v", err)
		}
	}
	for _, rev := range revs {
		if err := b.Delete(EncodeRevIndexKey(rev, []byte(key))); err != nil {
			t.Fatalf("legacy delete record: %v", err)
		}
	}
	if floor > 0 {
		if err := b.Set(CompactionFloorKey([]byte("k")), EncodeRevision(floor)); err != nil {
			t.Fatalf("legacy floor: %v", err)
		}
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("legacy commit: %v", err)
	}
	reopened, err := New(s.Storage())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	return reopened
}

// TestRange_LegacyKeptEntryWithoutRecord: an entry an older compaction kept
// without its change record answers, at a revision above the floor, the
// metadata its key's next change or current metadata implies; a key a
// delete ended has lost its create revision and version to that compaction
// and answers its own revision and version 1.
func TestRange_LegacyKeptEntryWithoutRecord(t *testing.T) {
	for _, tc := range []struct {
		name   string
		writes [][2]string // key, value; an empty value deletes
		want   service.KeyValue
	}{
		{
			name:   "rewrite follows",
			writes: [][2]string{{"ka", "v1"}, {"ka", "v2"}, {"kx", "x3"}, {"ka", "v4"}},
			want:   service.KeyValue{CreateRevision: 1, ModRevision: 2, Version: 2},
		},
		{
			name:   "no change follows",
			writes: [][2]string{{"ka", "v1"}, {"ka", "v2"}, {"kx", "x3"}},
			want:   service.KeyValue{CreateRevision: 1, ModRevision: 2, Version: 2},
		},
		{
			name:   "delete follows",
			writes: [][2]string{{"ka", "v1"}, {"ka", "v2"}, {"kx", "x3"}, {"ka", ""}},
			want:   service.KeyValue{CreateRevision: 2, ModRevision: 2, Version: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStore(t)
			for _, w := range tc.writes {
				var err error
				if w[1] == "" {
					_, err = s.Delete([]byte(w[0]))
				} else {
					_, err = s.Put([]byte(w[0]), []byte(w[1]), 0)
				}
				if err != nil {
					t.Fatalf("write %v: %v", w, err)
				}
			}
			s = legacyCompact(t, s, 2, "ka", []int64{1}, []int64{1, 2})
			kvs, _, _, err := s.Range([]byte("ka"), []byte("kb"), service.WithRevision(3), service.WithKeysOnly())
			if err != nil || len(kvs) != 1 {
				t.Fatalf("ka at 3 = %d keys, %v; want ka", len(kvs), err)
			}
			if kv := kvs[0]; kv.CreateRevision != tc.want.CreateRevision || kv.ModRevision != tc.want.ModRevision || kv.Version != tc.want.Version {
				t.Fatalf("ka at 3 = %+v; want created %d, mod %d, version %d", kv, tc.want.CreateRevision, tc.want.ModRevision, tc.want.Version)
			}
		})
	}
}

// TestRange_LegacyKeptEntryLostLease: the lease of an entry an older
// compaction kept without its record is the entry's while the key is
// unchanged. Once a put followed, the lease that put gave the key is never
// answered for the entry: a page that answers the entry is refused as
// compacted up to that put, a page that only counts it is not, and an
// unpaged read answers no lease (#3865).
func TestRange_LegacyKeptEntryLostLease(t *testing.T) {
	fixture := func(rewrite bool) *Store {
		s := newTestStore(t)
		for _, w := range []struct {
			key   string
			lease int64
		}{{"ka", 7}, {"ka", 7}, {"kx", 0}, {"ka", 9}} {
			if w.lease == 9 && !rewrite {
				continue
			}
			if _, err := s.Put([]byte(w.key), []byte("v"), w.lease); err != nil {
				t.Fatalf("put %s: %v", w.key, err)
			}
		}
		if _, err := s.Put([]byte("kz"), []byte("z"), 0); err != nil {
			t.Fatalf("put kz: %v", err)
		}
		return legacyCompact(t, s, 2, "ka", []int64{1}, []int64{1, 2})
	}
	page := service.WithPage(service.RangePage{Limit: 1})
	at := service.WithRevision(3)

	unchanged := fixture(false)
	kvs, _, _, err := unchanged.Range([]byte("k"), []byte("l"), at, page)
	if err != nil || len(kvs) == 0 || kvs[0].LeaseID != 7 {
		t.Fatalf("page over an unchanged key = %v, %v; want its lease 7", kvs, err)
	}

	s := fixture(true)
	for _, tc := range []struct {
		name string
		end  []byte
		opts []service.RangeOption
	}{
		{"page", []byte("l"), []service.RangeOption{at, page}},
		{"sorted page", []byte("l"), []service.RangeOption{at, page, service.WithSort(service.SortAscend, service.SortByModRevision)}},
		{"keys-only page", []byte("l"), []service.RangeOption{at, page, service.WithKeysOnly()}},
		{"single-key page", nil, []service.RangeOption{at, page}},
	} {
		_, _, _, err := s.Range([]byte("ka"), tc.end, tc.opts...)
		var compacted *RevisionCompactedError
		if !errors.As(err, &compacted) || compacted.Requested != 3 || compacted.Compacted != 3 {
			t.Errorf("%s at 3 = %v; want it refused as compacted up to 3", tc.name, err)
		}
	}
	// The bounds leave ka, last changed at 2, out of the page.
	bounded := service.WithPage(service.RangePage{Limit: 1, MinModRevision: 3})
	kvs, count, _, err := s.Range([]byte("k"), []byte("l"), at, bounded)
	if err != nil || count != 2 || len(kvs) != 1 || string(kvs[0].Key) != "kx" {
		t.Errorf("page without ka = %v, count %d, %v; want kx, count 2", kvs, count, err)
	}
	kvs, _, _, err = s.Range([]byte("ka"), []byte("kb"), at)
	if err != nil || len(kvs) != 1 || kvs[0].LeaseID != 0 {
		t.Errorf("unpaged range = %v, %v; want ka without a lease", kvs, err)
	}
	kv, err := s.GetAtRevision([]byte("ka"), 3)
	if err != nil || string(kv.Value) != "v" || kv.LeaseID != 0 {
		t.Errorf("get at 3 = %v, %v; want v without a lease", kv, err)
	}
}

// TestRangePage_LegacyKeptEntriesReadNoOtherValue: over the entries an older
// compaction kept without their records, live ones and tombstones, a limited
// page at a past revision reads the values it answers and no others. An
// entry a delete followed, which only its value tells live, refuses the page
// as compacted up to that delete, unread (#3865).
func TestRangePage_LegacyKeptEntriesReadNoOtherValue(t *testing.T) {
	s := newTestStore(t)
	write := func(key, value string) {
		t.Helper()
		var err error
		if value == "" {
			_, err = s.Delete([]byte(key))
		} else {
			_, err = s.Put([]byte(key), []byte(value), 0)
		}
		if err != nil {
			t.Fatalf("write %s: %v", key, err)
		}
	}
	// To revision 8, the floor: ka, kb, kc and kg live; kd and ke deleted.
	for _, k := range []string{"ka", "kb", "kc", "kd", "ke", "kg"} {
		write(k, "v-"+k)
	}
	write("kd", "")
	write("ke", "")
	// After it: kx at 9, a rewrite of kb at 10, a new life of ke at 11.
	write("kx", "x")
	write("kb", "again")
	write("ke", "again")
	for _, e := range []struct {
		key  string
		drop []int64
		revs []int64
	}{
		{"ka", nil, []int64{1}},
		{"kb", nil, []int64{2}},
		{"kc", nil, []int64{3}},
		{"kd", []int64{4}, []int64{4, 7}},
		{"ke", []int64{5}, []int64{5, 8}},
		{"kg", nil, []int64{6}},
	} {
		s = legacyCompact(t, s, 8, e.key, e.drop, e.revs)
	}
	opts := []service.RangeOption{service.WithRevision(9), service.WithPage(service.RangePage{Limit: 1})}
	for _, tc := range []struct {
		name   string
		start  string
		end    []byte
		opts   []service.RangeOption
		count  int64
		values int
	}{
		{"page", "k", []byte("l"), opts, 5, 1},
		{"count-only page", "k", []byte("l"), append(opts[:2:2], service.WithCountOnly()), 5, 0},
		{"single-key page of a deleted key", "kd", nil, opts, 0, 0},
		{"single-key page of a key written again", "ke", nil, opts, 0, 0},
	} {
		r := &valueReader{Reader: s.Storage()}
		_, count, _, err := s.RangeFrom(r, s.CurrentRevision(), []byte(tc.start), tc.end, tc.opts...)
		if err != nil || count != tc.count {
			t.Fatalf("%s at 9 counts %d, %v; want %d", tc.name, count, err, tc.count)
		}
		if r.values != tc.values {
			t.Errorf("%s at 9 read %d values, want %d", tc.name, r.values, tc.values)
		}
	}

	write("kg", "") // at 12
	r := &valueReader{Reader: s.Storage()}
	_, _, _, err := s.RangeFrom(r, s.CurrentRevision(), []byte("k"), []byte("l"), opts...)
	var compacted *RevisionCompactedError
	if !errors.As(err, &compacted) || compacted.Requested != 9 || compacted.Compacted != 11 || r.values != 0 {
		t.Errorf("page over a deleted entry = %v, %d values read; want it refused as compacted up to 11, none read", err, r.values)
	}
	_, count, _, err := s.Range([]byte("k"), []byte("l"), service.WithRevision(9), service.WithKeysOnly())
	if err != nil || count != 5 {
		t.Errorf("keys-only range at 9 counts %d, %v; want 5", count, err)
	}
}

// revIndexFaultReader reads through to its Reader and fails a Get of the
// change record of key at rev.
type revIndexFaultReader struct {
	storage.Reader
	key []byte
	rev int64
}

var errInjectedRevIndex = errors.New("injected revision-index fault")

func (r *revIndexFaultReader) Get(k []byte) ([]byte, error) {
	if bytes.Equal(k, EncodeRevIndexKey(r.rev, r.key)) {
		return nil, errInjectedRevIndex
	}
	return r.Reader.Get(k)
}

// TestRange_RevisionIndexFaultFailsAMetadataRead: a metadata-only read at a
// past revision fails when a change record it reads -- the entry's own, or,
// for an entry an older compaction kept without one, the key's next
// change's -- cannot be read, rather than answering without the key.
func TestRange_RevisionIndexFaultFailsAMetadataRead(t *testing.T) {
	s := newTestStore(t)
	for _, w := range [][2]string{{"ka", "v1"}, {"ka", "v2"}, {"kx", "x3"}, {"ka", "v4"}} {
		if _, err := s.Put([]byte(w[0]), []byte(w[1]), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	current := s.CurrentRevision()
	for _, rev := range []int64{2, 4} {
		if rev == 4 {
			s = legacyCompact(t, s, 0, "ka", nil, []int64{2})
		}
		r := &revIndexFaultReader{Reader: s.Storage(), key: []byte("ka"), rev: rev}
		_, _, _, err := s.RangeFrom(r, current, []byte("k"), []byte("l"), service.WithRevision(3), service.WithKeysOnly())
		if !errors.Is(err, errInjectedRevIndex) {
			t.Fatalf("keys-only range at 3, record at %d failing = %v; want the fault", rev, err)
		}
	}
}

// TestCompaction_RetainsOnlyAReadablePutRecord: a compaction keeps the
// entry live at its floor whether or not an older compaction left it a
// record, and fails on a record it cannot decode rather than drop it.
func TestCompaction_RetainsOnlyAReadablePutRecord(t *testing.T) {
	s := newTestStore(t)
	for _, w := range [][2]string{{"ka", "v1"}, {"kx", "x2"}, {"kx", "x3"}} {
		if _, err := s.Put([]byte(w[0]), []byte(w[1]), 0); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	s = legacyCompact(t, s, 0, "ka", nil, []int64{1})
	if err := s.CompactPrefix([]byte("k"), 2); err != nil {
		t.Fatalf("compact over a record-less entry: %v", err)
	}
	kvs, _, _, err := s.Range([]byte("ka"), nil, service.WithRevision(3), service.WithKeysOnly())
	if err != nil || len(kvs) != 1 || kvs[0].CreateRevision != 1 || kvs[0].Version != 1 {
		t.Fatalf("ka at 3 = %v, %v; want created 1, version 1", kvs, err)
	}

	if err := s.Storage().Set(EncodeRevIndexKey(3, []byte("kx")), []byte("corrupt")); err != nil {
		t.Fatalf("corrupt record: %v", err)
	}
	var ce *CompactionError
	if err := s.CompactPrefix([]byte("k"), 3); !errors.As(err, &ce) {
		t.Fatalf("compact over a corrupt record = %v; want a *CompactionError", err)
	}
}
