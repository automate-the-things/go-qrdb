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

package index

import (
	"errors"
	"testing"

	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// pagedTextConfig is a text index in the order-preserving encoding.
func pagedTextConfig(name string) IndexConfig {
	c := normalConfig(name)
	c.TextEncoding = TextEncodingVersion
	return c
}

// TestPage_RefusesLegacyTextEncoding: a text index in encoding 0 stores
// "a0:" before "a:", so it is refused rather than paged out of value order
// (#2629).
func TestPage_RefusesLegacyTextEncoding(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, normalConfig("legacy"))
	for _, k := range []string{"k1", "k2"} {
		v := "a"
		if k == "k2" {
			v = "a0"
		}
		if err := idx.Put([]byte(k), []byte(v)); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	_, err := idx.Page(nil, []byte("a0"), nil, 10, nil)
	var ue *PageUnsupportedError
	if !errors.As(err, &ue) {
		t.Fatalf("err = %v, want *PageUnsupportedError", err)
	}

	paged := newTestStoragePebbleIndex(t, pagedTextConfig("paged"))
	if err := paged.Put([]byte("k1"), []byte("a")); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := paged.Put([]byte("k2"), []byte("a0")); err != nil {
		t.Fatalf("put: %v", err)
	}
	page, err := paged.Page(nil, []byte("a0"), nil, 10, nil)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page.Entries) != 1 || page.Entries[0].Value != "a" {
		t.Fatalf("page below a0 = %+v, want the one entry a", page.Entries)
	}
}

// putAll puts every (key, value) pair into idx.
func putAll(t *testing.T, idx *StoragePebbleIndex, pairs ...string) {
	t.Helper()
	for i := 0; i+1 < len(pairs); i += 2 {
		if err := idx.Put([]byte(pairs[i]), []byte(pairs[i+1])); err != nil {
			t.Fatalf("put %s: %v", pairs[i], err)
		}
	}
}

// TestPage_PositionBoundToIndex: a position names its index and encoding,
// so one taken from another index with the same encoding, in the same
// storage, is refused with *InvalidPagePositionError; a position still
// continues after its own entry is deleted (#2629).
func TestPage_PositionBoundToIndex(t *testing.T) {
	stg, err := pebbleStorage.New(pebbleStorage.TestConfig(t.TempDir()))
	if err != nil {
		t.Fatalf("pebbleStorage.New: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	a, err := NewStoragePebbleIndex(stg, pagedTextConfig("a"), testLogger(t))
	if err != nil {
		t.Fatalf("index a: %v", err)
	}
	b, err := NewStoragePebbleIndex(stg, pagedTextConfig("b"), testLogger(t))
	if err != nil {
		t.Fatalf("index b: %v", err)
	}
	putAll(t, a, "k1", "v", "k2", "v", "k3", "v")
	putAll(t, b, "k1", "v", "k2", "v", "k3", "v")

	first, err := a.Page(nil, nil, nil, 1, nil)
	if err != nil {
		t.Fatalf("page a: %v", err)
	}
	if _, err := b.Page(nil, nil, first.Position, 1, nil); !errors.As(err, new(*InvalidPagePositionError)) {
		t.Fatalf("a's position on b: err = %v, want *InvalidPagePositionError", err)
	}
	numeric := normalConfig("a")
	numeric.ValueType = IndexValueTypeNumeric
	numeric.EncodingVersion = NumericEncodingVersion
	n, err := NewStoragePebbleIndex(stg, numeric, testLogger(t))
	if err != nil {
		t.Fatalf("numeric index: %v", err)
	}
	if _, err := n.Page(nil, nil, first.Position, 1, nil); !errors.As(err, new(*InvalidPagePositionError)) {
		t.Fatalf("a text position on a numeric index of the same name: err = %v, want *InvalidPagePositionError", err)
	}

	if err := a.Delete([]byte("k1"), []byte("v")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	next, err := a.Page(nil, nil, first.Position, 1, nil)
	if err != nil {
		t.Fatalf("continue after a deleted entry: %v", err)
	}
	if len(next.Entries) != 1 || string(next.Entries[0].Key) != "k2" {
		t.Fatalf("continue after a deleted entry = %+v, want k2", next.Entries)
	}
}

// TestPage_PositionNeverNamesHiddenEntry: an entry skip hides is never the
// page's position, even as the last entry read; a page of only hidden
// entries with more to read fails closed (#2629).
func TestPage_PositionNeverNamesHiddenEntry(t *testing.T) {
	hide := func(key []byte) bool { return len(key) > 0 && key[0] == 's' }
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("hidden"))
	putAll(t, idx, "k1", "v", "s1", "v")

	page, err := idx.Page(nil, nil, nil, 2, hide)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "k1" || page.More {
		t.Fatalf("page = %+v more=%v, want k1 alone and no more", page.Entries, page.More)
	}
	if _, key, ok := idx.decodePosition(page.Position); !ok || string(key) != "k1" {
		t.Fatalf("position names %q (ok=%v), want k1", key, ok)
	}

	// Only a hidden entry: an empty page with no position.
	only := newTestStoragePebbleIndex(t, pagedTextConfig("only"))
	putAll(t, only, "s1", "v")
	page, err = only.Page(nil, nil, nil, 5, hide)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page.Entries) != 0 || page.Position != nil || page.More {
		t.Fatalf("page = %+v position=%q more=%v, want empty, no position, no more", page.Entries, page.Position, page.More)
	}

	// A hidden entry fills the limit and more follow: refused, never a
	// position naming s1. A larger limit passes it.
	putAll(t, only, "t1", "v")
	if _, err := only.Page(nil, nil, nil, 1, hide); !errors.As(err, new(*PageHiddenEntriesError)) {
		t.Fatalf("err = %v, want *PageHiddenEntriesError", err)
	}
	page, err = only.Page(nil, nil, nil, 2, hide)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "t1" {
		t.Fatalf("page = %+v, want t1", page.Entries)
	}
}

// walkKeys walks idx with pages of limit and returns the record keys in the
// order the pages return them, or the first error.
func walkKeys(t *testing.T, idx *StoragePebbleIndex, limit int) ([]string, error) {
	t.Helper()
	var keys []string
	var after []byte
	for pages := 0; pages < 100; pages++ {
		page, err := idx.Page(nil, nil, after, limit, nil)
		if err != nil {
			return keys, err
		}
		for _, e := range page.Entries {
			keys = append(keys, string(e.Key))
		}
		if !page.More {
			return keys, nil
		}
		after = page.Position
	}
	t.Fatal("walk did not end")
	return nil, nil
}

// TestPage_NeverOutOfKeyOrder: entries with one value are stored by record
// key and its length, which puts "a\x00" before "a". Pages of one never
// return them in that order: the page refuses, before returning either. Keys
// that are stored in key order walk in key order (#2629).
func TestPage_NeverOutOfKeyOrder(t *testing.T) {
	for _, limit := range []int{1, 2, 10} {
		idx := newTestStoragePebbleIndex(t, pagedTextConfig("order"))
		putAll(t, idx, "a", "v", "a\x00", "v")
		keys, err := walkKeys(t, idx, limit)
		if !errors.As(err, new(*PageUnsupportedError)) {
			t.Fatalf("limit %d: keys %q err = %v, want *PageUnsupportedError", limit, keys, err)
		}
		if len(keys) != 0 {
			t.Fatalf("limit %d: returned %q before refusing", limit, keys)
		}

		ok := newTestStoragePebbleIndex(t, pagedTextConfig("ok"))
		putAll(t, ok, "b", "v", "a\x01", "v", "a", "v", "\x00\x02", "v", "\x00\x01", "v")
		keys, err = walkKeys(t, ok, limit)
		if err != nil {
			t.Fatalf("limit %d: %v", limit, err)
		}
		want := []string{"\x00\x01", "\x00\x02", "a", "a\x01", "b"}
		if len(keys) != len(want) {
			t.Fatalf("limit %d: keys %q, want %q", limit, keys, want)
		}
		for i := range want {
			if keys[i] != want[i] {
				t.Fatalf("limit %d: keys %q, want %q", limit, keys, want)
			}
		}
	}

	// A position whose successor sorts before it in key order: refused.
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("resume"))
	putAll(t, idx, "a\x00", "v")
	page, err := idx.Page(nil, nil, nil, 1, nil)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	putAll(t, idx, "a", "v")
	if _, err := idx.Page(nil, nil, page.Position, 1, nil); !errors.As(err, new(*PageUnsupportedError)) {
		t.Fatalf("resume: err = %v, want *PageUnsupportedError", err)
	}
}
