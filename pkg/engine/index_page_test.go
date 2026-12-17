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
	"errors"
	"fmt"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// countingStorage counts the index entries its iterators position on.
type countingStorage struct {
	storage.Storage
	reads *int
}

// IteratesBounded forwards the wrapped storage's capability.
func (c countingStorage) IteratesBounded() bool { return storage.IteratesBounded(c.Storage) }

func (c countingStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &countingIterator{Iterator: c.Storage.NewIterator(opts), reads: c.reads}
}

type countingIterator struct {
	storage.Iterator
	reads *int
}

func (it *countingIterator) SeekToFirst() bool {
	ok := it.Iterator.SeekToFirst()
	if ok {
		*it.reads++
	}
	return ok
}

func (it *countingIterator) Next() bool {
	ok := it.Iterator.Next()
	if ok {
		*it.reads++
	}
	return ok
}

// TestIndexPage_ReadsAtMostLimitPlusOne: a page of 10 over 100,000 matches
// reads at most 11 index entries, counted at the iterator (SPEC row
// index-paging).
func TestIndexPage_ReadsAtMostLimitPlusOne(t *testing.T) {
	reads := 0
	base := memory.NewStorage()
	t.Cleanup(func() { _ = base.Close() })
	eng := NewKVEngine(countingStorage{Storage: base, reads: &reads})
	applyIndexCreate(t, eng, 1, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})

	const n = 100000
	entries := make([]sm.Entry, n)
	for i := range entries {
		entries[i] = kvPutEntry(uint64(i+2), fmt.Sprintf("doc-%06d", i), `{"n":"same"}`)
	}
	if err := eng.Update(context.Background(), entries, make([]sm.Result, n)); err != nil {
		t.Fatalf("put: %v", err)
	}

	reads = 0
	got, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_n", Limit: 10})
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	page := got.(*index.Page)
	if len(page.Entries) != 10 || !page.More {
		t.Fatalf("page: %d entries, more=%v; want 10 entries and more", len(page.Entries), page.More)
	}
	if reads > 11 {
		t.Fatalf("a page of 10 read %d index entries, want at most 11", reads)
	}

	reads = 0
	if _, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_n", After: page.Position, Limit: 10}); err != nil {
		t.Fatalf("second page: %v", err)
	}
	if reads > 11 {
		t.Fatalf("the second page of 10 read %d index entries, want at most 11", reads)
	}
}

// TestIndexPage_WalkEachEntryOnce walks an index page by page while other
// records are written between pages, and checks every record that exists
// throughout the walk comes back exactly once, in value then key order.
func TestIndexPage_WalkEachEntryOnce(t *testing.T) {
	for name, c := range valueTypeEngines(t) {
		t.Run(name, func(t *testing.T) {
			applyIndexCreate(t, c.eng, 1, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
			var entries []sm.Entry
			for i := 0; i < 25; i++ {
				entries = append(entries, c.put(uint64(i+2), fmt.Sprintf("doc-%02d", i), fmt.Sprintf(`{"n":"v%d"}`, i%5)))
			}
			if err := c.eng.Update(context.Background(), entries, make([]sm.Result, len(entries))); err != nil {
				t.Fatalf("put: %v", err)
			}

			seen := map[string]int{}
			var order []index.PageEntry
			var after []byte
			next := uint64(100)
			for pages := 0; ; pages++ {
				if pages > 10 {
					t.Fatal("walk did not end")
				}
				got, err := c.eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_n", After: after, Limit: 4})
				if err != nil {
					t.Fatalf("page %d: %v", pages, err)
				}
				page := got.(*index.Page)
				for _, e := range page.Entries {
					seen[string(e.Key)]++
					order = append(order, e)
				}
				// A write between pages, before and after the position.
				if err := c.eng.Update(context.Background(), []sm.Entry{
					c.put(next, fmt.Sprintf("new-%d", next), `{"n":"v0"}`),
					c.put(next+1, fmt.Sprintf("new-%d", next+1), `{"n":"v9"}`),
				}, make([]sm.Result, 2)); err != nil {
					t.Fatalf("write between pages: %v", err)
				}
				next += 2
				if !page.More {
					break
				}
				after = page.Position
			}
			for i := 0; i < 25; i++ {
				if k := fmt.Sprintf("doc-%02d", i); seen[k] != 1 {
					t.Errorf("%s returned %d times, want once", k, seen[k])
				}
			}
			for k, n := range seen {
				if n != 1 {
					t.Errorf("%s returned %d times, want once", k, n)
				}
			}
			for i := 1; i < len(order); i++ {
				a, b := order[i-1], order[i]
				if a.Value > b.Value || (a.Value == b.Value && string(a.Key) >= string(b.Key)) {
					t.Fatalf("entry %d (%s,%s) does not follow (%s,%s)", i, b.Value, b.Key, a.Value, a.Key)
				}
			}
		})
	}
}

// TestIndexPage_Refusals: a limit of zero or above the maximum, a position
// that is not one of the index, and an unknown index are refused with typed
// errors.
func TestIndexPage_Refusals(t *testing.T) {
	for name, c := range valueTypeEngines(t) {
		t.Run(name, func(t *testing.T) {
			applyIndexCreate(t, c.eng, 1, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
			for _, limit := range []int{0, -1, index.MaxPageLimit + 1} {
				_, err := c.eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_n", Limit: limit})
				var le *index.PageLimitError
				if !errors.As(err, &le) {
					t.Fatalf("limit %d: err = %v, want *index.PageLimitError", limit, err)
				}
			}
			_, err := c.eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_n", After: []byte("x"), Limit: 1})
			var pe *index.InvalidPagePositionError
			if !errors.As(err, &pe) {
				t.Fatalf("bad position: err = %v, want *index.InvalidPagePositionError", err)
			}
			_, err = c.eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "missing", Limit: 1})
			var nf *index.NotFoundError
			if !errors.As(err, &nf) {
				t.Fatalf("unknown index: err = %v, want *index.NotFoundError", err)
			}
		})
	}
}
