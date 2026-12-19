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
	"strings"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestIndexPage_RefusesUnboundedStorage: a backend whose iterators load their
// range before the first step (the file backend) is refused with
// *index.PageUnsupportedError before an iterator is opened, on both engines
// (#2629).
func TestIndexPage_RefusesUnboundedStorage(t *testing.T) {
	kvStg, err := file.New(t.TempDir())
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	t.Cleanup(func() { _ = kvStg.Close() })
	if storage.IteratesBounded(kvStg) {
		t.Fatal("the file backend reports bounded iterators")
	}
	mvccStg, err := file.New(t.TempDir())
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	t.Cleanup(func() { _ = mvccStg.Close() })
	mvccEng, err := NewMVCCEngine(mvccStg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = mvccEng.Close(context.Background()) })

	cases := map[string]valueTypeEngineCase{
		"KVEngine": {eng: NewKVEngine(kvStg), put: kvPutEntry},
		"MVCCEngine": {eng: mvccEng, put: func(idx uint64, key, value string) sm.Entry {
			return mvccPutEntry(idx, []byte(key), []byte(value), 0)
		}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			applyIndexCreate(t, c.eng, 1, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
			if err := c.eng.Update(context.Background(), []sm.Entry{c.put(2, "doc-1", `{"n":"a"}`)}, make([]sm.Result, 1)); err != nil {
				t.Fatalf("put: %v", err)
			}
			_, err := c.eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_n", Limit: 10})
			var ue *index.PageUnsupportedError
			if !errors.As(err, &ue) {
				t.Fatalf("err = %v, want *index.PageUnsupportedError", err)
			}
		})
	}
}

// TestIteratesBounded_Backends: the lazy backends and their snapshots report
// bounded iterators; a memory batch, which sorts its pending writes before
// the first step, and a reader without the capability do not (#2629).
func TestIteratesBounded_Backends(t *testing.T) {
	mem := memory.NewStorage()
	t.Cleanup(func() { _ = mem.Close() })
	if !storage.IteratesBounded(mem) {
		t.Error("memory storage: not bounded")
	}
	b := mem.Batch()
	t.Cleanup(func() { _ = b.Close() })
	if storage.IteratesBounded(b) {
		t.Error("memory batch: bounded")
	}
	snap, err := mem.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	if !storage.IteratesBounded(snap) {
		t.Error("memory snapshot: not bounded")
	}
	if storage.IteratesBounded(struct{ storage.Reader }{mem}) {
		t.Error("a reader without the capability reports bounded")
	}
}

// TestIndexPage_LegacyTextEncodingRefusedUntilRebuilt: a text index created
// without the key-order flag stores the raw value, which does not sort by
// value, so it is refused; re-created with the flag it is rebuilt and paged
// in value order, "a" before "a0" (#2629).
func TestIndexPage_LegacyTextEncodingRefusedUntilRebuilt(t *testing.T) {
	for name, c := range valueTypeEngines(t) {
		t.Run(name, func(t *testing.T) {
			applyIndexCreate(t, c.eng, 1, protocol.IndexCreateOptions{})
			if err := c.eng.Update(context.Background(), []sm.Entry{
				c.put(2, "doc-1", `{"n":"a0"}`),
				c.put(3, "doc-2", `{"n":"a"}`),
			}, make([]sm.Result, 2)); err != nil {
				t.Fatalf("put: %v", err)
			}
			_, err := c.eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_n", Limit: 10})
			var ue *index.PageUnsupportedError
			if !errors.As(err, &ue) {
				t.Fatalf("legacy index: err = %v, want *index.PageUnsupportedError", err)
			}

			applyIndexCreate(t, c.eng, 4, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
			got, err := c.eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_n", End: []byte("a0"), Limit: 10})
			if err != nil {
				t.Fatalf("rebuilt index: %v", err)
			}
			page := got.(*index.Page)
			if len(page.Entries) != 1 || page.Entries[0].Value != "a" {
				t.Fatalf("page below a0 = %+v, want the one entry a", page.Entries)
			}
		})
	}
}

// TestIndexPage_KVCompoundIndexUnsupported: a compound index registered by
// RegisterEntityType is listed by IndexList, so a page of it is refused with
// *index.PageUnsupportedError, not *index.NotFoundError (#2629).
func TestIndexPage_KVCompoundIndexUnsupported(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := NewKVEngine(stg)
	if err := eng.RegisterEntityType("sessions", []EntityIndex{
		{FieldNames: []string{"UserID", "DeviceID"}, JSONFieldNames: []string{"user_id", "device_id"}},
	}); err != nil {
		t.Fatalf("RegisterEntityType: %v", err)
	}
	if len(eng.compoundIndexes) != 1 {
		t.Fatalf("compound indexes = %d, want 1", len(eng.compoundIndexes))
	}
	var name string
	for n := range eng.compoundIndexes {
		name = n
	}
	_, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 1})
	var ue *index.PageUnsupportedError
	if !errors.As(err, &ue) {
		t.Fatalf("err = %v, want *index.PageUnsupportedError", err)
	}
	var nf *index.NotFoundError
	if errors.As(err, &nf) {
		t.Fatalf("err = %v, a known compound index reported missing", err)
	}
}

// TestIndexPage_RefusesOverlappingIndexNames: the entries of "a:b" lie in the
// key range of "a", and an entry of one can have the very key of an entry of
// the other, so once both exist a page of either is refused with
// *index.PageUnsupportedError and never returns the other's entries; an
// index whose name merely shares a prefix ("ab") does not overlap, on both
// engines.
func TestIndexPage_RefusesOverlappingIndexNames(t *testing.T) {
	for name, c := range valueTypeEngines(t) {
		t.Run(name, func(t *testing.T) {
			create := func(entry uint64, idxName, field string) {
				t.Helper()
				cmd := mustEncode(protocol.EncodeIndexCreateOpts(idxName, field, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))
				if err := c.eng.Update(context.Background(), []sm.Entry{{Index: entry, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
					t.Fatalf("create %s: %v", idxName, err)
				}
			}
			page := func(idxName string) (*index.Page, error) {
				got, err := c.eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: idxName, Limit: 10})
				if err != nil {
					return nil, err
				}
				return got.(*index.Page), nil
			}

			create(1, "a", "n")
			create(2, "ab", "m")
			if err := c.eng.Update(context.Background(), []sm.Entry{
				c.put(3, "doc-1", `{"n":"x"}`),
				c.put(4, "doc-2", `{"m":"y"}`),
			}, make([]sm.Result, 2)); err != nil {
				t.Fatalf("put: %v", err)
			}
			got, err := page("a")
			if err != nil || len(got.Entries) != 1 || string(got.Entries[0].Key) != "doc-1" {
				t.Fatalf("page a beside ab = %+v, err = %v; want doc-1 alone", got, err)
			}

			create(5, "a:b", "m")
			for _, n := range []string{"a", "a:b"} {
				got, err := page(n)
				var ue *index.PageUnsupportedError
				if !errors.As(err, &ue) || !strings.Contains(ue.Reason, "share a key range") {
					t.Fatalf("page %q beside the other = %+v, err = %v; want *index.PageUnsupportedError", n, got, err)
				}
			}
		})
	}
}

// readerOnlyIndex answers queries and scans through a caller's reader but
// has no page: it hides the PageFrom of the index it wraps.
type readerOnlyIndex struct {
	index.Index
	rb readerBoundIndex
}

func (r readerOnlyIndex) GetFrom(rd storage.Reader, fieldValue []byte) ([][]byte, error) {
	return r.rb.GetFrom(rd, fieldValue)
}

func (r readerOnlyIndex) ScanFrom(rd storage.Reader, start, end []byte) (map[string][][]byte, error) {
	return r.rb.ScanFrom(rd, start, end)
}

// TestIndexPage_MVCCIndexWithoutPage: paging is a capability apart from
// reading through a snapshot (#2625 F4). An MVCC index that answers queries
// and scans through a reader but cannot page still serves them, and a page of
// it is refused with *index.PageUnsupportedError, not *InvalidQueryError.
func TestIndexPage_MVCCIndexWithoutPage(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	applyIndexCreate(t, eng, 1, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
	if err := eng.Update(context.Background(), []sm.Entry{mvccPutEntry(2, []byte("doc-1"), []byte(`{"n":"a"}`), 0)}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("put: %v", err)
	}

	eng.indexMu.Lock()
	inner := eng.indexes["by_n"]
	rb, ok := inner.(readerBoundIndex)
	if !ok {
		eng.indexMu.Unlock()
		t.Fatalf("index by_n (%T) does not read through a reader", inner)
	}
	eng.indexes["by_n"] = readerOnlyIndex{Index: inner, rb: rb}
	eng.indexMu.Unlock()

	if _, err := eng.readerIndex("by_n"); err != nil {
		t.Fatalf("readerIndex of an index without a page: %v; queries and scans must not need one", err)
	}
	_, err = eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "by_n", Limit: 10})
	var ue *index.PageUnsupportedError
	if !errors.As(err, &ue) || ue.IndexName != "by_n" {
		t.Fatalf("page err = %v, want *index.PageUnsupportedError for by_n", err)
	}
}

// TestIndexPage_KVDroppedIndexEntries: a KV drop left its entries in storage,
// where a page of an index sharing their key range read them as its own
// (#2625 F2). A drop with no other index in its key range now clears them;
// one beside such an index leaves them, and a page of any index whose range
// holds them is refused with *index.PageUnsupportedError until a create
// clears that range.
func TestIndexPage_KVDroppedIndexEntries(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := NewKVEngine(stg)
	entry := uint64(0)
	apply := func(what string, cmd []byte) {
		t.Helper()
		entry++
		if err := eng.Update(context.Background(), []sm.Entry{{Index: entry, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	create := func(name, field string) {
		t.Helper()
		apply("create "+name, mustEncode(protocol.EncodeIndexCreateOpts(name, field, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})))
	}
	drop := func(name string) {
		t.Helper()
		apply("drop "+name, mustEncode(protocol.EncodeIndexDrop(name)))
	}
	page := func(name string) (*index.Page, error) {
		got, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 10})
		if err != nil {
			return nil, err
		}
		return got.(*index.Page), nil
	}
	stored := func(prefix string) int {
		t.Helper()
		it := stg.NewIterator(&storage.IteratorOptions{LowerBound: []byte(prefix), UpperBound: []byte(strings.TrimSuffix(prefix, ":") + ";"), OnlyKeys: true})
		defer func() { _ = it.Close() }()
		n := 0
		for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
			n++
		}
		return n
	}

	apply("put doc-1", kvPutEntry(0, "doc-1", `{"n":"x"}`).Cmd)
	apply("put doc-2", kvPutEntry(0, "doc-2", `{"m":"y"}`).Cmd)

	// No other index in its range: the drop clears its entries.
	create("c:d", "m")
	if n := stored("idx:c:d:"); n != 1 {
		t.Fatalf("c:d holds %d entries, want 1", n)
	}
	drop("c:d")
	if n := stored("idx:c:d:"); n != 0 {
		t.Fatalf("dropped c:d left %d entries in storage", n)
	}

	// Beside a: the entries of a:b stay, and a page of a is refused.
	create("a", "n")
	create("a:b", "m")
	drop("a:b")
	if n := stored("idx:a:b:"); n != 1 {
		t.Fatalf("a:b dropped beside a left %d entries, want its 1 kept", n)
	}
	got, err := page("a")
	var ue *index.PageUnsupportedError
	if !errors.As(err, &ue) || !strings.Contains(ue.Reason, `dropped index "a:b"`) {
		t.Fatalf("page a over the entries a:b left = %+v, err = %v; want *index.PageUnsupportedError", got, err)
	}

	// Dropping a clears its whole range; a created again pages doc-1 alone.
	drop("a")
	if n := stored("idx:a:"); n != 0 {
		t.Fatalf("dropped a left %d entries in storage", n)
	}
	create("a", "n")
	got, err = page("a")
	if err != nil || len(got.Entries) != 1 || string(got.Entries[0].Key) != "doc-1" {
		t.Fatalf("page a created again = %+v, err = %v; want doc-1 alone", got, err)
	}
}
