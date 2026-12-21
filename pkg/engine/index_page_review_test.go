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
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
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
// (#2625 F2). A drop now clears them with its catalog record, and rebuilds in
// the same batch every live index whose entries lie in the range it clears,
// so a page beside the drop returns the live index's entries, all of them,
// and nothing else, also once the engine is opened again over the storage
// (#2625, Codex P1 kv_engine.go:2172).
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
		apply("create "+name, mustEncode(protocol.EncodeIndexCreateOpts(name, field, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Catalog: true})))
	}
	drop := func(name string) {
		t.Helper()
		apply("drop "+name, mustEncode(protocol.EncodeIndexDrop(name)))
	}
	pageKeys := func(name string) []string {
		t.Helper()
		got, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 10})
		if err != nil {
			t.Fatalf("page %s: %v", name, err)
		}
		var keys []string
		for _, e := range got.(*index.Page).Entries {
			keys = append(keys, string(e.Key))
		}
		return keys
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
	// The entry of a for "b:z" lies in the key range of a:b.
	apply("put doc-3", kvPutEntry(0, "doc-3", `{"n":"b:z"}`).Cmd)

	// No other index in its range: the drop clears its entries.
	create("c:d", "m")
	if n := stored("idx:c:d:"); n != 1 {
		t.Fatalf("c:d holds %d entries, want 1", n)
	}
	drop("c:d")
	if n := stored("idx:c:d:"); n != 0 {
		t.Fatalf("dropped c:d left %d entries in storage", n)
	}

	// Beside a: the entries of a:b go, and a keeps all of its own, the one
	// in a:b's range included.
	create("a", "n")
	create("a:b", "m")
	drop("a:b")
	if got := pageKeys("a"); !slices.Equal(got, []string{"doc-3", "doc-1"}) {
		t.Fatalf("page a after the drop of a:b = %q, want [doc-3 doc-1]", got)
	}

	// Opened again over the storage, a is restored from its catalog record
	// and pages the same entries: nothing of a:b is left to read.
	eng = NewKVEngine(stg)
	if got := pageKeys("a"); !slices.Equal(got, []string{"doc-3", "doc-1"}) {
		t.Fatalf("page a reopened after the drop of a:b = %q, want [doc-3 doc-1]", got)
	}

	// Dropping a clears its whole range, and rebuilds a:b within it.
	create("a:b", "m")
	drop("a")
	if got := pageKeys("a:b"); !slices.Equal(got, []string{"doc-2"}) {
		t.Fatalf("page a:b after the drop of a = %q, want [doc-2]", got)
	}
	eng = NewKVEngine(stg)
	if got := pageKeys("a:b"); !slices.Equal(got, []string{"doc-2"}) {
		t.Fatalf("page a:b reopened after the drop of a = %q, want [doc-2]", got)
	}
	drop("a:b")
	if n := stored("idx:a:"); n != 0 {
		t.Fatalf("dropped a and a:b left %d entries in storage", n)
	}
}

// TestIndexPage_KVSameNameAcrossKinds: a single-field and a compound index of
// one name store their entries in one key range. A page of the single-field
// one is refused while the compound one lives, and its drop leaves the
// compound index every entry it holds (#2625, Codex P1 kv_engine.go:2163).
func TestIndexPage_KVSameNameAcrossKinds(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := NewKVEngine(stg)
	if err := eng.RegisterEntityType("sessions", []EntityIndex{
		{FieldNames: []string{"UserID", "DeviceID"}, JSONFieldNames: []string{"user_id", "device_id"}},
	}); err != nil {
		t.Fatalf("RegisterEntityType: %v", err)
	}
	const name = "sessions.UserID_DeviceID"
	if _, ok := eng.compoundIndexes[name]; !ok {
		t.Fatalf("compound index %q not registered", name)
	}
	apply := func(entry uint64, what string, cmd []byte) {
		t.Helper()
		if err := eng.Update(context.Background(), []sm.Entry{{Index: entry, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	apply(1, "create", mustEncode(protocol.EncodeIndexCreateOpts(name, "user_id", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})))
	apply(2, "put", kvPutEntry(0, "sessions/1", `{"user_id":"u","device_id":"d"}`).Cmd)
	query := func() [][]byte {
		t.Helper()
		got, err := eng.Lookup(context.Background(), index.CompoundIndexQueryRequest{IndexName: name, Values: [][]byte{[]byte("u"), []byte("d")}})
		if err != nil {
			t.Fatalf("compound query: %v", err)
		}
		return got.([][]byte)
	}
	if got := query(); len(got) != 1 || string(got[0]) != "sessions/1" {
		t.Fatalf("compound query before the drop = %q, want [sessions/1]", got)
	}

	_, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 10})
	var ue *index.PageUnsupportedError
	if !errors.As(err, &ue) || !strings.Contains(ue.Reason, "share a key range") {
		t.Fatalf("page of %q beside the compound index of its name: err = %v, want *index.PageUnsupportedError", name, err)
	}

	apply(3, "drop", mustEncode(protocol.EncodeIndexDrop(name)))
	if got := query(); len(got) != 1 || string(got[0]) != "sessions/1" {
		t.Fatalf("compound query after the drop of the single-field %q = %q, want [sessions/1]", name, got)
	}
}

// TestIndexPage_KVPagesBesideCreateAndDrop: a page, an index list and a
// query run beside the apply path, as LocalBackend.SyncRead runs them, while
// indexes are created and dropped. Run under -race: every read of the index
// maps is ordered with their changes (#2625, Codex P1 kv_engine.go:2203).
func TestIndexPage_KVPagesBesideCreateAndDrop(t *testing.T) {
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
	apply("put", kvPutEntry(0, "doc-1", `{"n":"x","m":"y"}`).Cmd)
	apply("create a", mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})))

	stop := make(chan struct{})
	readErr := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			for _, q := range []interface{}{
				index.IndexPageRequest{IndexName: "a", Limit: 10},
				index.IndexListRequest{},
				index.IndexQueryRequest{IndexName: "a", Value: []byte("x")},
			} {
				_, err := eng.Lookup(context.Background(), q)
				var ue *index.PageUnsupportedError
				if err != nil && !errors.As(err, &ue) {
					select {
					case readErr <- fmt.Errorf("%T: %w", q, err):
					default:
					}
				}
			}
		}
	}()
	for i := range 50 {
		other := fmt.Sprintf("a:%d", i)
		apply("create "+other, mustEncode(protocol.EncodeIndexCreateOpts(other, "m", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})))
		apply("drop "+other, mustEncode(protocol.EncodeIndexDrop(other)))
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-readErr:
		t.Fatalf("read beside create and drop: %v", err)
	default:
	}
}

// TestIndexPage_MVCCSurvivorOfOverlappingDrop: an MVCC drop clears the whole
// key range of its index, so a live index sharing it loses the entries it
// holds there. A page of that index is refused with
// *index.PageUnsupportedError naming the drop until the index is created
// again, which rebuilds it from the records (#2625, Codex P1
// mvcc_engine.go:1049).
func TestIndexPage_MVCCSurvivorOfOverlappingDrop(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	entry := uint64(0)
	apply := func(what string, e sm.Entry) {
		t.Helper()
		entry++
		e.Index = entry
		if err := eng.Update(context.Background(), []sm.Entry{e}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	create := func(name, field string) {
		t.Helper()
		apply("create "+name, sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts(name, field, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))})
	}
	drop := func(name string) {
		t.Helper()
		apply("drop "+name, sm.Entry{Cmd: mustEncode(protocol.EncodeIndexDrop(name))})
	}
	page := func(name string) ([]string, error) {
		got, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 10})
		if err != nil {
			return nil, err
		}
		var keys []string
		for _, e := range got.(*index.Page).Entries {
			keys = append(keys, string(e.Key))
		}
		return keys, nil
	}
	refused := func(name, dropped string) {
		t.Helper()
		got, err := page(name)
		var ue *index.PageUnsupportedError
		if !errors.As(err, &ue) || ue.IndexName != name || !strings.Contains(ue.Reason, fmt.Sprintf("drop of index %q", dropped)) {
			t.Fatalf("page %s after the drop of %s = %q, err = %v; want *index.PageUnsupportedError naming the drop", name, dropped, got, err)
		}
	}

	apply("put doc-1", mvccPutEntry(0, []byte("doc-1"), []byte(`{"n":"x"}`), 0))
	apply("put doc-2", mvccPutEntry(0, []byte("doc-2"), []byte(`{"m":"y"}`), 0))
	// The entry of a for "b:z" lies in the key range of a:b.
	apply("put doc-3", mvccPutEntry(0, []byte("doc-3"), []byte(`{"n":"b:z"}`), 0))

	create("a", "n")
	create("a:b", "m")
	drop("a:b")
	refused("a", "a:b")
	// A create of the same definition changes nothing and lifts nothing.
	create("a", "n")
	refused("a", "a:b")
	// Created again, a is rebuilt from the records and pages them all.
	drop("a")
	create("a", "n")
	if got, err := page("a"); err != nil || !slices.Equal(got, []string{"doc-3", "doc-1"}) {
		t.Fatalf("page a created again = %q, err = %v; want [doc-3 doc-1]", got, err)
	}

	// Dropping a clears all of a:b's entries: a:b is refused the same way.
	create("a:b", "m")
	drop("a")
	refused("a:b", "a")
	drop("a:b")
	create("a:b", "m")
	if got, err := page("a:b"); err != nil || !slices.Equal(got, []string{"doc-2"}) {
		t.Fatalf("page a:b created again = %q, err = %v; want [doc-2]", got, err)
	}
}

// boundedCommitFailingStorage is a commitFailingStorage that keeps the
// bounded iteration of the storage it wraps, so its indexes page.
type boundedCommitFailingStorage struct{ *commitFailingStorage }

func (s boundedCommitFailingStorage) IteratesBounded() bool {
	return storage.IteratesBounded(s.commitFailingStorage.Storage)
}

// A drop under the index-drop-restage feature clears the dropped index's key
// range in its batch and restages, in the same batch, every live index sharing that
// range, so the survivor pages every record it indexes -- after the drop,
// after a failed Update resyncs the indexes from the catalog, and after the
// engine is opened again over the same storage.
func TestIndexPage_MVCCDropRestagesSurvivor(t *testing.T) {
	stg := boundedCommitFailingStorage{&commitFailingStorage{Storage: memory.NewStorage()}}
	t.Cleanup(func() { _ = stg.Close() })
	open := func() *MVCCEngine {
		t.Helper()
		eng, err := NewMVCCEngine(stg)
		if err != nil {
			t.Fatalf("NewMVCCEngine: %v", err)
		}
		t.Cleanup(func() { _ = eng.Close(context.Background()) })
		return eng
	}
	eng := open()
	entry := uint64(0)
	update := func(e sm.Entry) error {
		entry++
		e.Index = entry
		return eng.Update(context.Background(), []sm.Entry{e}, make([]sm.Result, 1))
	}
	apply := func(what string, e sm.Entry) {
		t.Helper()
		if err := update(e); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	create := func(name, field string) {
		t.Helper()
		apply("create "+name, sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts(name, field, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))})
	}
	drop := func(name string) {
		t.Helper()
		apply("drop "+name, sm.Entry{Cmd: mustEncode(protocol.EncodeIndexDropOpts(name, protocol.IndexDropOptions{Catalog: true, Restage: true}))})
	}
	pages := func(when, name string, want ...string) {
		t.Helper()
		got, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 10})
		if err != nil {
			t.Fatalf("page %s %s: %v", name, when, err)
		}
		var keys []string
		for _, e := range got.(*index.Page).Entries {
			keys = append(keys, string(e.Key))
		}
		if !slices.Equal(keys, want) {
			t.Fatalf("page %s %s = %q; want %q", name, when, keys, want)
		}
	}
	resync := func() {
		t.Helper()
		stg.fail.Store(true)
		err := update(mvccPutEntry(0, []byte("doc-9"), []byte(`{"n":"q"}`), 0))
		stg.fail.Store(false)
		if !errors.Is(err, errCommitRefused) {
			t.Fatalf("update with a refused commit: err = %v; want errCommitRefused", err)
		}
	}

	apply("put doc-1", mvccPutEntry(0, []byte("doc-1"), []byte(`{"n":"x"}`), 0))
	apply("put doc-2", mvccPutEntry(0, []byte("doc-2"), []byte(`{"m":"y"}`), 0))
	// The entry of a for "b:z" lies in the key range of a:b.
	apply("put doc-3", mvccPutEntry(0, []byte("doc-3"), []byte(`{"n":"b:z"}`), 0))

	create("a", "n")
	create("a:b", "m")
	drop("a:b")
	pages("after the drop of a:b", "a", "doc-3", "doc-1")
	resync()
	pages("after a resync", "a", "doc-3", "doc-1")
	eng = open()
	pages("opened again", "a", "doc-3", "doc-1")

	// Dropping a clears all of a:b's entries; a:b is restaged the same way.
	create("a:b", "m")
	drop("a")
	pages("after the drop of a", "a:b", "doc-2")
	resync()
	pages("after a resync", "a:b", "doc-2")
	eng = open()
	pages("opened again", "a:b", "doc-2")
}

// A drop proposed without the index-drop-restage feature writes what a member
// that predates it writes: the clear of the dropped index's key range takes
// the survivor's entries there with it and nothing is restaged, so members
// of a mixed-version group keep the same keys. The survivor's pages are
// refused instead -- after the drop and after a failed Update resyncs the
// indexes from the catalog -- until a create rebuilds it.
func TestIndexPage_MVCCDropWithoutRestageKeepsTheOldForm(t *testing.T) {
	for _, restage := range []bool{false, true} {
		stg := boundedCommitFailingStorage{&commitFailingStorage{Storage: memory.NewStorage()}}
		t.Cleanup(func() { _ = stg.Close() })
		eng, err := NewMVCCEngine(stg)
		if err != nil {
			t.Fatalf("NewMVCCEngine: %v", err)
		}
		t.Cleanup(func() { _ = eng.Close(context.Background()) })
		entry := uint64(0)
		update := func(e sm.Entry) error {
			entry++
			e.Index = entry
			return eng.Update(context.Background(), []sm.Entry{e}, make([]sm.Result, 1))
		}
		apply := func(what string, e sm.Entry) {
			t.Helper()
			if err := update(e); err != nil {
				t.Fatalf("%s: %v", what, err)
			}
		}
		create := func(name, field string) {
			t.Helper()
			apply("create "+name, sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts(name, field, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))})
		}
		page := func() ([]string, error) {
			got, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "a", Limit: 10})
			if err != nil {
				return nil, err
			}
			var keys []string
			for _, e := range got.(*index.Page).Entries {
				keys = append(keys, string(e.Key))
			}
			return keys, nil
		}
		refused := func(when string) {
			t.Helper()
			keys, err := page()
			var unsupported *index.PageUnsupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("page of a %s = %q, %v; want *index.PageUnsupportedError", when, keys, err)
			}
		}
		pages := func(when string) {
			t.Helper()
			keys, err := page()
			if err != nil || !slices.Equal(keys, []string{"doc-3", "doc-1"}) {
				t.Fatalf("page of a %s = %q, %v; want [doc-3 doc-1]", when, keys, err)
			}
		}
		// heldByA reports whether storage holds an index entry naming doc-3.
		heldByA := func() bool {
			t.Helper()
			it := stg.NewIterator(&storage.IteratorOptions{LowerBound: []byte("idx:a:"), UpperBound: []byte("idx:a;")})
			defer func() { _ = it.Close() }()
			for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
				// An entry key is the term, the record key and its length.
				if bytes.Contains(it.Key(), []byte(":doc-3")) {
					return true
				}
			}
			if err := it.Error(); err != nil {
				t.Fatalf("scan index entries: %v", err)
			}
			return false
		}

		// The records follow the creates: a create clears its own key range,
		// which holds entries of a too (a separate issue).
		create("a", "n")
		create("a:b", "m")
		apply("put doc-1", mvccPutEntry(0, []byte("doc-1"), []byte(`{"n":"x"}`), 0))
		apply("put doc-2", mvccPutEntry(0, []byte("doc-2"), []byte(`{"m":"y"}`), 0))
		// The entry of a for "b:z" lies in the key range of a:b.
		apply("put doc-3", mvccPutEntry(0, []byte("doc-3"), []byte(`{"n":"b:z"}`), 0))
		if !heldByA() {
			t.Fatal("no index entry for doc-3 before the drop")
		}
		apply("drop a:b", sm.Entry{Cmd: mustEncode(protocol.EncodeIndexDropOpts("a:b", protocol.IndexDropOptions{Catalog: true, Restage: restage}))})
		if heldByA() != restage {
			t.Fatalf("restage=%v: entry of doc-3 held after the drop = %v", restage, !restage)
		}
		if restage {
			pages("after a restaging drop")
			continue
		}
		refused("after the drop of a:b")

		stg.fail.Store(true)
		err = update(mvccPutEntry(0, []byte("doc-9"), []byte(`{"m":"q"}`), 0))
		stg.fail.Store(false)
		if !errors.Is(err, errCommitRefused) {
			t.Fatalf("update with a refused commit: err = %v; want errCommitRefused", err)
		}
		refused("after a resync")

		apply("drop a", sm.Entry{Cmd: mustEncode(protocol.EncodeIndexDropOpts("a", protocol.IndexDropOptions{Catalog: true}))})
		create("a", "n")
		pages("created again")
	}
}
