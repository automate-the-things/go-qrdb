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
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// kvDropHarness applies index commands to a KV engine, numbering the
// entries itself.
type kvDropHarness struct {
	t     *testing.T
	eng   *KVEngine
	entry uint64
}

func (h *kvDropHarness) update(cmd []byte) error {
	h.entry++
	return h.eng.Update(context.Background(), []sm.Entry{{Index: h.entry, Cmd: cmd}}, make([]sm.Result, 1))
}

func (h *kvDropHarness) apply(what string, cmd []byte) {
	h.t.Helper()
	if err := h.update(cmd); err != nil {
		h.t.Fatalf("%s: %v", what, err)
	}
}

func (h *kvDropHarness) put(key, value string) {
	h.t.Helper()
	h.apply("put "+key, kvPutEntry(0, key, value).Cmd)
}

// create creates name over field; revised adds the catalog record of the
// revised form (KeyOrderRecord).
func (h *kvDropHarness) create(name, field string, revised bool) {
	h.t.Helper()
	opts := protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: revised}
	h.apply("create "+name, mustEncode(protocol.EncodeIndexCreateOpts(name, field, opts)))
}

func (h *kvDropHarness) pageKeys(name string) ([]string, error) {
	got, err := h.eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 10})
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, e := range got.(*index.Page).Entries {
		keys = append(keys, string(e.Key))
	}
	return keys, nil
}

func dropCmd(name string) []byte { return mustEncode(protocol.EncodeIndexDrop(name)) }

// TestIndexDrop_KVKeepsRecordsInDroppedRange proves a KV drop deletes only
// the entries the dropped index holds (#2625, Codex P0): a record whose key
// lies in the index's key range "idx:<name>:" is an ordinary record and
// outlives the drop of the index, as does every other record.
func TestIndexDrop_KVKeepsRecordsInDroppedRange(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	h := &kvDropHarness{t: t, eng: NewKVEngine(stg)}
	h.put("doc-1", `{"n":"x"}`)
	h.create("a", "n", true)
	// Records under a's key range, one in the form of an entry key; they
	// are written after the create, which clears its range.
	h.put("idx:a:note", `{"note":"kept"}`)
	h.put("idx:a:x:doc-9", `{"n":"y"}`)
	// A record at exactly the key of doc-1's entry in a: the drop deletes
	// the entry of doc-1, and must not delete the record that replaced it.
	exact := kvEntryKey(t, stg, "idx:a:", "doc-1")
	h.put(exact, `{"note":"collides"}`)

	h.apply("drop a", dropCmd("a"))
	for key, want := range map[string]string{
		"doc-1":         `{"n":"x"}`,
		"idx:a:note":    `{"note":"kept"}`,
		"idx:a:x:doc-9": `{"n":"y"}`,
		exact:           `{"note":"collides"}`,
	} {
		got, err := stg.Get([]byte(key))
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		if string(got) != want {
			t.Fatalf("record %s after the drop of a = %q, want %q", key, got, want)
		}
	}
	if _, live := h.eng.indexes["a"]; live {
		t.Fatal("the drop left index a published")
	}
}

// kvEntryKey returns the one key under prefix in stg naming the record key
// (an entry key is the term, the record key and its length), failing the
// test unless exactly one does.
func kvEntryKey(t *testing.T, stg storage.Storage, prefix, record string) string {
	t.Helper()
	it := stg.NewIterator(&storage.IteratorOptions{LowerBound: []byte(prefix), UpperBound: append([]byte(prefix), 0xff)})
	defer func() { _ = it.Close() }()
	var found []string
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if bytes.Contains(it.Key(), []byte(":"+record)) {
			found = append(found, string(it.Key()))
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("scan %q: %v", prefix, err)
	}
	if len(found) != 1 {
		t.Fatalf("entries of %s under %q = %q, want one", record, prefix, found)
	}
	return found[0]
}

// TestIndexDrop_KVRestageKeepsRecordAtEntryKey proves the restage of a live
// index sharing the dropped index's key range writes no entry over a stored
// record (#2625, Codex P0 kv_engine.go:2261): a record whose key is exactly
// that of the survivor's entry outlives the drop, unchanged.
func TestIndexDrop_KVRestageKeepsRecordAtEntryKey(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	h := &kvDropHarness{t: t, eng: NewKVEngine(stg)}
	// The records follow the creates, as a create clears its own range.
	h.create("a", "n", false)
	h.create("a:b", "m", true)
	// The entry of a for "b:z" lies in the key range of a:b.
	h.put("doc-3", `{"n":"b:z"}`)
	exact := kvEntryKey(t, stg, "idx:a:b:", "doc-3")
	h.put(exact, `{"note":"collides"}`)

	h.apply("drop a:b", dropCmd("a:b"))
	got, err := stg.Get([]byte(exact))
	if err != nil {
		t.Fatalf("get the record at the entry key: %v", err)
	}
	if string(got) != `{"note":"collides"}` {
		t.Fatalf("record at the entry key after the drop of a:b = %q, want it unchanged", got)
	}
}

// snapshotCountingStorage reports the iteration capability bounded asks for
// and counts the snapshots taken of it.
type snapshotCountingStorage struct {
	storage.Storage
	bounded   bool
	snapshots *int
}

func (s snapshotCountingStorage) IteratesBounded() bool { return s.bounded }

func (s snapshotCountingStorage) Snapshot() (storage.Snapshot, error) {
	*s.snapshots++
	return s.Storage.Snapshot()
}

// TestIndexPage_KVUnboundedStoreTakesNoSnapshot proves a KV page over a
// store that cannot read a bounded range is refused before a snapshot of
// the store is taken (#2625, Codex P1 kv_engine.go:2394), while a bounded
// store pages through one.
func TestIndexPage_KVUnboundedStoreTakesNoSnapshot(t *testing.T) {
	for _, bounded := range []bool{false, true} {
		mem := memory.NewStorage()
		t.Cleanup(func() { _ = mem.Close() })
		snapshots := 0
		h := &kvDropHarness{t: t, eng: NewKVEngine(snapshotCountingStorage{Storage: mem, bounded: bounded, snapshots: &snapshots})}
		h.create("a", "n", true)
		h.put("doc-1", `{"n":"x"}`)
		snapshots = 0

		keys, err := h.pageKeys("a")
		if bounded {
			if err != nil || !slices.Equal(keys, []string{"doc-1"}) || snapshots != 1 {
				t.Fatalf("page over a bounded store = %q, %v after %d snapshots; want [doc-1] after one", keys, err, snapshots)
			}
			continue
		}
		var unsupported *index.PageUnsupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("page over an unbounded store = %q, %v; want *index.PageUnsupportedError", keys, err)
		}
		if snapshots != 0 {
			t.Fatalf("page over an unbounded store took %d snapshots, want none", snapshots)
		}
	}
}

// TestIndexDrop_KVUnknownCommitRefusesUntilReopened proves a KV drop whose
// commit fails with an outcome storage cannot tell -- the catalog record
// cannot be read back -- puts the engine in the refusing state (#2625, Codex
// P1): every later write and index read is refused, and the engine opened
// again over the storage serves what storage holds.
func TestIndexDrop_KVUnknownCommitRefusesUntilReopened(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	fs := &failingStorage{Storage: stg}
	cs := &catalogReadFailingStorage{failingStorage: fs}
	eng := newKVKeyOrderRecordEngineOver(t, cs)
	applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true})})
	if kvCatalogRecord(t, eng, "by_name") == nil {
		t.Fatal("the revised create recorded no catalog entry")
	}

	// The commit applies the drop, then fails, and the catalog cannot be
	// read to tell.
	fs.failBatchCommitApplied, cs.armed = true, true
	err := eng.Update(context.Background(), []sm.Entry{{Index: 4, Cmd: dropCmd("by_name")}}, make([]sm.Result, 1))
	var unknown *revisedCommitError
	if !errors.As(err, &unknown) || !isInjected(err, nil) {
		t.Fatalf("drop with an unknown commit outcome = %v, want a *revisedCommitError carrying the injected failure", err)
	}
	fs.failBatchCommitApplied, cs.armed, cs.readFails = false, false, false

	before := kvStorageState(t, eng)
	results := make([]sm.Result, 1)
	if err := eng.Update(context.Background(), []sm.Entry{kvPutEntry(5, "user:3", `{"name":"Carol"}`)}, results); err == nil || results[0].Value != 1 {
		t.Fatalf("a put after an unknown drop commit = (%v, %+v), want refused", err, results[0])
	}
	if err := eng.PutWithIndexes([]byte("user:3"), []byte(`{"name":"Carol"}`)); err == nil {
		t.Fatal("PutWithIndexes after an unknown drop commit returned nil")
	}
	if err := eng.Update(context.Background(), []sm.Entry{{Index: 6, Cmd: dropCmd("by_name")}}, make([]sm.Result, 1)); err == nil {
		t.Fatal("a second drop after an unknown drop commit returned nil")
	}
	if after := kvStorageState(t, eng); !maps.Equal(before, after) {
		t.Fatal("a write after an unknown drop commit changed storage")
	}
	for name, query := range map[string]any{
		"IndexQueryRequest": index.IndexQueryRequest{IndexName: "by_name", Value: []byte("Alice")},
		"IndexScanRequest":  index.IndexScanRequest{IndexName: "by_name", Start: []byte("A"), End: []byte("z")},
		"IndexPageRequest":  index.IndexPageRequest{IndexName: "by_name", Limit: 10},
		"IndexListRequest":  index.IndexListRequest{},
	} {
		if got, err := eng.Lookup(context.Background(), query); err == nil {
			t.Errorf("%s after an unknown drop commit answered %v, want refused", name, got)
		}
	}

	if err := eng.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened := NewKVEngine(cs)
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	if reopened.restoreErr != nil {
		t.Fatalf("reopen: %v", reopened.restoreErr)
	}
	if _, live := reopened.indexes["by_name"]; live {
		t.Fatal("reopened over a drop storage applied, the engine restored by_name")
	}
	applyKVEntries(t, reopened, []sm.Entry{kvPutEntry(7, "user:3", `{"name":"Carol"}`)})
}

// TestIndexDrop_KVRestageFailureKeepsIndex proves a KV drop that cannot
// restage a live index sharing its key range fails before it commits
// (#2625, Codex P1): the drop returns the failure, storage is as it was,
// and the dropped index and the live one both still answer. The live index
// is one a create without the revised form built, which the drop before
// the fix restaged leniently, logging and skipping a failed entry.
func TestIndexDrop_KVRestageFailureKeepsIndex(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	h := &kvDropHarness{t: t, eng: NewKVEngine(stg)}
	// The records are written after both creates, since a create clears
	// its whole name range, entries of an index sharing it included.
	h.create("a", "n", false)
	h.create("a:b", "m", true)
	h.put("doc-1", `{"n":"x"}`)
	h.put("doc-2", `{"m":"y"}`)
	// The entry of a for "b:z" lies in the key range of a:b.
	h.put("doc-3", `{"n":"b:z"}`)

	putFailed := errors.New("injected restage failure")
	backfillStrictPutHook = func([]byte) error { return putFailed }
	t.Cleanup(func() { backfillStrictPutHook = nil })
	before := kvStorageState(t, h.eng)
	err := h.update(dropCmd("a:b"))
	backfillStrictPutHook = nil
	if !errors.Is(err, putFailed) {
		t.Fatalf("drop of a:b with a failing restage of a = %v, want the injected failure", err)
	}
	if after := kvStorageState(t, h.eng); !maps.Equal(before, after) {
		t.Fatalf("a failed drop changed storage: %d keys before, %d after", len(before), len(after))
	}
	if _, live := h.eng.indexes["a:b"]; !live {
		t.Fatal("a failed drop unpublished a:b")
	}
	if got := lookupIndex(t, h.eng, "a:b", "y"); got != 1 {
		t.Fatalf("a:b after a failed drop matched %d keys for y, want 1", got)
	}
	for _, probe := range []string{"x", "b:z"} {
		if got := lookupIndex(t, h.eng, "a", probe); got != 1 {
			t.Fatalf("a after a failed drop of a:b matched %d keys for %q, want 1", got, probe)
		}
	}

	// The failure gone, the drop applies and a keeps all of its entries.
	h.apply("drop a:b", dropCmd("a:b"))
	for _, probe := range []string{"x", "b:z"} {
		if got := lookupIndex(t, h.eng, "a", probe); got != 1 {
			t.Fatalf("a after the drop of a:b matched %d keys for %q, want 1", got, probe)
		}
	}
}

// TestIndexPage_KVRefusesLeftoverEntry proves a KV page refuses an entry no
// stored record gives the index (#2625, Codex P1): an entry written straight
// to storage, as a drop before the fix could leave one in a range the index
// shares, is never returned as the index's own.
func TestIndexPage_KVRefusesLeftoverEntry(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	h := &kvDropHarness{t: t, eng: NewKVEngine(stg)}
	h.put("doc-1", `{"n":"x"}`)
	h.put("doc-2", `{"n":"y"}`)
	h.create("a", "n", true)

	entries := map[string][]byte{}
	it := stg.NewIterator(&storage.IteratorOptions{LowerBound: []byte("idx:a:"), UpperBound: []byte("idx:a;")})
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		entries[string(it.Key())] = slices.Clone(it.Value())
	}
	_ = it.Close()
	if len(entries) != 2 {
		t.Fatalf("index a holds %d entries, want 2", len(entries))
	}
	if got, err := h.pageKeys("a"); err != nil || !slices.Equal(got, []string{"doc-1", "doc-2"}) {
		t.Fatalf("page a = (%q, %v), want [doc-1 doc-2]", got, err)
	}

	// doc-2 goes with its entry; the entry is then written back straight
	// to storage, so no stored record gives it to a.
	h.apply("delete doc-2", kvDeleteEntry(0, "doc-2").Cmd)
	for key, value := range entries {
		if err := stg.Set([]byte(key), value); err != nil {
			t.Fatalf("write entry %q: %v", key, err)
		}
	}
	_, err := h.pageKeys("a")
	var refused *index.PageUnsupportedError
	if !errors.As(err, &refused) {
		t.Fatalf("page a over a leftover entry: err = %v, want *index.PageUnsupportedError", err)
	}

	// An entry whose record holds another value is refused the same way.
	if err := stg.Set([]byte("doc-2"), []byte(`{"n":"other"}`)); err != nil {
		t.Fatalf("write doc-2: %v", err)
	}
	if _, err := h.pageKeys("a"); !errors.As(err, &refused) {
		t.Fatalf("page a over an entry its record does not give: err = %v, want *index.PageUnsupportedError", err)
	}

	// A create rebuilds the index, and the page answers again.
	h.apply("drop a", dropCmd("a"))
	h.create("a", "n", true)
	if got, err := h.pageKeys("a"); err != nil || !slices.Equal(got, []string{"doc-2", "doc-1"}) {
		t.Fatalf("page a rebuilt = (%q, %v), want [doc-2 doc-1]", got, err)
	}
}
