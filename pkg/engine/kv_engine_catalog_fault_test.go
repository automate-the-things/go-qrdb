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

// deleteRefusingStorage refuses a direct Delete while refuse is set; batches
// pass through to the wrapped storage.
type deleteRefusingStorage struct {
	storage.Storage
	refuse bool
}

func (d *deleteRefusingStorage) Delete(key []byte) error {
	if d.refuse {
		return &injectedError{msg: "injected delete error"}
	}
	return d.Storage.Delete(key)
}

// IteratesBounded keeps the bounded iteration of the storage the wrapped
// failingStorage wraps, so the indexes of an engine over it page.
func (d *deleteRefusingStorage) IteratesBounded() bool {
	if fs, ok := d.Storage.(*failingStorage); ok {
		return storage.IteratesBounded(fs.Storage)
	}
	return storage.IteratesBounded(d.Storage)
}

// TestKVEngine_IndexCreate_NumericRecreateFailureKeepsCatalogWithEntries
// proves a numeric re-create of a text index the revised form recorded
// (go-qrdb#2677) never leaves the index catalog recording a definition whose
// entries it erased: whichever write fails, either the record is gone or the
// engine reopened over the storage restores an index that still answers
// over the records, and the engine marks the index recorded only while the
// record exists.
func TestKVEngine_IndexCreate_NumericRecreateFailureKeepsCatalogWithEntries(t *testing.T) {
	modes := map[string]func(*deleteRefusingStorage, *failingStorage){
		"catalog delete refused": func(d *deleteRefusingStorage, _ *failingStorage) { d.refuse = true },
		"batch delete refused":   func(_ *deleteRefusingStorage, fs *failingStorage) { fs.failBatchDelete = true },
		"batch commit refused":   func(_ *deleteRefusingStorage, fs *failingStorage) { fs.failBatchCommit = true },
		// The clear commits and still fails (a sync failing after the
		// write applied): the entries of the index the engine still
		// publishes are gone (#2625, Codex P1 kv_engine.go:1231).
		"batch commit applied, failed": func(_ *deleteRefusingStorage, fs *failingStorage) { fs.failBatchCommitApplied = true },
	}
	numeric := mustEncode(protocol.EncodeIndexCreateOpts("by_name", "name", protocol.IndexCreateOptions{Numeric: true}))
	for mode, fail := range modes {
		t.Run(mode, func(t *testing.T) {
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			fs := &failingStorage{Storage: stg}
			ds := &deleteRefusingStorage{Storage: fs}
			eng := newKVKeyOrderRecordEngineOver(t, ds)
			applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true, CaseInsensitive: true})})
			if kvCatalogRecord(t, eng, "by_name") == nil {
				t.Fatal("the revised create recorded no catalog entry")
			}

			fail(ds, fs)
			_ = eng.Update(context.Background(), []sm.Entry{{Index: 4, Cmd: numeric}}, make([]sm.Result, 1))
			ds.refuse, fs.failBatchDelete, fs.failBatchCommit, fs.failBatchCommitApplied = false, false, false, false

			// Whatever the failed write left, a page of the index the engine
			// publishes holds every entry its records give it or is refused:
			// never a short page reported whole. The numeric index, when the
			// re-create took, indexes no name.
			want := []string{"user:1", "user:2"}
			if eng.indexValueTypes["by_name"] == index.IndexValueTypeNumeric {
				want = nil
			}
			if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "by_name"); !refused && !slices.Equal(keys, want) {
				t.Fatalf("page of by_name after the failed re-create = %q, want %q or a refusal", keys, want)
			}

			if kvCatalogRecord(t, eng, "by_name") == nil {
				if eng.indexKeyOrderRecord["by_name"] {
					t.Fatal("the engine marks by_name recorded, but storage holds no catalog record")
				}
				return
			}
			if !eng.indexKeyOrderRecord["by_name"] {
				t.Fatal("storage records by_name, but the engine does not mark it recorded")
			}
			reopened := NewKVEngine(stg)
			t.Cleanup(func() { _ = reopened.Close(context.Background()) })
			for _, probe := range []string{"ALICE", "bob"} {
				if got := lookupIndex(t, reopened, "by_name", probe); got != 1 {
					t.Fatalf("the catalog records by_name, but its restored index matched %d keys for %q, want 1", got, probe)
				}
			}
		})
	}
}

// TestKVEngine_RestoreFailureRefusesEveryWrite proves a KV engine that could
// not restore the index catalog when it opened (go-qrdb#2677) reports the
// failure to an opener's Update with no entries, as sdk.NewEmbeddedKVStore
// checks it, and refuses every write -- the embedded store's direct put,
// delete and entity registration as well as Update -- leaving storage as
// it was.
func TestKVEngine_RestoreFailureRefusesEveryWrite(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	applyKVEntries(t, NewKVEngine(stg), []sm.Entry{kvPutEntry(1, "user:1", `{"name":"Alice"}`)})
	// A catalog record no create wrote: it does not decode, so restoring the
	// catalog fails.
	if err := stg.Set(index.CatalogKey("by_name"), []byte{0xff}); err != nil {
		t.Fatalf("seed catalog record: %v", err)
	}

	eng := NewKVEngine(stg)
	if eng.restoreErr == nil {
		t.Fatal("an undecodable catalog record did not fail the restore")
	}
	if err := eng.Update(context.Background(), nil, nil); err == nil {
		t.Fatal("Update with no entries reported no restore failure")
	}
	before := kvStorageState(t, eng)
	writes := map[string]func() error{
		"PutWithIndexes": func() error {
			return eng.PutWithIndexes([]byte("user:2"), []byte(`{"name":"bob"}`))
		},
		"DeleteWithIndexes": func() error {
			return eng.DeleteWithIndexes([]byte("user:1"))
		},
		"RegisterEntityType": func() error {
			return eng.RegisterEntityType("user", []EntityIndex{{FieldName: "Name", JSONFieldName: "name"}})
		},
		"Update": func() error {
			return eng.Update(context.Background(), []sm.Entry{kvPutEntry(2, "user:2", `{"name":"bob"}`)}, make([]sm.Result, 1))
		},
	}
	for name, write := range writes {
		if err := write(); err == nil {
			t.Errorf("%s over an engine whose restore failed returned nil", name)
		}
		if after := kvStorageState(t, eng); !maps.Equal(before, after) {
			t.Fatalf("%s over an engine whose restore failed changed storage", name)
		}
	}
}

// TestKVEngine_RestoreFailureRefusesIndexReads proves a KV engine that could
// not restore the index catalog when it opened (go-qrdb#2677) refuses every
// index query, scan and list with the restore failure rather than answer from
// an index set storage does not hold -- an empty list, or "not found" for an
// index the catalog records -- while a plain key read, which no index serves,
// still answers.
func TestKVEngine_RestoreFailureRefusesIndexReads(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	applyKVEntries(t, NewKVEngine(stg), []sm.Entry{kvPutEntry(1, "user:1", `{"name":"Alice"}`)})
	if err := stg.Set(index.CatalogKey("by_name"), []byte{0xff}); err != nil {
		t.Fatalf("seed catalog record: %v", err)
	}

	eng := NewKVEngine(stg)
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	if eng.restoreErr == nil {
		t.Fatal("an undecodable catalog record did not fail the restore")
	}
	reads := map[string]any{
		"IndexQueryRequest":         index.IndexQueryRequest{IndexName: "by_name", Value: []byte("Alice")},
		"IndexScanRequest":          index.IndexScanRequest{IndexName: "by_name", Start: []byte("A"), End: []byte("z")},
		"IndexPageRequest":          index.IndexPageRequest{IndexName: "by_name", Limit: 10},
		"IndexListRequest":          index.IndexListRequest{},
		"CompoundIndexQueryRequest": index.CompoundIndexQueryRequest{IndexName: "by_name", Values: [][]byte{[]byte("Alice")}},
		"CompoundIndexScanRequest":  index.CompoundIndexScanRequest{IndexName: "by_name", PrefixValues: [][]byte{[]byte("Alice")}},
	}
	for name, query := range reads {
		got, err := eng.Lookup(context.Background(), query)
		if !errors.Is(err, eng.restoreErr) {
			t.Errorf("%s over an engine whose restore failed = (%v, %v), want the restore failure", name, got, err)
		}
	}
	if got, err := eng.Lookup(context.Background(), []byte("user:1")); err != nil || got == nil {
		t.Fatalf("a key read over an engine whose restore failed = (%v, %v), want the stored value", got, err)
	}
}

// catalogReadFailingStorage fails every read of the index catalog once a
// batch commit ran while armed, so a failed revised commit's outcome cannot
// be read back from storage.
type catalogReadFailingStorage struct {
	*failingStorage
	armed, readFails bool
}

func (s *catalogReadFailingStorage) Batch() storage.Batch {
	return &readFailArmingBatch{Batch: s.failingStorage.Batch(), s: s}
}

func (s *catalogReadFailingStorage) Get(key []byte) ([]byte, error) {
	if s.readFails && bytes.Equal(key, index.CatalogKey("by_name")) {
		return nil, &injectedError{msg: "injected catalog read error"}
	}
	return s.failingStorage.Get(key)
}

// readFailArmingBatch makes its storage's catalog reads fail once it commits
// while the storage is armed.
type readFailArmingBatch struct {
	storage.Batch
	s *catalogReadFailingStorage
}

func (b *readFailArmingBatch) Commit() error {
	err := b.Batch.Commit()
	if b.s.armed {
		b.s.readFails = true
	}
	return err
}

// TestKVEngine_IndexCreate_KeyOrderRecordUnknownCommitRefuses proves a
// revised rebuild whose commit fails with an outcome storage cannot tell --
// the catalog record cannot be read back -- puts the KV engine in the
// refusing state (go-qrdb#2677): every later write and index read is refused,
// none applies or answers under either definition, and storage is left as
// the failed commit left it. The engine opened again over the storage serves
// the definition storage holds.
func TestKVEngine_IndexCreate_KeyOrderRecordUnknownCommitRefuses(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	fs := &failingStorage{Storage: stg}
	cs := &catalogReadFailingStorage{failingStorage: fs}
	eng := newKVKeyOrderRecordEngineOver(t, cs)
	applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, protocol.IndexCreateOptions{CaseInsensitive: true})})

	fs.failBatchCommitApplied, cs.armed = true, true
	err := eng.Update(context.Background(), []sm.Entry{kvRevisedCreate(4, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true})}, make([]sm.Result, 1))
	if !isInjected(err, nil) {
		t.Fatalf("Update = %v, want the injected commit failure", err)
	}
	fs.failBatchCommitApplied, cs.armed, cs.readFails = false, false, false

	before := kvStorageState(t, eng)
	results := make([]sm.Result, 1)
	if err := eng.Update(context.Background(), []sm.Entry{kvPutEntry(5, "user:3", `{"name":"Carol"}`)}, results); err == nil || results[0].Value != 1 {
		t.Fatalf("a put after an unknown revised commit = (%v, %+v), want refused", err, results[0])
	}
	if err := eng.PutWithIndexes([]byte("user:3"), []byte(`{"name":"Carol"}`)); err == nil {
		t.Fatal("PutWithIndexes after an unknown revised commit returned nil")
	}
	if after := kvStorageState(t, eng); !maps.Equal(before, after) {
		t.Fatal("a write after an unknown revised commit changed storage")
	}
	for name, query := range map[string]any{
		"IndexQueryRequest": index.IndexQueryRequest{IndexName: "by_name", Value: []byte("alice")},
		"IndexScanRequest":  index.IndexScanRequest{IndexName: "by_name", Start: []byte("a"), End: []byte("z")},
		"IndexPageRequest":  index.IndexPageRequest{IndexName: "by_name", Limit: 10},
		"IndexListRequest":  index.IndexListRequest{},
	} {
		if got, err := eng.Lookup(context.Background(), query); err == nil {
			t.Errorf("%s after an unknown revised commit answered %v, want refused", name, got)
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
	wantPublishedMatchesCatalog(t, reopened, "by_name", nil)
	if got := lookupIndex(t, reopened, "by_name", "ALICE"); got != 1 {
		t.Fatalf("reopened after an unknown revised commit, lookup ALICE matched %d keys, want 1", got)
	}
}
