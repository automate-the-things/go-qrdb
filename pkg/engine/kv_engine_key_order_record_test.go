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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	qrdberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// newKVKeyOrderRecordEngine opens a KV engine over memory storage holding
// two records whose name values differ in case only from the probes the
// tests make.
func newKVKeyOrderRecordEngine(t *testing.T) *KVEngine {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := NewKVEngine(stg)
	applyKVEntries(t, eng, []sm.Entry{
		kvPutEntry(1, "user:1", `{"name":"Alice"}`),
		kvPutEntry(2, "user:2", `{"name":"bob"}`),
	})
	return eng
}

// kvRevisedCreate is a create of by_name over the name field with opts.
func kvRevisedCreate(entry uint64, opts protocol.IndexCreateOptions) sm.Entry {
	cmd, _ := protocol.EncodeIndexCreateOpts("by_name", "name", opts)
	return sm.Entry{Index: entry, Cmd: cmd}
}

// kvStorageState is every key and value the engine's storage holds, index
// entries and catalog records included.
func kvStorageState(t *testing.T, eng *KVEngine) map[string]string {
	t.Helper()
	kvs, err := eng.scanAllKVs()
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	state := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		state[string(kv.Key)] = string(kv.Value)
	}
	return state
}

// kvCatalogRecord answers the catalog record of name, nil when absent.
func kvCatalogRecord(t *testing.T, eng *KVEngine, name string) []byte {
	t.Helper()
	record, err := eng.stg.Get(index.CatalogKey(name))
	if err != nil {
		t.Fatalf("catalog get: %v", err)
	}
	return record
}

// TestKVEngine_IndexCreate_KeyOrderRecordWritesCatalogAndEntries proves a
// text create of the revised form on the KV engine (go-qrdb#2677) records
// its definition in the index catalog with the entries it builds: the record
// decodes to the create applied, the case folding the create asked for
// answers a differently-cased probe, the record stays out of user key
// enumeration, and a drop removes it.
func TestKVEngine_IndexCreate_KeyOrderRecordWritesCatalogAndEntries(t *testing.T) {
	eng := newKVKeyOrderRecordEngine(t)
	revised := protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true, CaseInsensitive: true}

	res := applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, revised)})
	if len(res[0].Data) != 0 {
		t.Fatalf("revised create result = %q, want applied", res[0].Data)
	}
	record := kvCatalogRecord(t, eng, "by_name")
	if record == nil {
		t.Fatal("the revised create recorded no catalog entry")
	}
	name, field, opts, err := protocol.DecodeIndexCreateOpts(record)
	if err != nil {
		t.Fatalf("decode catalog record: %v", err)
	}
	if name != "by_name" || field != "name" || !opts.KeyOrderRecord || !opts.KeyOrder || !opts.CaseInsensitive {
		t.Fatalf("catalog record = (%q, %q, %+v), want the create applied", name, field, opts)
	}
	for _, probe := range []string{"alice", "ALICE", "Bob"} {
		if got := lookupIndex(t, eng, "by_name", probe); got != 1 {
			t.Errorf("lookup %q matched %d keys, want 1", probe, got)
		}
	}
	keys, err := eng.listKeys("")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	for _, k := range keys.([]string) {
		if index.IsCatalogKey([]byte(k)) {
			t.Errorf("user key enumeration lists the catalog record %q", k)
		}
	}

	// A revised create of the same definition over the recorded index is
	// a no-op and keeps the record.
	applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(4, revised)})
	if !bytes.Equal(kvCatalogRecord(t, eng, "by_name"), record) {
		t.Error("a repeated revised create changed the catalog record")
	}

	applyKVEntries(t, eng, []sm.Entry{{Index: 5, Cmd: mustEncode(protocol.EncodeIndexDrop("by_name"))}})
	if kvCatalogRecord(t, eng, "by_name") != nil {
		t.Error("the drop left the catalog record")
	}

	// A numeric create carrying the flag applies as one without it: no
	// catalog record.
	res = applyKVEntries(t, eng, []sm.Entry{{Index: 6, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_age", "age", protocol.IndexCreateOptions{Numeric: true, KeyOrderRecord: true}))}})
	if len(res[0].Data) != 0 {
		t.Fatalf("numeric create with the flag: result = %q, want applied", res[0].Data)
	}
	if _, built := eng.indexes["by_age"]; !built {
		t.Fatal("numeric create with the flag built no index")
	}
	if kvCatalogRecord(t, eng, "by_age") != nil {
		t.Error("a numeric create with the flag recorded a catalog entry")
	}
}

// newKVKeyOrderRecordEngineOver opens a KV engine over stg holding the two
// records newKVKeyOrderRecordEngine holds.
func newKVKeyOrderRecordEngineOver(t *testing.T, stg storage.Storage) *KVEngine {
	t.Helper()
	eng := NewKVEngine(stg)
	applyKVEntries(t, eng, []sm.Entry{
		kvPutEntry(1, "user:1", `{"name":"Alice"}`),
		kvPutEntry(2, "user:2", `{"name":"bob"}`),
	})
	return eng
}

// isInjected reports whether err carries a failure a failingStorage or a
// test hook injected.
func isInjected(err error, hook error) bool {
	var injected *injectedError
	return errors.As(err, &injected) || errors.Is(err, hook)
}

// TestKVEngine_IndexCreate_KeyOrderRecordFailedWriteLeavesNeither proves the
// revised create's catalog record and index entries commit together
// (go-qrdb#2677): a write that fails in the backfill or at a commit the
// storage refuses fails the Update and leaves storage exactly as it was --
// no catalog record, no index entry -- and leaves an index the create would
// have rebuilt published and answering over its entries.
func TestKVEngine_IndexCreate_KeyOrderRecordFailedWriteLeavesNeither(t *testing.T) {
	writeFailed := errors.New("injected write failure")
	failures := map[string]func(*failingStorage){
		"backfill insert": func(*failingStorage) {
			backfillStrictPutHook = func([]byte) error { return writeFailed }
		},
		"batch commit": func(fs *failingStorage) {
			fs.failBatchCommit = true
		},
	}
	revised := protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true, Unique: true}
	for name, fail := range failures {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(func() { backfillStrictPutHook = nil })
			open := func() (*KVEngine, *failingStorage) {
				stg := memory.NewStorage()
				t.Cleanup(func() { _ = stg.Close() })
				fs := &failingStorage{Storage: stg}
				return newKVKeyOrderRecordEngineOver(t, fs), fs
			}

			// A fresh name.
			eng, fs := open()
			before := kvStorageState(t, eng)
			fail(fs)
			err := eng.Update(context.Background(), []sm.Entry{kvRevisedCreate(3, revised)}, make([]sm.Result, 1))
			if !isInjected(err, writeFailed) {
				t.Fatalf("Update = %v, want the injected failure", err)
			}
			if after := kvStorageState(t, eng); !maps.Equal(before, after) {
				t.Fatalf("a failed revised create changed storage: %d keys before, %d after", len(before), len(after))
			}
			if _, built := eng.indexes["by_name"]; built {
				t.Fatal("a failed revised create published the index")
			}

			// An index built by a create without the flag.
			backfillStrictPutHook = nil
			eng, fs = open()
			applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, protocol.IndexCreateOptions{CaseInsensitive: true})})
			before = kvStorageState(t, eng)
			fail(fs)
			err = eng.Update(context.Background(), []sm.Entry{kvRevisedCreate(4, revised)}, make([]sm.Result, 1))
			if !isInjected(err, writeFailed) {
				t.Fatalf("Update over an index = %v, want the injected failure", err)
			}
			if after := kvStorageState(t, eng); !maps.Equal(before, after) {
				t.Fatalf("a failed revised rebuild changed storage: %d keys before, %d after", len(before), len(after))
			}
			if got := lookupIndex(t, eng, "by_name", "ALICE"); got != 1 {
				t.Fatalf("index after a failed revised rebuild matched %d keys, want 1", got)
			}

			// The same create, the failure gone, writes both.
			backfillStrictPutHook = nil
			fs.failBatchCommit = false
			applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(5, revised)})
			if kvCatalogRecord(t, eng, "by_name") == nil {
				t.Fatal("the revised rebuild recorded no catalog entry")
			}
			if got := lookupIndex(t, eng, "by_name", "alice"); got != 1 {
				t.Fatalf("revised rebuild: lookup alice matched %d keys, want 1", got)
			}
		})
	}
}

// wantPublishedMatchesCatalog fails t unless the definition eng publishes for
// name is the one its storage records: a catalog record is published with
// the revised form's marker and the record's text encoding, uniqueness and
// case folding; no record is published without the marker and, when prior
// is given, at prior's text encoding.
func wantPublishedMatchesCatalog(t *testing.T, eng *KVEngine, name string, prior *index.IndexConfig) {
	t.Helper()
	record := kvCatalogRecord(t, eng, name)
	idx, published := eng.indexes[name]
	if record == nil {
		if eng.indexKeyOrderRecord[name] {
			t.Fatalf("%s is published as recorded, but storage holds no catalog record", name)
		}
		if prior != nil {
			if !published {
				t.Fatalf("%s is not published", name)
			}
			if got := definitionOf(idx).TextEncoding; got != prior.TextEncoding {
				t.Fatalf("%s is published at text encoding %v, storage holds entries at %v", name, got, prior.TextEncoding)
			}
		}
		return
	}
	_, _, opts, err := protocol.DecodeIndexCreateOpts(record)
	if err != nil {
		t.Fatalf("decode catalog record: %v", err)
	}
	if !published || !eng.indexKeyOrderRecord[name] {
		t.Fatalf("storage records %s, but it is published=%v recorded=%v", name, published, eng.indexKeyOrderRecord[name])
	}
	def := definitionOf(idx)
	if def.TextEncoding != IndexCreateTextEncoding(opts) || def.Unique != opts.Unique || def.CaseSensitive == opts.CaseInsensitive {
		t.Fatalf("%s is published as %+v, storage records %+v", name, def, opts)
	}
}

// TestKVEngine_IndexCreate_KeyOrderRecordFailedCommitServesStorage proves a
// revised rebuild whose commit fails leaves the KV engine serving the index
// definition storage holds (go-qrdb#2677): the one it served before when
// storage refused the batch, the new one when storage applied the batch
// before failing (a failed sync), never the previous definition over the new
// entries. A lookup and a write after the failure answer and index under that
// definition, and the engine reopened over the storage answers the same.
func TestKVEngine_IndexCreate_KeyOrderRecordFailedCommitServesStorage(t *testing.T) {
	revised := protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true}
	modes := map[string]struct {
		fail    func(*failingStorage)
		applied bool
	}{
		"commit refused":         {fail: func(fs *failingStorage) { fs.failBatchCommit = true }},
		"commit applied, failed": {fail: func(fs *failingStorage) { fs.failBatchCommitApplied = true }, applied: true},
	}
	for mode, m := range modes {
		t.Run(mode, func(t *testing.T) {
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			fs := &failingStorage{Storage: stg}
			eng := newKVKeyOrderRecordEngineOver(t, fs)
			applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, protocol.IndexCreateOptions{CaseInsensitive: true})})
			previous := eng.indexes["by_name"]

			m.fail(fs)
			err := eng.Update(context.Background(), []sm.Entry{kvRevisedCreate(4, revised)}, make([]sm.Result, 1))
			if !isInjected(err, nil) {
				t.Fatalf("Update = %v, want the injected commit failure", err)
			}
			fs.failBatchCommit, fs.failBatchCommitApplied = false, false
			if replaced := eng.indexes["by_name"] != previous; replaced != m.applied {
				t.Fatalf("storage applied=%v, but the failed revised commit replaced the published index: %v", m.applied, replaced)
			}
			if eng.indexKeyOrderRecord["by_name"] != m.applied {
				t.Fatalf("storage applied=%v, but the engine marks the index recorded=%v", m.applied, eng.indexKeyOrderRecord["by_name"])
			}
			wantPublishedMatchesCatalog(t, eng, "by_name", nil)

			// A lookup and a write after the failure use the definition
			// storage holds: the write is indexed so that the engine reopened
			// over the storage finds it too.
			if got := lookupIndex(t, eng, "by_name", "ALICE"); got != 1 {
				t.Fatalf("after the failed revised commit, lookup ALICE matched %d keys, want 1", got)
			}
			applyKVEntries(t, eng, []sm.Entry{kvPutEntry(5, "user:3", `{"name":"Carol"}`)})
			if got := lookupIndex(t, eng, "by_name", "carol"); got != 1 {
				t.Fatalf("after the failed revised commit, a put is found by %d lookups of carol, want 1", got)
			}

			if err := eng.Close(context.Background()); err != nil {
				t.Fatalf("close: %v", err)
			}
			reopened := NewKVEngine(fs)
			t.Cleanup(func() { _ = reopened.Close(context.Background()) })
			wantPublishedMatchesCatalog(t, reopened, "by_name", nil)
			if !m.applied {
				// The index a create without the flag built is not
				// recorded, so the reopened engine holds none to answer.
				return
			}
			for _, probe := range []string{"ALICE", "carol"} {
				if got := lookupIndex(t, reopened, "by_name", probe); got != 1 {
					t.Fatalf("reopened after the failed revised commit, lookup %s matched %d keys, want 1", probe, got)
				}
			}
		})
	}
}

// TestKVEngine_IndexCreate_KeyOrderRecordRestoredOnReopen proves a catalog
// record the revised create writes on the KV engine is read back when the
// engine is reopened over its storage (go-qrdb#2677): the reopened engine
// publishes the recorded index with its definition and the index answers
// over the entries the create wrote.
func TestKVEngine_IndexCreate_KeyOrderRecordRestoredOnReopen(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := newKVKeyOrderRecordEngineOver(t, stg)
	revised := protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true, CaseInsensitive: true, Unique: true}
	if res := applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, revised)}); len(res[0].Data) != 0 {
		t.Fatalf("revised create result = %q, want applied", res[0].Data)
	}
	record := kvCatalogRecord(t, eng, "by_name")
	if record == nil {
		t.Fatal("the revised create recorded no catalog entry")
	}
	if err := eng.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}

	reopened := NewKVEngine(stg)
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	if !bytes.Equal(kvCatalogRecord(t, reopened, "by_name"), record) {
		t.Fatal("the reopened engine reads a different catalog record")
	}
	wantPublishedMatchesCatalog(t, reopened, "by_name", nil)
	if reopened.indexFields["by_name"] != "name" {
		t.Fatalf("restored field = %q, want name", reopened.indexFields["by_name"])
	}
	for _, probe := range []string{"alice", "BOB"} {
		if got := lookupIndex(t, reopened, "by_name", probe); got != 1 {
			t.Errorf("restored index: lookup %q matched %d keys, want 1", probe, got)
		}
	}
	// A put after the reopen is maintained by the restored index.
	applyKVEntries(t, reopened, []sm.Entry{kvPutEntry(4, "user:3", `{"name":"Carol"}`)})
	if got := lookupIndex(t, reopened, "by_name", "carol"); got != 1 {
		t.Errorf("restored index: lookup carol after a put matched %d keys, want 1", got)
	}
}

// TestKVEngine_IndexCreate_KeyOrderRecordUniqueDuplicatesRefused proves a
// unique text create of the revised form carrying KeyOrderUnique or
// UniqueStrict over records holding a value twice is refused as a conflict
// before anything is written (go-qrdb#2677): no index, no catalog record,
// storage unchanged.
func TestKVEngine_IndexCreate_KeyOrderRecordUniqueDuplicatesRefused(t *testing.T) {
	for name, opts := range map[string]protocol.IndexCreateOptions{
		"KeyOrderUnique": {KeyOrder: true, Catalog: true, KeyOrderRecord: true, KeyOrderUnique: true, Unique: true},
		"UniqueStrict":   {KeyOrder: true, Catalog: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true},
	} {
		t.Run(name, func(t *testing.T) {
			eng := newKVKeyOrderRecordEngine(t)
			applyKVEntries(t, eng, []sm.Entry{kvPutEntry(3, "user:3", `{"name":"bob"}`)})
			before := kvStorageState(t, eng)

			res := applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(4, opts)})
			if !bytes.HasPrefix(res[0].Data, protocol.EncodeAppError(protocol.AppErrorConflict, "")) {
				t.Fatalf("unique revised create over duplicates: result = %q, want a conflict refusal", res[0].Data)
			}
			if _, built := eng.indexes["by_name"]; built {
				t.Fatal("a refused revised create published the index")
			}
			if after := kvStorageState(t, eng); !maps.Equal(before, after) {
				t.Fatal("a refused revised create changed storage")
			}
		})
	}
}

// TestKVEngine_IndexCreate_KeyOrderRecordUniqueDuplicatesSkippedWithoutFlag
// proves a unique revised create without KeyOrderUnique -- the command form
// the release that introduced KeyOrderRecord proposes and applies -- over
// records holding a value twice is applied as that release applies it
// (go-qrdb#2752): the index is built, recorded and published, the first
// record of the duplicated value is indexed and the second skipped.
func TestKVEngine_IndexCreate_KeyOrderRecordUniqueDuplicatesSkippedWithoutFlag(t *testing.T) {
	eng := newKVKeyOrderRecordEngine(t)
	applyKVEntries(t, eng, []sm.Entry{kvPutEntry(3, "user:3", `{"name":"bob"}`)})

	res := applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(4, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true, Unique: true})})
	if len(res[0].Data) != 0 {
		t.Fatalf("unique revised create without KeyOrderUnique over duplicates: result = %q, want applied", res[0].Data)
	}
	if _, built := eng.indexes["by_name"]; !built {
		t.Fatal("the create without KeyOrderUnique did not publish the index")
	}
	if kvCatalogRecord(t, eng, "by_name") == nil {
		t.Fatal("the create without KeyOrderUnique wrote no catalog record")
	}
	if got := lookupIndex(t, eng, "by_name", "bob"); got != 1 {
		t.Fatalf("lookup bob matched %d keys, want 1: the second record of the value is skipped", got)
	}
	if got := lookupIndex(t, eng, "by_name", "Alice"); got != 1 {
		t.Fatalf("lookup Alice matched %d keys, want 1", got)
	}
}

// kvBackfillConflictOn sets backfillStrictPutHook to answer the insert of
// key with the unique conflict the index itself returns, past the duplicate
// refusal, and clears it when t ends.
func kvBackfillConflictOn(t *testing.T, key string) {
	t.Helper()
	backfillStrictPutHook = func(k []byte) error {
		if string(k) == key {
			return qrdberrors.Newf(qrdberrors.ErrConflict, "index.StoragePebbleIndex.checkUniqueConstraint",
				"unique constraint violation: field value already exists")
		}
		return nil
	}
	t.Cleanup(func() { backfillStrictPutHook = nil })
}

// TestKVEngine_IndexCreate_StrictBackfillConflictAborts proves a unique
// conflict the backfill of a revised unique create meets at insert time
// (writeRevisedIndex) aborts a create carrying UniqueStrict and is skipped
// for one without it, the command a release before the flag proposes and a
// historical log replays:
//
//   - strict over a fresh name: the Update fails with the conflict, nothing
//     is written and nothing published;
//   - strict over an index a create without the flag built, asking for
//     uniqueness or not (the retained definition's counts): the create
//     rebuilds it, the conflict fails the Update, and the prior index, its
//     entries and its catalog record survive, published and answering;
//   - without the flag: the Update succeeds, the conflicting entry is left
//     out and the index is recorded, unmarked strict.
func TestKVEngine_IndexCreate_StrictBackfillConflictAborts(t *testing.T) {
	lenient := protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true, CaseInsensitive: true, Unique: true}
	strict := func(unique bool) protocol.IndexCreateOptions {
		return protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true, CaseInsensitive: true, Unique: unique, UniqueStrict: true}
	}

	t.Run("strict fresh", func(t *testing.T) {
		eng := newKVKeyOrderRecordEngine(t)
		before := kvStorageState(t, eng)
		kvBackfillConflictOn(t, "user:2")
		err := eng.Update(context.Background(), []sm.Entry{kvRevisedCreate(3, strict(true))}, make([]sm.Result, 1))
		if !qrdberrors.Is(err, qrdberrors.ErrConflict) {
			t.Fatalf("Update = %v, want the backfill's unique conflict", err)
		}
		if after := kvStorageState(t, eng); !maps.Equal(before, after) {
			t.Fatalf("a failed strict create changed storage: %d keys before, %d after", len(before), len(after))
		}
		if _, built := eng.indexes["by_name"]; built || eng.indexUniqueStrict["by_name"] {
			t.Fatalf("a failed strict create published the index (%v) or marked it (%v)", built, eng.indexUniqueStrict["by_name"])
		}
	})

	for _, unique := range []bool{true, false} {
		t.Run(map[bool]string{true: "strict over prior, unique", false: "strict over prior, default"}[unique], func(t *testing.T) {
			eng := newKVKeyOrderRecordEngine(t)
			applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, lenient)})
			before := kvStorageState(t, eng)
			record := kvCatalogRecord(t, eng, "by_name")
			if record == nil || eng.indexUniqueStrict["by_name"] {
				t.Fatalf("the lenient build: record %q, marked strict %v; want a record, unmarked", record, eng.indexUniqueStrict["by_name"])
			}
			kvBackfillConflictOn(t, "user:2")
			err := eng.Update(context.Background(), []sm.Entry{kvRevisedCreate(4, strict(unique))}, make([]sm.Result, 1))
			if !qrdberrors.Is(err, qrdberrors.ErrConflict) {
				t.Fatalf("Update = %v, want the backfill's unique conflict", err)
			}
			backfillStrictPutHook = nil
			if after := kvStorageState(t, eng); !maps.Equal(before, after) {
				t.Fatalf("a failed strict rebuild changed storage: %d keys before, %d after", len(before), len(after))
			}
			if !bytes.Equal(kvCatalogRecord(t, eng, "by_name"), record) {
				t.Fatal("a failed strict rebuild changed the catalog record")
			}
			wantPublishedMatchesCatalog(t, eng, "by_name", nil)
			if eng.indexUniqueStrict["by_name"] {
				t.Fatal("a failed strict rebuild marked the index strict")
			}
			for _, probe := range []string{"ALICE", "Bob"} {
				if got := lookupIndex(t, eng, "by_name", probe); got != 1 {
					t.Fatalf("prior index after a failed strict rebuild: lookup %s matched %d keys, want 1", probe, got)
				}
			}
		})
	}

	t.Run("without the flag", func(t *testing.T) {
		stg := memory.NewStorage()
		t.Cleanup(func() { _ = stg.Close() })
		eng := newKVKeyOrderRecordEngineOver(t, stg)
		kvBackfillConflictOn(t, "user:2")
		res := applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, lenient)})
		backfillStrictPutHook = nil
		if len(res[0].Data) != 0 {
			t.Fatalf("create without the flag: result = %q, want applied", res[0].Data)
		}
		if got := lookupIndex(t, eng, "by_name", "alice"); got != 1 {
			t.Fatalf("lookup alice matched %d keys, want 1", got)
		}
		if got := lookupIndex(t, eng, "by_name", "bob"); got != 0 {
			t.Fatalf("lookup bob matched %d keys, want the conflicting entry skipped", got)
		}
		if kvCatalogRecord(t, eng, "by_name") == nil || eng.indexUniqueStrict["by_name"] {
			t.Fatalf("create without the flag: recorded %v, marked strict %v; want recorded, unmarked",
				kvCatalogRecord(t, eng, "by_name") != nil, eng.indexUniqueStrict["by_name"])
		}

		// The first strict create of its definition rebuilds the index whole
		// and records the flag, so a reopened engine restores the mark.
		applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(4, strict(false))})
		if got := lookupIndex(t, eng, "by_name", "bob"); got != 1 {
			t.Fatalf("after the strict rebuild, lookup bob matched %d keys, want 1", got)
		}
		if !eng.indexUniqueStrict["by_name"] {
			t.Fatal("the strict rebuild did not mark the index strict")
		}
		if err := eng.Close(context.Background()); err != nil {
			t.Fatalf("close: %v", err)
		}
		reopened := NewKVEngine(stg)
		t.Cleanup(func() { _ = reopened.Close(context.Background()) })
		if !reopened.indexUniqueStrict["by_name"] {
			t.Fatal("the reopened engine lost the strict mark the rebuild recorded")
		}
		wantPublishedMatchesCatalog(t, reopened, "by_name", nil)
	})
}
