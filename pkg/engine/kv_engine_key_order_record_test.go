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

// TestKVEngine_IndexCreate_KeyOrderRecordFailedCommitKeepsPrevious proves a
// revised rebuild whose commit fails leaves the KV engine serving the index
// definition it served before (go-qrdb#2677), whether the storage refused
// the batch or applied it before failing (a failed sync): the new definition
// is installed only by a commit that succeeded. The engine reopened over
// that storage publishes the definition storage holds.
func TestKVEngine_IndexCreate_KeyOrderRecordFailedCommitKeepsPrevious(t *testing.T) {
	revised := protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true}
	modes := map[string]func(*failingStorage){
		"commit refused":         func(fs *failingStorage) { fs.failBatchCommit = true },
		"commit applied, failed": func(fs *failingStorage) { fs.failBatchCommitApplied = true },
	}
	for mode, fail := range modes {
		t.Run(mode, func(t *testing.T) {
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			fs := &failingStorage{Storage: stg}
			eng := newKVKeyOrderRecordEngineOver(t, fs)
			applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, protocol.IndexCreateOptions{CaseInsensitive: true})})
			previous := eng.indexes["by_name"]
			prior := definitionOf(previous)

			fail(fs)
			err := eng.Update(context.Background(), []sm.Entry{kvRevisedCreate(4, revised)}, make([]sm.Result, 1))
			if !isInjected(err, nil) {
				t.Fatalf("Update = %v, want the injected commit failure", err)
			}
			fs.failBatchCommit, fs.failBatchCommitApplied = false, false
			if eng.indexes["by_name"] != previous {
				t.Fatal("a failed revised commit replaced the published index")
			}
			if eng.indexKeyOrderRecord["by_name"] {
				t.Fatal("a failed revised commit marked the index recorded")
			}
			if got := definitionOf(eng.indexes["by_name"]); got.TextEncoding != prior.TextEncoding || got.CaseSensitive != prior.CaseSensitive || got.Unique != prior.Unique {
				t.Fatalf("after a failed revised commit the index is published as %+v, want %+v", got, prior)
			}

			if err := eng.Close(context.Background()); err != nil {
				t.Fatalf("close: %v", err)
			}
			reopened := NewKVEngine(fs)
			t.Cleanup(func() { _ = reopened.Close(context.Background()) })
			wantPublishedMatchesCatalog(t, reopened, "by_name", nil)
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
// unique text create of the revised form over records holding a value twice
// is refused as a conflict before anything is written (go-qrdb#2677): no
// index, no catalog record, storage unchanged.
func TestKVEngine_IndexCreate_KeyOrderRecordUniqueDuplicatesRefused(t *testing.T) {
	eng := newKVKeyOrderRecordEngine(t)
	applyKVEntries(t, eng, []sm.Entry{kvPutEntry(3, "user:3", `{"name":"bob"}`)})
	before := kvStorageState(t, eng)

	res := applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(4, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true, Unique: true})})
	if !bytes.HasPrefix(res[0].Data, protocol.EncodeAppError(protocol.AppErrorConflict, "")) {
		t.Fatalf("unique revised create over duplicates: result = %q, want a conflict refusal", res[0].Data)
	}
	if _, built := eng.indexes["by_name"]; built {
		t.Fatal("a refused revised create published the index")
	}
	if after := kvStorageState(t, eng); !maps.Equal(before, after) {
		t.Fatal("a refused revised create changed storage")
	}
}
