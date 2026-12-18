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
	"maps"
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
			ds.refuse, fs.failBatchDelete, fs.failBatchCommit = false, false, false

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
