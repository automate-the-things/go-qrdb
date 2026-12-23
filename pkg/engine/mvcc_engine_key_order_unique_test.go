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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestMVCCEngine_RevisedUniqueCreateOverDuplicatesRefused proves a unique
// value-ordered create of the revised form carrying KeyOrderUnique or
// UniqueStrict over records that hold a value twice is refused (go-qrdb#2677): it answers a conflict, writes neither an
// index nor a catalog record, and the put staged ahead of it in the same
// Update still commits. Before the fix the backfill skipped the second
// record and built a unique index that did not index it.
func TestMVCCEngine_RevisedUniqueCreateOverDuplicatesRefused(t *testing.T) {
	for name, opts := range map[string]protocol.IndexCreateOptions{
		"KeyOrderUnique": {KeyPrefix: "user/", Unique: true, KeyOrder: true, KeyOrderRecord: true, KeyOrderUnique: true},
		"UniqueStrict":   {KeyPrefix: "user/", Unique: true, KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true},
	} {
		t.Run(name, func(t *testing.T) { mvccRevisedUniqueCreateOverDuplicatesRefused(t, opts) })
	}
}

// mvccRevisedUniqueCreateOverDuplicatesRefused runs
// TestMVCCEngine_RevisedUniqueCreateOverDuplicatesRefused for one unique
// revised create, opts, that refuses duplicates.
func mvccRevisedUniqueCreateOverDuplicatesRefused(t *testing.T, opts protocol.IndexCreateOptions) {
	t.Helper()
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()
	eng := openCatalogEngine(t, stg)

	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
	})
	// The duplicate is staged by an earlier entry of the create's Update.
	results := applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"a@example.com"}`), 0),
		catalogCreate(t, 3, opts),
	})
	// The put ahead of the refused create committed: a read at the
	// snapshot after the Update answers it.
	if len(results[0].Data) != 0 {
		t.Fatalf("put ahead of the create: result = %q, want applied", results[0].Data)
	}
	wantMVCCValue(t, eng, "user/2", `{"email":"a@example.com"}`)
	if !bytes.HasPrefix(results[1].Data, protocol.EncodeAppError(protocol.AppErrorConflict, "")) {
		t.Fatalf("unique revised create over duplicates: result = %q, want a conflict refusal", results[1].Data)
	}
	wantIndexNotFound(t, eng)
	if keys := catalogKeys(t, stg); len(keys) != 0 {
		t.Fatalf("a refused create wrote catalog keys %q", keys)
	}
	for _, k := range allKeys(t, stg) {
		if bytes.Contains([]byte(k), []byte(catalogIdx)) {
			t.Fatalf("a refused create wrote index key %q", k)
		}
	}
	eng = reopenCatalogEngine(t, eng, stg)
	wantIndexNotFound(t, eng)

	// Without the duplicate the same create builds the index.
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(4, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0),
		catalogCreate(t, 5, opts),
	})
	wantEmailKeys(t, eng, "a@example.com", "user/1")
	wantEmailKeys(t, eng, "b@example.com", "user/2")
}

// TestMVCCEngine_RevisedUniqueCreateOverDuplicatesSkippedWithoutFlag proves
// a unique revised create without KeyOrderUnique -- the command form the
// release that introduced KeyOrderRecord proposes and applies -- over
// records that hold a value twice is applied as that release applies it
// (go-qrdb#2752): the index is built and recorded, the first record of the
// duplicated value is indexed and the second skipped, and a reopened engine
// restores the same index from its catalog record.
func TestMVCCEngine_RevisedUniqueCreateOverDuplicatesSkippedWithoutFlag(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()
	eng := openCatalogEngine(t, stg)

	results := applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
		mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"a@example.com"}`), 0),
		catalogCreate(t, 3, protocol.IndexCreateOptions{KeyPrefix: "user/", Unique: true, KeyOrder: true, KeyOrderRecord: true}),
	})
	if bytes.HasPrefix(results[2].Data, protocol.EncodeAppError(protocol.AppErrorConflict, "")) {
		t.Fatalf("unique revised create without KeyOrderUnique over duplicates: result = %q, want applied", results[2].Data)
	}
	wantEmailKeys(t, eng, "a@example.com", "user/1")
	if keys := catalogKeys(t, stg); len(keys) != 1 {
		t.Fatalf("catalog keys %q, want the one record of the created index", keys)
	}
	eng = reopenCatalogEngine(t, eng, stg)
	wantEmailKeys(t, eng, "a@example.com", "user/1")
}

// wantMVCCValue fails t unless key reads back as want at eng's latest
// committed revision.
func wantMVCCValue(t *testing.T, eng *MVCCEngine, key, want string) {
	t.Helper()
	got, err := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte(key)})
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	kv, ok := got.(*service.KeyValue)
	if !ok || kv == nil {
		t.Fatalf("get %s = %#v, want the committed record", key, got)
	}
	if string(kv.Value) != want {
		t.Fatalf("get %s = %q, want %q", key, kv.Value, want)
	}
}
