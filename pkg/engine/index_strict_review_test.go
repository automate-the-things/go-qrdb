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

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// newStrictReviewEngine is an MVCC engine over fresh memory storage with a
// lessor.
func newStrictReviewEngine(t *testing.T) (*MVCCEngine, storage.Storage) {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg, WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	return eng, stg
}

// The strict rebuild of an unscoped unique index reads the whole keyspace:
// a record whose key begins with 0xFF, indexed by its ordinary put after a
// lenient build, keeps its entry through the first strict create, which
// clears the index and backfills it again, and the rebuilt index is marked.
func TestMVCCEngine_StrictRebuildKeepsKeysFromByteFF(t *testing.T) {
	eng, _ := newStrictReviewEngine(t)
	high := []byte("\xffuser/9")
	applyUnrefused(t, eng, [][]sm.Entry{
		{mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0)},
		{catalogCreate(t, 2, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})},
		{mvccPutEntry(3, high, []byte(`{"email":"z@example.com"}`), 0)},
	})
	wantEmailKeys(t, eng, "z@example.com", string(high))
	if eng.uniqueStrictMarked(catalogIdx) {
		t.Fatal("the lenient build is marked strict")
	}

	applyUnrefused(t, eng, [][]sm.Entry{
		{catalogCreate(t, 4, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})},
	})
	if !eng.uniqueStrictMarked(catalogIdx) {
		t.Fatal("the strict rebuild did not mark the index strict")
	}
	wantEmailKeys(t, eng, "z@example.com", string(high))
	wantEmailKeys(t, eng, "a@example.com", "user/1")

	// The 0xFF record's value is held: a second record of it is refused.
	results := make([]sm.Result, 1)
	if err := eng.Update(context.Background(), []sm.Entry{
		mvccPutEntry(5, []byte("user/2"), []byte(`{"email":"z@example.com"}`), 0),
	}, results); err != nil {
		t.Fatalf("put of the 0xFF record's value: %v", err)
	}
	if _, refused := protocol.DecodeAppError(results[0].Data); !refused {
		t.Fatalf("put of the 0xFF record's value = %+v, want a unique refusal", results[0])
	}
}

// TestMVCCEngine_StrictRebuildKeepsTheEmptyKey pins that an unscoped strict
// rebuild reads the record stored under the zero-length key: its entry is
// kept, and a second record of its value is refused (Codex round 11, PR
// #2711).
func TestMVCCEngine_StrictRebuildKeepsTheEmptyKey(t *testing.T) {
	eng, _ := newStrictReviewEngine(t)
	applyUnrefused(t, eng, [][]sm.Entry{
		{mvccPutEntry(1, []byte{}, []byte(`{"email":"e@example.com"}`), 0)},
		{mvccPutEntry(2, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0)},
		{catalogCreate(t, 3, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})},
	})
	if !eng.uniqueStrictMarked(catalogIdx) {
		t.Fatal("the strict build did not mark the index strict")
	}
	wantEmailKeys(t, eng, "e@example.com", "")

	results := make([]sm.Result, 1)
	if err := eng.Update(context.Background(), []sm.Entry{
		mvccPutEntry(4, []byte("user/2"), []byte(`{"email":"e@example.com"}`), 0),
	}, results); err != nil {
		t.Fatalf("put of the empty-key record's value: %v", err)
	}
	if _, refused := protocol.DecodeAppError(results[0].Data); !refused {
		t.Fatalf("put of the empty-key record's value = %+v, want a unique refusal", results[0])
	}
}

// TestMVCCEngine_NonUniqueCreateWithStrictFlagAppliesAsBefore pins that a
// create the service proposes with UniqueStrict whose applied definition is
// not unique -- the service sets the flag on every text create -- applies as
// one without it: the index is not marked strict and its backfill keeps the
// range a create without the flag reads (Codex round 11, PR #2711).
func TestMVCCEngine_NonUniqueCreateWithStrictFlagAppliesAsBefore(t *testing.T) {
	eng, _ := newStrictReviewEngine(t)
	applyUnrefused(t, eng, [][]sm.Entry{
		{mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0)},
		{mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"a@example.com"}`), 0)},
		{catalogCreate(t, 3, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true})},
	})
	if eng.uniqueStrictMarked(catalogIdx) {
		t.Fatal("a non-unique create is marked strict")
	}
	wantEmailKeys(t, eng, "a@example.com", "user/1", "user/2")
}

// TestMVCCEngine_NonUniqueStrictCreateRecordsNoStrictFlag proves a
// non-unique create carrying UniqueStrict records its definition without
// the flag, so the catalog keeps no record a decoder from before the flag
// refuses.
func TestMVCCEngine_NonUniqueStrictCreateRecordsNoStrictFlag(t *testing.T) {
	eng, stg := newStrictReviewEngine(t)
	applyUnrefused(t, eng, [][]sm.Entry{
		{mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0)},
		{catalogCreate(t, 2, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true})},
	})
	_, _, opts, err := protocol.DecodeIndexCreateOpts(catalogRecordOf(t, stg))
	if err != nil {
		t.Fatalf("decode catalog record: %v", err)
	}
	if opts.UniqueStrict || opts.Unique || !opts.KeyOrderRecord {
		t.Fatalf("catalog record of a non-unique strict create = %+v, want revised, without UniqueStrict", opts)
	}
}

// A rescope proposed before index-unique-strict was enabled -- no
// UniqueStrict -- that commits after a strict create keeps the index strict:
// the mark and the catalog record's flag stay, so a lease revoke later
// retracts an entry a put earlier in its own Update staged, and the
// revoked record's value is free again.
func TestMVCCEngine_DelayedRescopeKeepsStrictMark(t *testing.T) {
	for _, grouping := range []string{"separate", "shared"} {
		t.Run(grouping, func(t *testing.T) {
			eng, stg := newStrictReviewEngine(t)
			id := int64(applyLeaseCmd(t, eng, 1, mustEncode(protocol.EncodeLeaseGrant(60))).Value)
			applyUnrefused(t, eng, [][]sm.Entry{
				{mvccPutEntry(2, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0)},
				{catalogCreate(t, 3, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true, Rescope: true, KeyPrefix: "user/"})},
			})
			if !eng.uniqueStrictMarked(catalogIdx) {
				t.Fatal("the strict create did not mark the index strict")
			}

			rescope := catalogCreate(t, 4, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true, Rescope: true, KeyPrefix: "user/1"})
			put := mvccPutEntry(5, []byte("user/12"), []byte(`{"email":"c@example.com"}`), id)
			revoke := sm.Entry{Index: 6, Cmd: mustEncode(protocol.EncodeLeaseRevoke(id))}
			batches := [][]sm.Entry{{rescope}, {put, revoke}}
			if grouping == "shared" {
				batches = [][]sm.Entry{{rescope, put, revoke}}
			}
			applyUnrefused(t, eng, batches)

			if !eng.uniqueStrictMarked(catalogIdx) {
				t.Fatal("the delayed rescope cleared the strict mark")
			}
			record := catalogRecordOf(t, stg)
			if _, _, opts, err := protocol.DecodeIndexCreateOpts(record); err != nil || !opts.UniqueStrict || opts.KeyPrefix != "user/1" {
				t.Fatalf("catalog record after the rescope = %+v (%v), want the new scope with UniqueStrict", opts, err)
			}
			wantEmailKeys(t, eng, "c@example.com")
			wantEmailKeys(t, eng, "a@example.com", "user/1")

			results := make([]sm.Result, 1)
			if err := eng.Update(context.Background(), []sm.Entry{
				mvccPutEntry(7, []byte("user/13"), []byte(`{"email":"c@example.com"}`), 0),
			}, results); err != nil {
				t.Fatalf("put of the revoked record's value: %v", err)
			}
			if len(results[0].Data) != 0 {
				t.Fatalf("put of the revoked record's value = %+v, want success", results[0])
			}
			wantEmailKeys(t, eng, "c@example.com", "user/13")
		})
	}
}

// catalogRecordOf returns the committed index-catalog record of catalogIdx.
func catalogRecordOf(t *testing.T, stg storage.Storage) []byte {
	t.Helper()
	state := indexState(t, stg)
	for _, kv := range state {
		if i := bytes.IndexByte([]byte(kv), '='); i >= 0 && bytes.HasSuffix([]byte(kv[:i]), []byte(catalogIdx)) {
			return []byte(kv[i+1:])
		}
	}
	t.Fatal("no catalog record")
	return nil
}

// A revised unique create carrying UniqueStrict at the legacy text encoding
// (KeyOrder unset) backfills as the release before the flag does: a unique
// conflict its backfill meets -- one the normalized duplicate check cannot
// see -- skips the entry rather than fail the Update, and the index is not
// marked strict.
func TestKVEngine_IndexCreate_StrictFlagAtLegacyEncodingSkipsConflict(t *testing.T) {
	eng := newKVKeyOrderRecordEngine(t)
	kvBackfillConflictOn(t, "user:2")
	opts := protocol.IndexCreateOptions{Catalog: true, KeyOrderRecord: true, CaseInsensitive: true, Unique: true, UniqueStrict: true}
	res := applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, opts)})
	backfillStrictPutHook = nil
	if len(res[0].Data) != 0 {
		t.Fatalf("legacy-encoding create: result = %q, want applied", res[0].Data)
	}
	if got := lookupIndex(t, eng, "by_name", "alice"); got != 1 {
		t.Fatalf("lookup alice matched %d keys, want 1", got)
	}
	if got := lookupIndex(t, eng, "by_name", "bob"); got != 0 {
		t.Fatalf("lookup bob matched %d keys, want the conflicting entry skipped", got)
	}
	if eng.indexUniqueStrict["by_name"] {
		t.Fatal("a legacy-encoding build is marked strict")
	}
}
