// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package engine

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	qrdberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestMVCCEngine_RevisedBackfillErrorFailsCreate: a revised-form ordered text
// create backfills strictly, so an insert error during that backfill fails the
// Update and the batch commits nothing: no catalog record, no served index and
// no revised-form mark.
func TestMVCCEngine_RevisedBackfillErrorFailsCreate(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := openCatalogEngine(t, stg)
	if err := eng.Update(context.Background(), []sm.Entry{
		mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
	}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("put: %v", err)
	}

	before := storageState(t, stg)
	putFailed := errors.New("injected backfill insert failure")
	backfillStrictPutHook = func([]byte) error { return putFailed }
	t.Cleanup(func() { backfillStrictPutHook = nil })

	err := eng.Update(context.Background(), []sm.Entry{
		catalogCreate(t, 2, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}),
	}, make([]sm.Result, 1))
	if !errors.Is(err, putFailed) {
		t.Fatalf("Update = %v, want the injected backfill error", err)
	}
	backfillStrictPutHook = nil
	if after := storageState(t, stg); !maps.Equal(before, after) {
		t.Fatalf("the failed create changed storage: %d keys before, %d after", len(before), len(after))
	}

	if record, gerr := stg.Get(index.CatalogKey(catalogIdx)); gerr == nil && record != nil {
		t.Errorf("the failed create committed a catalog record")
	}
	eng.indexMu.RLock()
	marked := eng.indexKeyOrderRecord[catalogIdx]
	eng.indexMu.RUnlock()
	if marked {
		t.Errorf("the failed create left the revised-form mark")
	}
}

// TestMVCCEngine_RevisedUniqueCreateRefusesDuplicates: a unique value-ordered
// create of the revised form over records that already hold two equal values
// is refused, whether the records committed in an earlier batch or are staged
// by earlier entries of the create's own batch (go-qrdb#2675, go-qrdb#2676):
// the result is the conflict refusal, and no index, catalog record or
// revised-form mark is left behind.
func TestMVCCEngine_RevisedUniqueCreateRefusesDuplicates(t *testing.T) {
	puts := func() []sm.Entry {
		return []sm.Entry{
			mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
			mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0),
			mvccPutEntry(3, []byte("user/3"), []byte(`{"email":"a@example.com"}`), 0),
		}
	}
	for _, grouping := range []string{"separate", "shared"} {
		t.Run(grouping, func(t *testing.T) {
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			eng := openCatalogEngine(t, stg)
			create := catalogCreate(t, 10, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
			entries := []sm.Entry{create}
			var before map[string]string
			if grouping == "separate" {
				if err := eng.Update(context.Background(), puts(), make([]sm.Result, 3)); err != nil {
					t.Fatalf("puts: %v", err)
				}
				before = storageState(t, stg)
			} else {
				entries = append(puts(), create)
			}
			results := make([]sm.Result, len(entries))
			if err := eng.Update(context.Background(), entries, results); err != nil {
				t.Fatalf("Update: %v", err)
			}
			got := results[len(results)-1]
			if want := indexdef.UniqueConflict(catalogIdx); !bytes.Equal(got.Data, want) {
				t.Fatalf("create result = %+v, want the conflict refusal %q", got, want)
			}
			if after := storageState(t, stg); before != nil && !maps.Equal(before, after) {
				t.Fatalf("the refused create changed storage: %d keys before, %d after", len(before), len(after))
			}
			if record, gerr := stg.Get(index.CatalogKey(catalogIdx)); gerr == nil && record != nil {
				t.Errorf("the refused create committed a catalog record")
			}
			eng.indexMu.RLock()
			_, served := eng.indexes[catalogIdx]
			marked := eng.indexKeyOrderRecord[catalogIdx]
			eng.indexMu.RUnlock()
			if served || marked {
				t.Errorf("the refused create left an index (%v) or the revised-form mark (%v)", served, marked)
			}
		})
	}
}

// TestMVCCEngine_RevisedBackfillConflictFailsCreate: a unique conflict the
// strict backfill of a revised-form unique create meets past the duplicate
// refusal -- an ErrConflict from the index insert itself -- fails the Update
// like any other insert failure, rather than build the index without the
// entry: storage exactly as it was (no entry of the insert that succeeded
// before the conflict, no catalog record), no served index, no revised-form
// mark, and a retry once the insert succeeds builds the index whole.
func TestMVCCEngine_RevisedBackfillConflictFailsCreate(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := openCatalogEngine(t, stg)
	if err := eng.Update(context.Background(), []sm.Entry{
		mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
		mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0),
	}, make([]sm.Result, 2)); err != nil {
		t.Fatalf("put: %v", err)
	}
	before := storageState(t, stg)

	create := catalogCreate(t, 3, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
	backfillStrictPutHook = func(key []byte) error {
		if string(key) == "user/2" {
			return qrdberrors.Newf(qrdberrors.ErrConflict, "index.StoragePebbleIndex.checkUniqueConstraint",
				"unique constraint violation: field value already exists")
		}
		return nil
	}
	t.Cleanup(func() { backfillStrictPutHook = nil })
	err := eng.Update(context.Background(), []sm.Entry{create}, make([]sm.Result, 1))
	backfillStrictPutHook = nil
	if !qrdberrors.Is(err, qrdberrors.ErrConflict) {
		t.Fatalf("Update = %v, want the backfill's unique conflict", err)
	}
	if after := storageState(t, stg); !maps.Equal(before, after) {
		t.Fatalf("the failed create changed storage: %d keys before, %d after", len(before), len(after))
	}

	if record, gerr := stg.Get(index.CatalogKey(catalogIdx)); gerr == nil && record != nil {
		t.Errorf("the failed create committed a catalog record")
	}
	eng.indexMu.RLock()
	_, served := eng.indexes[catalogIdx]
	marked := eng.indexKeyOrderRecord[catalogIdx]
	eng.indexMu.RUnlock()
	if served || marked {
		t.Fatalf("the failed create left an index (%v) or the revised-form mark (%v)", served, marked)
	}

	if err := eng.Update(context.Background(), []sm.Entry{create}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("create retried: %v", err)
	}
	if record, gerr := stg.Get(index.CatalogKey(catalogIdx)); gerr != nil || record == nil {
		t.Fatalf("the retried create recorded no catalog definition (%v)", gerr)
	}
	wantEmailKeys(t, eng, "a@example.com", "user/1")
	wantEmailKeys(t, eng, "b@example.com", "user/2")
	eng.indexMu.RLock()
	strict := eng.indexUniqueStrict[catalogIdx]
	eng.indexMu.RUnlock()
	if !strict {
		t.Error("the retried strict create did not mark the index strict")
	}
}

// TestMVCCEngine_StrictCreateOverLenientUniqueBuildRebuilds: a revised-form
// unique index whose backfill skipped an entry -- a build without
// UniqueStrict, as every revised create applied before go-qrdb#2677 was --
// is not marked strict, on the engine that built it or on one restoring it
// from its catalog record, so the first strict create of its definition,
// asking for uniqueness or not (the retained definition's uniqueness
// counts), checks the records and rebuilds it whole rather than report
// success over it. The rebuild records the flag, so a reopened engine
// restores the mark, and a later strict create over it changes nothing.
func TestMVCCEngine_StrictCreateOverLenientUniqueBuildRebuilds(t *testing.T) {
	for _, unique := range []bool{true, false} {
		t.Run(map[bool]string{true: "unique", false: "default"}[unique], func(t *testing.T) {
			t.Cleanup(func() { backfillStrictPutHook = nil })
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			eng := openCatalogEngine(t, stg)
			if err := eng.Update(context.Background(), []sm.Entry{
				mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
				mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0),
			}, make([]sm.Result, 2)); err != nil {
				t.Fatalf("put: %v", err)
			}
			strictMarked := func(eng *MVCCEngine) bool {
				eng.indexMu.RLock()
				defer eng.indexMu.RUnlock()
				return eng.indexUniqueStrict[catalogIdx]
			}

			backfillStrictPutHook = func(key []byte) error {
				if string(key) == "user/2" {
					return qrdberrors.Newf(qrdberrors.ErrConflict, "index.StoragePebbleIndex.checkUniqueConstraint",
						"unique constraint violation: field value already exists")
				}
				return nil
			}
			lenient := catalogCreate(t, 3, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
			if err := eng.Update(context.Background(), []sm.Entry{lenient}, make([]sm.Result, 1)); err != nil {
				t.Fatalf("lenient create: %v", err)
			}
			backfillStrictPutHook = nil
			wantEmailKeys(t, eng, "b@example.com")
			if strictMarked(eng) {
				t.Fatal("a build without UniqueStrict is marked strict")
			}
			eng = reopenCatalogEngine(t, eng, stg)
			if strictMarked(eng) {
				t.Fatal("the restored build without UniqueStrict is marked strict")
			}

			strict := catalogCreate(t, 4, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: unique})
			results := make([]sm.Result, 1)
			if err := eng.Update(context.Background(), []sm.Entry{strict}, results); err != nil {
				t.Fatalf("strict create: %v", err)
			}
			if len(results[0].Data) != 0 {
				t.Fatalf("strict create result = %+v, want success", results[0])
			}
			wantEmailKeys(t, eng, "a@example.com", "user/1")
			wantEmailKeys(t, eng, "b@example.com", "user/2")
			if !strictMarked(eng) {
				t.Fatal("the strict rebuild did not mark the index strict")
			}
			record, err := stg.Get(index.CatalogKey(catalogIdx))
			if err != nil || record == nil {
				t.Fatalf("catalog record after the strict rebuild: %v", err)
			}
			if _, _, opts, err := protocol.DecodeIndexCreateOpts(record); err != nil || !opts.Unique || !opts.UniqueStrict {
				t.Fatalf("catalog record after the strict rebuild = %+v (%v), want unique and strict", opts, err)
			}

			eng = reopenCatalogEngine(t, eng, stg)
			if !strictMarked(eng) {
				t.Fatal("the reopened engine lost the strict mark the rebuild recorded")
			}
			inserts := 0
			backfillStrictPutHook = func([]byte) error { inserts++; return nil }
			if err := eng.Update(context.Background(), []sm.Entry{catalogCreate(t, 5, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: unique})}, make([]sm.Result, 1)); err != nil {
				t.Fatalf("repeated strict create: %v", err)
			}
			backfillStrictPutHook = nil
			if inserts != 0 {
				t.Fatalf("a strict create over a strict build rebuilt it (%d inserts)", inserts)
			}
			wantEmailKeys(t, eng, "b@example.com", "user/2")
		})
	}
}

// storageState is every key and value stg holds: records, index entries
// and catalog records.
func storageState(t *testing.T, stg storage.Storage) map[string]string {
	t.Helper()
	keys, err := stg.List(nil)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		v, err := stg.Get(k)
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		out[string(k)] = string(v)
	}
	return out
}

// TestMVCCEngine_RevisedUniqueCreateKeyOrderUniqueRefused: a revised-form
// unique create carrying KeyOrderUnique without UniqueStrict -- the command
// a release before the strict flag proposes and applies -- is refused over
// records holding a value twice in either batch grouping, as that release
// refuses it, so a member of each release, and a replay of a historical log,
// apply it to the same state: the conflict refusal, no catalog record, no
// served index.
func TestMVCCEngine_RevisedUniqueCreateKeyOrderUniqueRefused(t *testing.T) {
	for _, grouping := range []string{"separate", "shared"} {
		t.Run(grouping, func(t *testing.T) {
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			eng := openCatalogEngine(t, stg)
			puts := []sm.Entry{
				mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
				mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0),
				mvccPutEntry(3, []byte("user/3"), []byte(`{"email":"a@example.com"}`), 0),
			}
			create := catalogCreate(t, 10, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, KeyOrderUnique: true, Unique: true})
			entries := []sm.Entry{create}
			var before map[string]string
			if grouping == "separate" {
				if err := eng.Update(context.Background(), puts, make([]sm.Result, 3)); err != nil {
					t.Fatalf("puts: %v", err)
				}
				before = storageState(t, stg)
			} else {
				entries = append(puts, create)
			}
			results := make([]sm.Result, len(entries))
			if err := eng.Update(context.Background(), entries, results); err != nil {
				t.Fatalf("Update: %v", err)
			}
			got := results[len(results)-1]
			if want := indexdef.UniqueConflict(catalogIdx); !bytes.Equal(got.Data, want) {
				t.Fatalf("create result = %+v, want the conflict refusal %q with KeyOrderUnique alone", got, want)
			}
			if after := storageState(t, stg); before != nil && !maps.Equal(before, after) {
				t.Fatalf("the refused create changed storage: %d keys before, %d after", len(before), len(after))
			}
			if record, gerr := stg.Get(index.CatalogKey(catalogIdx)); gerr == nil && record != nil {
				t.Errorf("the refused create committed a catalog record")
			}
			eng.indexMu.RLock()
			_, served := eng.indexes[catalogIdx]
			eng.indexMu.RUnlock()
			if served {
				t.Error("the refused create left an index served")
			}
		})
	}
}

// TestMVCCEngine_RevisedBackfillConflictWithoutStrictSkipped: a unique
// conflict the backfill of a revised-form create without UniqueStrict meets
// is logged and the entry skipped, as the release before the flag does: the
// Update succeeds and the index commits with its catalog record.
func TestMVCCEngine_RevisedBackfillConflictWithoutStrictSkipped(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := openCatalogEngine(t, stg)
	if err := eng.Update(context.Background(), []sm.Entry{
		mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
		mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0),
	}, make([]sm.Result, 2)); err != nil {
		t.Fatalf("put: %v", err)
	}
	calls := 0
	backfillStrictPutHook = func(key []byte) error {
		calls++
		if string(key) == "user/2" {
			return qrdberrors.Newf(qrdberrors.ErrConflict, "index.StoragePebbleIndex.checkUniqueConstraint",
				"unique constraint violation: field value already exists")
		}
		return nil
	}
	t.Cleanup(func() { backfillStrictPutHook = nil })
	create := catalogCreate(t, 3, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
	err := eng.Update(context.Background(), []sm.Entry{create}, make([]sm.Result, 1))
	backfillStrictPutHook = nil
	if err != nil {
		t.Fatalf("Update with a backfill conflict and no strict flag: %v", err)
	}
	if calls != 2 {
		t.Fatalf("backfill inserts = %d, want 2", calls)
	}
	if record, gerr := stg.Get(index.CatalogKey(catalogIdx)); gerr != nil || record == nil {
		t.Fatalf("the create committed no catalog record (%v)", gerr)
	}
	wantEmailKeys(t, eng, "a@example.com", "user/1")
	wantEmailKeys(t, eng, "b@example.com")
	eng.indexMu.RLock()
	strict := eng.indexUniqueStrict[catalogIdx]
	eng.indexMu.RUnlock()
	if strict {
		t.Error("a create without UniqueStrict marked the index strict")
	}
}

// TestMVCCEngine_NumericIndexNeverMarked: the revised-form mark covers text
// indexes only. A numeric create that carries the flag, its restore on reopen,
// and the later change of the name to text never mark the numeric index.
func TestMVCCEngine_NumericIndexNeverMarked(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := openCatalogEngine(t, stg)
	marked := func(eng *MVCCEngine) bool {
		eng.indexMu.RLock()
		defer eng.indexMu.RUnlock()
		return eng.indexKeyOrderRecord[catalogIdx]
	}
	if err := eng.Update(context.Background(), []sm.Entry{
		mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
		catalogCreate(t, 2, protocol.IndexCreateOptions{Numeric: true, KeyOrder: true, KeyOrderRecord: true}),
	}, make([]sm.Result, 2)); err != nil {
		t.Fatalf("numeric create: %v", err)
	}
	if marked(eng) {
		t.Errorf("a numeric create marked the index")
	}

	eng = reopenCatalogEngine(t, eng, stg)
	if marked(eng) {
		t.Errorf("the restore of a numeric index marked it")
	}

	if err := eng.Update(context.Background(), []sm.Entry{
		catalogCreate(t, 3, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}),
	}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("text create: %v", err)
	}
	if !marked(eng) {
		t.Errorf("the text create of the name is not marked")
	}
	wantEmailKeys(t, eng, "a@example.com", "user/1")
}
