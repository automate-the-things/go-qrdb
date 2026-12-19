package engine

import (
	"bytes"
	"context"
	"errors"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	qrdberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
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
			if grouping == "separate" {
				if err := eng.Update(context.Background(), puts(), make([]sm.Result, 3)); err != nil {
					t.Fatalf("puts: %v", err)
				}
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
// entry: no catalog record, no served index, no revised-form mark, and a
// retry once the insert succeeds builds the index whole.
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
}

// TestMVCCEngine_RevisedUniqueCreateWithoutStrictRefused: a revised-form
// unique create without UniqueStrict -- the command a release before the
// flag proposes and applies -- is refused over records holding a value twice
// in either batch grouping, as that release refuses it, so a member of each
// release, and a replay of a historical log, apply it to the same state: the
// conflict refusal, no catalog record, no served index.
func TestMVCCEngine_RevisedUniqueCreateWithoutStrictRefused(t *testing.T) {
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
			create := catalogCreate(t, 10, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
			entries := []sm.Entry{create}
			if grouping == "separate" {
				if err := eng.Update(context.Background(), puts, make([]sm.Result, 3)); err != nil {
					t.Fatalf("puts: %v", err)
				}
			} else {
				entries = append(puts, create)
			}
			results := make([]sm.Result, len(entries))
			if err := eng.Update(context.Background(), entries, results); err != nil {
				t.Fatalf("Update: %v", err)
			}
			got := results[len(results)-1]
			if want := indexdef.UniqueConflict(catalogIdx); !bytes.Equal(got.Data, want) {
				t.Fatalf("create result = %+v, want the conflict refusal %q without the strict flag", got, want)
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
