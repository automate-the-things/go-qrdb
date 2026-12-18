package engine

import (
	"context"
	"errors"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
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
