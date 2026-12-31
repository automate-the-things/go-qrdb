package database

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// legacyDropStore holds a record written before generation counters
// existed. The first guarded batch is refused by that record, and a
// concurrent drop removes it before the refusal returns.
type legacyDropStore struct {
	*kvstore.MemoryKVStore
	batch   testBatch
	dropKey string
	dropped bool
}

func (s *legacyDropStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	applied, err := s.batch.apply(ctx, s, s.MemoryKVStore, guards, writes)
	if err != nil || applied || s.dropped {
		return applied, err
	}
	s.dropped = true
	return false, s.Delete(ctx, s.dropKey)
}

func (s *legacyDropStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (*legacyDropStore) HasGuardedBatch() bool { return true }

// A create refused by a record with no generation counter, which a drop
// then removes, finds the counter absent on both reads: that is no corrupt
// counter, and the create retries and publishes (finding 6, round 6).
func TestKVCatalog_CreateAfterALegacyRecordIsDroppedRetries(t *testing.T) {
	ctx := context.Background()
	key := CatalogKey("", "app")
	store := &legacyDropStore{MemoryKVStore: kvstore.NewMemoryKVStore(), dropKey: key}
	legacy, err := json.Marshal(DatabaseMeta{Name: "app", Backend: BackendMemory, Incarnation: "old"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MemoryKVStore.Put(ctx, key, legacy); err != nil {
		t.Fatal(err)
	}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	if err := cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "app", Backend: BackendMemory, Incarnation: "new"}); err != nil {
		t.Fatalf("Create after the legacy record was dropped = %v, want nil", err)
	}
	if !store.dropped {
		t.Fatal("setup: the first batch was not refused by the legacy record")
	}
	meta, err := cat.Get(ctx, "", "app")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if meta.Incarnation != "new" || meta.Generation != 1 {
		t.Fatalf("record = incarnation %q generation %d, want new and 1", meta.Incarnation, meta.Generation)
	}
}
