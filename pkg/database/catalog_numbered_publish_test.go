package database

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// racedBatchStore runs before, once, ahead of the first guarded batch that
// writes key: another node's create and drop landing between this create's
// read of the counter and its write. It records the generation of every
// record an applied write to key published, from the extension written with
// it.
type racedBatchStore struct {
	*kvstoretest.GuardedMemoryStore
	key    string
	before func()
	raced  atomic.Bool

	mu      sync.Mutex
	written []uint64
}

func (s *racedBatchStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	for _, w := range writes {
		if w.Key == s.key && s.raced.CompareAndSwap(false, true) {
			s.before()
		}
	}
	applied, err := s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil || !applied {
		return applied, err
	}
	for _, w := range writes {
		if w.Delete || w.Key != catalogExtensionKey(s.key) {
			continue
		}
		var ext recordExtension
		if err := json.Unmarshal(w.Value, &ext); err != nil {
			return true, err
		}
		s.mu.Lock()
		s.written = append(s.written, ext.Generation)
		s.mu.Unlock()
	}
	return true, nil
}

func (s *racedBatchStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if key == s.key {
		return false, errors.New("record published outside the numbered batch")
	}
	return s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
}

// TestKVCatalog_GuardedBatchPublishesNumberAndRecordTogether pins D3 on a
// store with a multi-key guarded batch: a create whose number was read
// before another node created and dropped the name never writes its record
// with that stale number, not even for a moment, and ends above the
// dropped generation.
func TestKVCatalog_GuardedBatchPublishesNumberAndRecordTogether(t *testing.T) {
	ctx := context.Background()
	store := &racedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), key: CatalogKey("acme", "orders")}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	other, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog (other node): %v", err)
	}
	var dropped uint64
	store.before = func() {
		dropped = createGeneration(t, other, "acme", "orders", "i2")
		dropGeneration(t, other, "acme", "orders", "i2")
	}
	if err := cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	got, err := cat.Get(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Incarnation != "i1" || got.Generation <= dropped {
		t.Fatalf("record = %s generation %d, want i1 above the dropped generation %d", got.Incarnation, got.Generation, dropped)
	}
	var high uint64
	for _, g := range store.written {
		if g <= high {
			t.Fatalf("record writes carried generations %v: %d after %d", store.written, g, high)
		}
		high = g
	}
}

// TestKVCatalog_GuardedBatchCreateOfAnExistingNameIsRefused checks the
// numbered batch refuses a name already recorded and leaves its record and
// counter as they were.
func TestKVCatalog_GuardedBatchCreateOfAnExistingNameIsRefused(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	if g := createGeneration(t, cat, "acme", "orders", "i1"); g != 1 {
		t.Fatalf("first create: generation = %d, want 1", g)
	}
	err = cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i2"})
	var exists *AlreadyExistsError
	if !errors.As(err, &exists) {
		t.Fatalf("second Create = %v, want *AlreadyExistsError", err)
	}
	got, err := cat.Get(ctx, "acme", "orders")
	if err != nil || got.Incarnation != "i1" || got.Generation != 1 {
		t.Fatalf("record after refused create = %+v, %v; want i1 generation 1", got, err)
	}
}

// TestKVCatalog_GuardedBatchRefusesACorruptCounter checks a counter of the
// wrong size fails the create instead of restarting the numbering.
func TestKVCatalog_GuardedBatchRefusesACorruptCounter(t *testing.T) {
	for name, tc := range map[string]struct {
		value []byte
		store func() guardedAtomicStore
	}{
		"wrong size":   {value: []byte{1, 2, 3}, store: func() guardedAtomicStore { return kvstoretest.NewGuardedMemoryStore() }},
		"stored empty": {value: []byte{}, store: func() guardedAtomicStore { return kvstoretest.NewGuardedMemoryStore() }},
		"stored empty, read as absent": {value: []byte{}, store: func() guardedAtomicStore {
			return emptyAsAbsentStore{kvstoretest.NewGuardedMemoryStore()}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			// The deadline only bounds a regression: a refusal returns at
			// once, a retry loop would spin until it.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			store := tc.store()
			cat, err := NewKVCatalog(store, nil)
			if err != nil {
				t.Fatalf("NewKVCatalog: %v", err)
			}
			if err := store.Put(ctx, catalogGenerationKey("acme", "orders"), tc.value); err != nil {
				t.Fatalf("Put: %v", err)
			}
			err = cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1"})
			var corrupt *CatalogGenerationCorruptError
			if !errors.As(err, &corrupt) || corrupt.Size != len(tc.value) {
				t.Fatalf("Create = %v, want *CatalogGenerationCorruptError size %d", err, len(tc.value))
			}
			if ctx.Err() != nil {
				t.Fatalf("Create retried until the deadline: %v", ctx.Err())
			}
			if _, err := cat.Get(ctx, "acme", "orders"); !errors.As(err, new(*NotFoundError)) {
				t.Fatalf("Get after refused create = %v, want *NotFoundError", err)
			}
		})
	}
}

// guardedAtomicStore is a catalog store with a multi-key guarded batch.
type guardedAtomicStore interface {
	kvstore.AtomicKVStore
	kvstore.MultiGuardedBatchKVStore
}

// emptyAsAbsentStore reads a stored empty value as absent (nil), as a
// store whose Get does not keep the two apart does: its guards still see
// the key present.
type emptyAsAbsentStore struct {
	*kvstoretest.GuardedMemoryStore
}

func (s emptyAsAbsentStore) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := s.GuardedMemoryStore.Get(ctx, key)
	if len(v) == 0 {
		return nil, err
	}
	return v, err
}
