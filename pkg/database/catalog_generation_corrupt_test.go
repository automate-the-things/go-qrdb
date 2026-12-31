package database

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// TestKVCatalog_CorruptCounterRefusesTheCreate pins that a generation
// counter of the wrong size refuses the create rather than restarting at 1,
// which would give a recreated name a generation an earlier create held.
func TestKVCatalog_CorruptCounterRefusesTheCreate(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	key := catalogGenerationKey("acme", "orders")

	if g := createGeneration(t, cat, "acme", "orders", "i1"); g != 1 {
		t.Fatalf("first create: generation = %d, want 1", g)
	}
	dropGeneration(t, cat, "acme", "orders", "i1")
	if g := createGeneration(t, cat, "acme", "orders", "i2"); g != 2 {
		t.Fatalf("second create: generation = %d, want 2", g)
	}
	dropGeneration(t, cat, "acme", "orders", "i2")

	if err := store.Put(ctx, key, []byte{0x01, 0x02, 0x03}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err = cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i3"})
	var corrupt *CatalogGenerationCorruptError
	if !errors.As(err, &corrupt) || corrupt.Size != 3 {
		t.Fatalf("Create(corrupt counter) = %v, want *CatalogGenerationCorruptError size 3", err)
	}
	if corrupt.Error() == "" {
		t.Fatal("CatalogGenerationCorruptError.Error() is empty")
	}
	if v, _ := store.Get(ctx, CatalogKey("acme", "orders")); v != nil {
		t.Fatalf("record published under a corrupt counter: %s", v)
	}
	data, err := store.Get(ctx, key)
	if err != nil || len(data) != 3 {
		t.Fatalf("counter after refusal = (%x, %v), want the corrupt value kept", data, err)
	}
	next := make([]byte, 8)
	binary.BigEndian.PutUint64(next, 7)
	if err := store.Put(ctx, key, next); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if g := createGeneration(t, cat, "acme", "orders", "i4"); g != 8 {
		t.Fatalf("create after counter 7: generation = %d, want 8", g)
	}
}

// TestKVCatalog_EmptyCounterIsRefused pins the round 5 P1 of go-qrdb#923:
// a counter stored empty is not an absent one. The create is refused at
// once, not retried until the context ends, and the counter is kept as it
// was.
func TestKVCatalog_EmptyCounterIsRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store := kvstoretest.NewGuardedMemoryStore()
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	key := catalogGenerationKey("acme", "orders")
	if err := store.Put(ctx, key, []byte{}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err = cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1"})
	var corrupt *CatalogGenerationCorruptError
	if !errors.As(err, &corrupt) || corrupt.Size != 0 {
		t.Fatalf("Create(empty counter) = %v, want *CatalogGenerationCorruptError size 0", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("Create retried until the deadline: %v", ctx.Err())
	}
	if data, err := store.Get(ctx, key); err != nil || len(data) != 0 {
		t.Fatalf("counter after refusal = (%x, %v), want it kept empty", data, err)
	}
}
