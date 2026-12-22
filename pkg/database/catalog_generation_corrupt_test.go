package database

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TestNextGeneration_CorruptCounterRefusesTheCreate pins that a generation
// counter of the wrong size refuses the create rather than restarting at 1,
// which would give a recreated name a generation an earlier create held.
func TestNextGeneration_CorruptCounterRefusesTheCreate(t *testing.T) {
	ctx := context.Background()
	store := kvstore.NewMemoryKVStore()
	key := catalogGenerationKey("acme", "orders")

	if got, err := nextGeneration(ctx, store, key); err != nil || got != 1 {
		t.Fatalf("nextGeneration(absent) = (%d, %v), want (1, nil)", got, err)
	}
	if got, err := nextGeneration(ctx, store, key); err != nil || got != 2 {
		t.Fatalf("nextGeneration(second) = (%d, %v), want (2, nil)", got, err)
	}

	if err := store.Put(ctx, key, []byte{0x01, 0x02, 0x03}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var corrupt *CatalogGenerationCorruptError
	if got, err := nextGeneration(ctx, store, key); !errors.As(err, &corrupt) || corrupt.Size != 3 {
		t.Fatalf("nextGeneration(corrupt) = (%d, %v), want *CatalogGenerationCorruptError size 3", got, err)
	}
	if corrupt.Error() == "" {
		t.Fatal("CatalogGenerationCorruptError.Error() is empty")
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
	if got, err := nextGeneration(ctx, store, key); err != nil || got != 8 {
		t.Fatalf("nextGeneration(after 7) = (%d, %v), want (8, nil)", got, err)
	}
}


// TestNextGeneration_EmptyCounterIsRefused pins the round 5 P1 of
// go-qrdb#923: a counter stored empty is not an absent one. It is refused
// at once, not retried until the context ends, and kept as it was.
func TestNextGeneration_EmptyCounterIsRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store := kvstore.NewMemoryKVStore()
	key := catalogGenerationKey("acme", "orders")
	if err := store.Put(ctx, key, []byte{}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var corrupt *CatalogGenerationCorruptError
	if got, err := nextGeneration(ctx, store, key); !errors.As(err, &corrupt) || corrupt.Size != 0 {
		t.Fatalf("nextGeneration(empty) = (%d, %v), want *CatalogGenerationCorruptError size 0", got, err)
	}
	if ctx.Err() != nil {
		t.Fatalf("nextGeneration retried until the deadline: %v", ctx.Err())
	}
	if data, err := store.Get(ctx, key); err != nil || len(data) != 0 {
		t.Fatalf("counter after refusal = (%x, %v), want it kept empty", data, err)
	}
}
