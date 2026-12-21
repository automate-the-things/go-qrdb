package database

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// delayedPublishStore holds the first publish of the catalog record at key
// until release is closed, so a second create can be numbered, publish and
// be dropped while the first is between its numbering and its publish.
type delayedPublishStore struct {
	*kvstore.MemoryKVStore
	key     string
	once    sync.Once
	held    chan struct{}
	release chan struct{}
}

func (s *delayedPublishStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if key == s.key {
		first := false
		s.once.Do(func() { first = true })
		if first {
			close(s.held)
			<-s.release
		}
	}
	return s.MemoryKVStore.PutIfAbsent(ctx, key, value)
}

// casFailStore fails every compare-and-swap of key with err, as a
// replicated store answers a write whose outcome is unknown.
type casFailStore struct {
	*kvstore.MemoryKVStore
	key string
	err error
}

func (s *casFailStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if key == s.key {
		return false, s.err
	}
	return s.MemoryKVStore.CompareAndSwap(ctx, key, expected, next)
}

// TestKVCatalog_DelayedCreateNeverPublishesALowerGeneration pins D3's
// monotonic generations across creates on different nodes: a create
// numbered 1 that publishes after a create numbered 2 published and was
// dropped ends with a generation higher than 2.
func TestKVCatalog_DelayedCreateNeverPublishesALowerGeneration(t *testing.T) {
	store := &delayedPublishStore{
		MemoryKVStore: kvstore.NewMemoryKVStore(),
		key:           CatalogKey("acme", "orders"),
		held:          make(chan struct{}),
		release:       make(chan struct{}),
	}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	ctx := context.Background()
	delayed := make(chan error, 1)
	go func() {
		delayed <- cat.Create(ctx, DatabaseMeta{Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1"})
	}()
	<-store.held

	if g := createGeneration(t, cat, "acme", "orders", "i2"); g != 2 {
		t.Fatalf("second create: generation = %d, want 2", g)
	}
	dropGeneration(t, cat, "acme", "orders", "i2")

	close(store.release)
	if err := <-delayed; err != nil {
		t.Fatalf("delayed Create: %v", err)
	}
	got, err := cat.Get(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Incarnation != "i1" {
		t.Fatalf("record incarnation = %q, want i1", got.Incarnation)
	}
	if got.Generation <= 2 {
		t.Fatalf("delayed create published generation %d, want > 2 (a dropped create already had 2)", got.Generation)
	}
}

// TestKVCatalog_RenumberOfUnknownOutcomeRollsTheCreateBack pins that a
// create whose renumbering write fails leaves no record behind, under
// either the bytes it published or the ones the renumber may have written.
func TestKVCatalog_RenumberOfUnknownOutcomeRollsTheCreateBack(t *testing.T) {
	boom := errors.New("raft: outcome unknown")
	store := &casFailStore{MemoryKVStore: kvstore.NewMemoryKVStore(), key: CatalogKey("acme", "orders"), err: boom}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	ctx := context.Background()
	// A counter ahead of the number this create gets forces a renumber.
	if err := cat.Create(ctx, DatabaseMeta{Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i0", Dropping: true, DropClaim: "c-i0"}); err != nil {
		t.Fatalf("seed Create: %v", err)
	}
	dropGeneration(t, cat, "acme", "orders", "i0")
	genKey := catalogGenerationKey("acme", "orders")
	if _, err := nextGeneration(ctx, store, genKey); err != nil {
		t.Fatalf("nextGeneration: %v", err)
	}
	// Publish a record numbered below the counter, as a delayed create
	// does, then settle it.
	meta := DatabaseMeta{Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1", Generation: 1}
	key := CatalogKey("acme", "orders")
	if _, err := store.PutIfAbsent(ctx, key, mustJSON(t, meta)); err != nil {
		t.Fatalf("PutIfAbsent: %v", err)
	}
	_, unknown, err := settleGeneration(ctx, store, key, mustJSON(t, meta), meta)
	if !errors.Is(err, boom) {
		t.Fatalf("settleGeneration err = %v, want %v", err, boom)
	}
	if len(unknown) != 1 {
		t.Fatalf("settleGeneration returned %d unknown values, want 1", len(unknown))
	}
	rbErr := cat.rollbackCreate(ctx, store, key, mustJSON(t, meta), "", err, unknown...)
	if !errors.Is(rbErr, boom) {
		t.Fatalf("rollbackCreate err = %v, want the cause", rbErr)
	}
	if v, _ := store.Get(ctx, key); v != nil {
		t.Fatalf("record left after the rollback: %s", v)
	}
}

// TestSettleGeneration_ReplacedRecordIsRefused pins that a record that
// changed between its publish and its renumbering fails the create.
func TestSettleGeneration_ReplacedRecordIsRefused(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	ctx := context.Background()
	genKey := catalogGenerationKey("acme", "orders")
	for i := 0; i < 2; i++ {
		if _, err := nextGeneration(ctx, store, genKey); err != nil {
			t.Fatalf("nextGeneration: %v", err)
		}
	}
	meta := DatabaseMeta{Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1", Generation: 1}
	key := CatalogKey("acme", "orders")
	other := DatabaseMeta{Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i9", Generation: 2}
	if err := store.Put(ctx, key, mustJSON(t, other)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	_, _, err := settleGeneration(ctx, store, key, mustJSON(t, meta), meta)
	if !errors.Is(err, errRecordReplacedWhileNumbered) {
		t.Fatalf("settleGeneration err = %v, want errRecordReplacedWhileNumbered", err)
	}
	var we *CatalogWriteError
	if !errors.As(err, &we) || we.Key != key {
		t.Fatalf("settleGeneration err = %v, want a *CatalogWriteError naming %s", err, key)
	}
}


func mustJSON(t *testing.T, meta DatabaseMeta) []byte {
	t.Helper()
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return data
}
