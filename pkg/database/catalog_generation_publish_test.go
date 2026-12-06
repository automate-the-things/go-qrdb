package database

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// pausingCatalogStore runs pause once, just before the first write that
// publishes a catalog record, standing in for a create that reserved its
// generation and then stalled while another create of the name ran.
type pausingCatalogStore struct {
	*kvstoretest.GuardedMemoryStore
	recordKey string
	pause     func()
}

func (s *pausingCatalogStore) firstPublish(key string) {
	if key == s.recordKey && s.pause != nil {
		pause := s.pause
		s.pause = nil
		pause()
	}
}

func (s *pausingCatalogStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	s.firstPublish(key)
	return s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
}

func (s *pausingCatalogStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	for _, w := range writes {
		s.firstPublish(w.Key)
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// A create that reserved generation 1 and stalled while another create of
// the name took generation 2 and was dropped must not publish generation 1
// into the vacant name: the name's generation would go backwards.
func TestKVCatalog_StalledCreateNeverPublishesALowerGeneration(t *testing.T) {
	ctx := context.Background()
	store := &pausingCatalogStore{
		GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(),
		recordKey:          CatalogKey("acme", "orders"),
	}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	var overtaking uint64
	store.pause = func() {
		overtaking = createGeneration(t, cat, "acme", "orders", "i2")
		dropGeneration(t, cat, "acme", "orders", "i2")
	}
	if err := cat.Create(ctx, DatabaseMeta{Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1"}); err != nil {
		t.Fatalf("stalled create: %v", err)
	}
	got, err := cat.Get(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if overtaking == 0 || got.Generation <= overtaking {
		t.Fatalf("stalled create published generation %d; the overtaking create had %d", got.Generation, overtaking)
	}
}
