package database

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// delayedPublishStore holds the first numbered publish of the catalog
// record at key until release is closed, so a second create can be
// numbered, publish and be dropped while the first is between reading the
// counter and its publish.
type delayedPublishStore struct {
	*kvstoretest.GuardedMemoryStore
	key     string
	once    sync.Once
	held    chan struct{}
	release chan struct{}
}

func (s *delayedPublishStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	for _, w := range writes {
		if w.Key != s.key {
			continue
		}
		first := false
		s.once.Do(func() { first = true })
		if first {
			close(s.held)
			<-s.release
		}
		break
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// TestKVCatalog_DelayedCreateNeverPublishesALowerGeneration pins D3's
// monotonic generations across creates on different nodes: a create that
// read the counter before a second create was numbered, published and
// dropped ends with a generation higher than the dropped one.
func TestKVCatalog_DelayedCreateNeverPublishesALowerGeneration(t *testing.T) {
	store := &delayedPublishStore{
		GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(),
		key:                CatalogKey("acme", "orders"),
		held:               make(chan struct{}),
		release:            make(chan struct{}),
	}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	ctx := context.Background()
	delayed := make(chan error, 1)
	go func() {
		delayed <- cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1"})
	}()
	<-store.held

	dropped := createGeneration(t, cat, "acme", "orders", "i2")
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
	if got.Generation <= dropped {
		t.Fatalf("delayed create published generation %d, want > %d (a dropped create already had it)", got.Generation, dropped)
	}
}

// noBatchStore is a store that has the multi-key guarded batch methods but
// reports that it cannot apply them atomically.
type noBatchStore struct {
	*kvstoretest.GuardedMemoryStore
}

func (noBatchStore) HasGuardedBatch() bool { return false }

// TestKVCatalog_CreateRefusesAStoreWithoutAGuardedBatch pins the round 5
// P1 of go-qrdb#923: a store that cannot number and publish a record in
// one write is refused before anything is written, so no reader ever sees
// a record whose generation is not final and no crash leaves one.
func TestKVCatalog_CreateRefusesAStoreWithoutAGuardedBatch(t *testing.T) {
	ctx := context.Background()
	stores := map[string]kvstore.AtomicKVStore{
		"plain":     kvstore.NewMemoryKVStore(),
		"reportsNo": noBatchStore{kvstoretest.NewGuardedMemoryStore()},
	}
	for name, store := range stores {
		t.Run(name, func(t *testing.T) {
			cat, err := NewKVCatalog(store, nil)
			if err != nil {
				t.Fatalf("NewKVCatalog: %v", err)
			}
			err = cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1"})
			var refused *kvstore.GuardedBatchUnsupportedError
			if !errors.As(err, &refused) || !strings.Contains(refused.Error(), `"acme"`) ||
				!errors.Is(err, kvstore.ErrAtomicWriteUnsupported) || !errors.Is(err, kvstore.ErrNotApplied) {
				t.Fatalf("Create = %v, want *kvstore.GuardedBatchUnsupportedError naming acme", err)
			}
			if !strings.Contains(refused.Error(), "acme") {
				t.Fatalf("error %q does not name the tenant", refused.Error())
			}
			for _, key := range []string{CatalogKey("acme", "orders"), catalogGenerationKey("acme", "orders")} {
				if v, _ := store.Get(ctx, key); v != nil {
					t.Fatalf("%s written by a refused create: %s", key, v)
				}
			}
		})
	}

	t.Run("isolatedHome", func(t *testing.T) {
		home := kvstore.NewMemoryKVStore()
		system := kvstoretest.NewGuardedMemoryStore()
		cat, err := NewKVCatalog(system, &isolatedHomes{homes: map[string]kvstore.KVStore{"iso": home}})
		if err != nil {
			t.Fatalf("NewKVCatalog: %v", err)
		}
		err = cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "app", TenantID: "iso", Backend: BackendMemory, Incarnation: "i1"})
		var refused *kvstore.GuardedBatchUnsupportedError
		if !errors.As(err, &refused) || !strings.Contains(refused.Error(), `"iso"`) ||
			!errors.Is(err, kvstore.ErrAtomicWriteUnsupported) || !errors.Is(err, kvstore.ErrNotApplied) {
			t.Fatalf("Create = %v, want *kvstore.GuardedBatchUnsupportedError naming iso", err)
		}
		if v, _ := home.Get(ctx, CatalogKey("iso", "app")); v != nil {
			t.Fatalf("record written by a refused create: %s", v)
		}
		if v, _ := system.Get(ctx, rootClaimKey("iso", "i1")); v != nil {
			t.Fatalf("claim left by a refused create: %s", v)
		}
	})
}
