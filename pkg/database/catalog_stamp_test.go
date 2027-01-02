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

package database

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var (
	olderStamp = kvstore.Guard{Key: "__sys:stamp/acme", Value: []byte("import-1")}
	newerStamp = kvstore.Guard{Key: "__sys:stamp/acme", Value: []byte("cleanup-2")}
)

// lateCatalogStore is a kvstoretest.LateStore as a catalog store, which has
// indexes it does not use.
type lateCatalogStore struct {
	*kvstoretest.LateStore
	noIndexes
}

// PutAllIfUnchanged is PutAllIfAllUnchanged with a single guard.
func (s lateCatalogStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

// noIndexes serves no index.
type noIndexes struct{}

func (noIndexes) RegisterEntityIndexes(string, []kvstore.EntityIndex) error {
	return kvstore.ErrIndexUnsupported
}

func (noIndexes) QueryIndex(context.Context, string, []byte) ([][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

func (noIndexes) ScanIndex(context.Context, string, []byte, []byte) (map[string][][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

func (noIndexes) QueryCompoundIndex(context.Context, string, [][]byte) ([][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

func (noIndexes) ScanCompoundIndex(context.Context, string, [][]byte, []byte, []byte) (map[string][][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

// faultyBatchStore is a guarded store whose reads and batches fail with the
// errors set on it.
type faultyBatchStore struct {
	*kvstoretest.GuardedMemoryStore
	getErr, swapErr, batchErr error
	getErrKey                 string // the one key getErr is for; empty for all
	refuse                    bool
	onGet                     func()
}

func (s *faultyBatchStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.getErr != nil && (s.getErrKey == "" || s.getErrKey == key) {
		return nil, s.getErr
	}
	value, err := s.GuardedMemoryStore.Get(ctx, key)
	if hook := s.onGet; hook != nil {
		s.onGet = nil
		hook()
	}
	return value, err
}

func (s *faultyBatchStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if s.swapErr != nil {
		return false, s.swapErr
	}
	return s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
}

func (s *faultyBatchStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if s.batchErr != nil || s.refuse {
		return false, s.batchErr
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

func stampedCatalog(t *testing.T, system kvstore.AtomicKVStore, homes CatalogHomes) *KVCatalog {
	t.Helper()
	cat, err := NewKVCatalog(system, homes)
	require.NoError(t, err)
	return cat
}

func storeSnapshot(t *testing.T, store interface {
	Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error
}) map[string]string {
	t.Helper()
	all := map[string]string{}
	require.NoError(t, store.Scan(context.Background(), "", func(key string, value []byte) error {
		all[key] = string(value)
		return nil
	}))
	return all
}

func requireSuperseded(t *testing.T, err error) {
	t.Helper()
	var superseded *tenant.ProvisionSupersededError
	require.ErrorAs(t, err, &superseded)
	assert.Equal(t, "acme", superseded.TenantID)
	assert.False(t, createOutcomeUnknown(err), "a refused create wrote nothing")
}

func TestKVCatalog_FencedCreateComparesTheStamp(t *testing.T) {
	ctx := context.Background()
	stores := map[string]func() (*KVCatalog, kvstore.KVStore, kvstore.KVStore){
		"system store": func() (*KVCatalog, kvstore.KVStore, kvstore.KVStore) {
			system := kvstoretest.NewGuardedMemoryStore()
			return stampedCatalog(t, system, nil), system, kvstore.NewMemoryKVStore()
		},
		"home store": func() (*KVCatalog, kvstore.KVStore, kvstore.KVStore) {
			system, home := kvstoretest.NewGuardedMemoryStore(), kvstoretest.NewGuardedMemoryStore()
			homes := &fakeCatalogHomes{homes: map[string]kvstore.KVStore{"acme": home}}
			return stampedCatalog(t, system, homes), home, system
		},
	}
	for name, open := range stores {
		t.Run(name, func(t *testing.T) {
			cat, store, other := open()
			attempt := 0
			database := func(name string) DatabaseMeta { // every create is its own incarnation
				attempt++
				return DatabaseMeta{Name: name, TenantID: "acme", Incarnation: strconv.Itoa(attempt)}
			}
			under := func(stamp kvstore.Guard) context.Context { return WithCatalogGuard(ctx, stamp) }

			requireSuperseded(t, cat.Create(under(olderStamp), database("orders"))) // no stamp yet
			assert.Empty(t, storeSnapshot(t, store))
			for key := range storeSnapshot(t, other) {
				assert.NotContains(t, key, RootClaimKeyPrefix, "a refused create kept its root claim")
			}

			require.NoError(t, cat.StampProvision(ctx, "acme", olderStamp))
			require.NoError(t, cat.StampProvision(ctx, "acme", olderStamp), "stamping again")
			require.NoError(t, cat.Create(under(olderStamp), database("orders")))
			var exists *AlreadyExistsError
			require.ErrorAs(t, cat.Create(under(olderStamp), database("orders")), &exists)

			require.NoError(t, cat.StampProvision(ctx, "acme", newerStamp))
			before := storeSnapshot(t, store)
			requireSuperseded(t, cat.Create(under(olderStamp), database("stock")))
			requireSuperseded(t, cat.Create(under(olderStamp), database("orders")))
			assert.Equal(t, before, storeSnapshot(t, store))

			require.NoError(t, cat.Create(under(newerStamp), database("stock")))
			require.NoError(t, cat.Create(ctx, database("unfenced")))
			metas, err := cat.ListTenant(ctx, "acme")
			require.NoError(t, err)
			assert.Len(t, metas, 3)
			assert.NotContains(t, storeSnapshot(t, other), olderStamp.Key, "the stamp is kept where the records are")
		})
	}
}

// A create whose caller gave up reaches the store after the stamp was
// swapped, and the store refuses it.
func TestKVCatalog_LateFencedCreate(t *testing.T) {
	for _, swapped := range []bool{false, true} {
		name := "stamp unchanged"
		if swapped {
			name = "stamp swapped"
		}
		t.Run(name, func(t *testing.T) {
			engine, err := pebblestore.New(pebblestore.DefaultConfig(t.TempDir()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = engine.Close() })
			inner, ok := seal.NewStorageAdapter(engine).(*seal.StorageAdapter)
			require.True(t, ok)
			late := kvstoretest.NewLateStore(inner)
			cat := stampedCatalog(t, lateCatalogStore{LateStore: late}, nil)
			require.NoError(t, cat.StampProvision(context.Background(), "acme", olderStamp))

			ctx, cancel := context.WithCancel(WithCatalogGuard(context.Background(), olderStamp))
			defer cancel()
			held := late.Hold()
			go func() {
				<-held
				cancel()
			}()
			err = cat.Create(ctx, DatabaseMeta{Name: "orders", TenantID: "acme"})
			require.ErrorIs(t, err, context.Canceled)
			assert.True(t, createOutcomeUnknown(err), "the create may still land")

			if swapped {
				successor := stampedCatalog(t, lateCatalogStore{LateStore: kvstoretest.NewLateStore(inner)}, nil)
				require.NoError(t, successor.StampProvision(context.Background(), "acme", newerStamp))
			}
			before := storeSnapshot(t, inner)
			assert.Equal(t, []kvstoretest.LateOutcome{{Applied: !swapped}}, late.Release())
			if swapped {
				assert.Equal(t, before, storeSnapshot(t, inner), "a create under the older stamp landed")
				return
			}
			_, err = cat.Get(context.Background(), "acme", "orders")
			require.NoError(t, err)
		})
	}
}

// catalogStamper stamps a catalog for the cleanup of a tenant's create.
type catalogStamper struct{ cat *KVCatalog }

func (s catalogStamper) Stamp(ctx context.Context, tenantID string, fence []byte, held func(context.Context) error) error {
	if err := held(ctx); err != nil {
		return err
	}
	return s.cat.StampProvision(ctx, tenantID, kvstore.Guard{Key: olderStamp.Key, Value: fence})
}

// An import creates a database, gives up on the answer and loses its tenant
// to a cleanup. The create reaches the catalog after the claim and is
// refused there, and the import can neither create another database nor
// activate its tenant.
func TestProvisionStamp_LateCatalogCreateOfSupersededImportIsRefused(t *testing.T) {
	ctx := context.Background()
	engine, err := pebblestore.New(pebblestore.DefaultConfig(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	inner, ok := seal.NewStorageAdapter(engine).(*seal.StorageAdapter)
	require.True(t, ok)
	late := kvstoretest.NewLateStore(inner)
	importer := stampedCatalog(t, lateCatalogStore{LateStore: late}, nil)
	cleaner := stampedCatalog(t, lateCatalogStore{LateStore: kvstoretest.NewLateStore(inner)}, nil)

	svc, err := tenant.NewKVTenantService(kvstoretest.NewGuardedMemoryStore(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	fences, ok := svc.(interface {
		ProvisionCleanupRefused(ctx context.Context, tenantID string) error
	})
	require.True(t, ok)

	var claimed map[string]string
	_, err = svc.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, tenant.WithProvisionFence(),
		tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(func(context.Context, *tenant.TenantInfo) error {
			require.NoError(t, importer.StampProvision(ctx, "acme", olderStamp))
			require.NoError(t, importer.Create(WithCatalogGuard(ctx, olderStamp), DatabaseMeta{Name: "orders", TenantID: "acme"}))

			ended, cancel := context.WithCancel(WithCatalogGuard(ctx, olderStamp))
			defer cancel()
			held := late.Hold()
			go func() {
				<-held
				cancel()
			}()
			require.ErrorIs(t, importer.Create(ended, DatabaseMeta{Name: "late", TenantID: "acme"}), context.Canceled)

			claim := context.WithValue(ctx, (*tenant.ProvisionStamper)(nil), catalogStamper{cleaner})
			var refused *tenant.ProvisionCleanupRefusedError
			require.ErrorAs(t, fences.ProvisionCleanupRefused(claim, "acme"), &refused)
			claimed = storeSnapshot(t, inner)
			assert.NotEqual(t, string(olderStamp.Value), claimed[olderStamp.Key])

			assert.Equal(t, []kvstoretest.LateOutcome{{Applied: false}}, late.Release())
			requireSuperseded(t, importer.Create(WithCatalogGuard(ctx, olderStamp), DatabaseMeta{Name: "stock", TenantID: "acme"}))
			return nil
		})))
	var superseded *tenant.ProvisionSupersededError
	require.ErrorAs(t, err, &superseded)
	assert.Equal(t, claimed, storeSnapshot(t, inner), "a superseded import changed the catalog")
	metas, err := cleaner.ListTenant(ctx, "acme")
	require.NoError(t, err)
	require.Len(t, metas, 1)
	assert.Equal(t, "orders", metas[0].Name)
	info, err := svc.GetTenant(ctx, "acme")
	require.NoError(t, err)
	assert.Equal(t, tenant.StatusProvisioning, info.Status)
}

func TestKVCatalog_FencedCreateRefusedWithoutGuardedBatch(t *testing.T) {
	ctx := context.Background()
	requireUnavailable := func(t *testing.T, err error) {
		t.Helper()
		var unavailable *tenant.ProvisionFenceUnavailableError
		require.ErrorAs(t, err, &unavailable)
		assert.Equal(t, "acme", unavailable.TenantID)
	}

	t.Run("store without the capability", func(t *testing.T) {
		system := kvstore.NewMemoryKVStore()
		cat := stampedCatalog(t, system, nil)
		requireUnavailable(t, cat.StampProvision(ctx, "acme", olderStamp))
		requireUnavailable(t, cat.Create(WithCatalogGuard(ctx, olderStamp), DatabaseMeta{Name: "orders", TenantID: "acme"}))
		var unsupported *kvstore.GuardedBatchUnsupportedError
		require.ErrorAs(t, cat.Create(ctx, DatabaseMeta{Name: "orders", TenantID: "acme"}), &unsupported, "an unfenced create names the store")
		assert.Empty(t, storeSnapshot(t, system))
	})

	t.Run("store that refuses the batch", func(t *testing.T) {
		store := &faultyBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), batchErr: &kvstore.GuardedBatchUnsupportedError{}}
		cat := stampedCatalog(t, store, nil)
		requireUnavailable(t, cat.Create(WithCatalogGuard(ctx, olderStamp), DatabaseMeta{Name: "orders", TenantID: "acme"}))
	})
}

func TestKVCatalog_StampDoesNotReplaceASuccessor(t *testing.T) {
	ctx := context.Background()
	for _, first := range []string{"", "create-0"} {
		t.Run("over "+first, func(t *testing.T) {
			store := &faultyBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
			cat := stampedCatalog(t, store, nil)
			if first != "" {
				require.NoError(t, cat.StampProvision(ctx, "acme", kvstore.Guard{Key: olderStamp.Key, Value: []byte(first)}))
			}
			store.onGet = func() { require.NoError(t, cat.StampProvision(ctx, "acme", newerStamp)) }
			requireSuperseded(t, cat.StampProvision(ctx, "acme", olderStamp))
			assert.Equal(t, map[string]string{newerStamp.Key: string(newerStamp.Value)}, storeSnapshot(t, store))
		})
	}
}

func TestKVCatalog_StampAndFencedCreateFailuresAreTyped(t *testing.T) {
	ctx := context.Background()
	fault := errors.New("store fault")
	orders := DatabaseMeta{Name: "orders", TenantID: "acme"}
	open := func(store *faultyBatchStore) *KVCatalog {
		store.GuardedMemoryStore = kvstoretest.NewGuardedMemoryStore()
		return stampedCatalog(t, store, nil)
	}
	var read *CatalogReadError
	var write *CatalogWriteError

	require.ErrorAs(t, open(&faultyBatchStore{}).StampProvision(ctx, "acme", kvstore.Guard{Key: olderStamp.Key}), &write)
	err := open(&faultyBatchStore{getErr: fault}).StampProvision(ctx, "acme", olderStamp)
	require.ErrorAs(t, err, &read)
	require.ErrorIs(t, err, fault)
	err = open(&faultyBatchStore{swapErr: fault}).StampProvision(ctx, "acme", olderStamp)
	require.ErrorAs(t, err, &write)
	require.ErrorIs(t, err, fault)
	err = open(&faultyBatchStore{batchErr: fault}).Create(WithCatalogGuard(ctx, olderStamp), orders)
	require.ErrorAs(t, err, &write)
	require.ErrorIs(t, err, fault)
	err = open(&faultyBatchStore{refuse: true, getErr: fault, getErrKey: olderStamp.Key}).Create(WithCatalogGuard(ctx, olderStamp), orders)
	require.ErrorAs(t, err, &read)
	require.ErrorIs(t, err, fault)

	cat := stampedCatalog(t, kvstoretest.NewGuardedMemoryStore(), &fakeCatalogHomes{locateErr: fault})
	require.ErrorIs(t, cat.StampProvision(ctx, "acme", olderStamp), fault)
}
