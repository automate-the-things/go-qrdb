package service

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// backendViews is a TenantDatabaseViews over each database's own backend
// in a manager, for the store tests that seed and read the backend.
type backendViews struct {
	mgr *database.Manager
}

func (v backendViews) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	d, err := v.mgr.GetOwned(db, tenantID)
	if err != nil {
		return nil, err
	}
	return &backendView{db: d}, nil
}

// withBackendViews installs backendViews over mgr on the store.
func withBackendViews(mgr *database.Manager) TenantTransferStoreOption {
	return func(s *TenantTransferStore) { s.SetDatabaseViews(backendViews{mgr: mgr}) }
}

type backendView struct {
	MVCCKVServicer
	db *database.Database
}

func (b *backendView) Put(ctx context.Context, key string, value []byte) error {
	return b.db.Backend().Put(ctx, []byte(key), value)
}

func (b *backendView) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := b.db.Backend().Get(ctx, []byte(key))
	if err != nil || v == nil {
		return nil, &KeyNotFoundError{Key: key}
	}
	return v, nil
}

func (b *backendView) ListAll(ctx context.Context, prefix string) ([]string, error) {
	kvs, err := b.db.Backend().Range(ctx, []byte{}, nil, 0)
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, kv := range kvs {
		if strings.HasPrefix(string(kv.Key), prefix) {
			keys = append(keys, string(kv.Key))
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func TestTenantTransferStore_RefusesWithoutViews(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", map[string]string{"k": "v"})
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	var refused *TenantTransferViewsNotInstalledError
	if _, err := store.SnapshotTenantDatabase(ctx, "acme", "orders"); !errors.As(err, &refused) {
		t.Fatalf("SnapshotTenantDatabase err = %v, want *TenantTransferViewsNotInstalledError", err)
	}
	empty, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "fresh", empty); !errors.As(err, &refused) {
		t.Fatalf("RestoreTenantDatabase err = %v, want *TenantTransferViewsNotInstalledError", err)
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 1 {
		t.Fatalf("a refused restore created a database: %v", names)
	}
}

// vanishingView lists a key its Get then reports missing: a delete
// between the listing and the read.
type vanishingView struct{ backendView }

func (v *vanishingView) ListAll(context.Context, string) ([]string, error) {
	return []string{"a", "gone"}, nil
}

func (v *vanishingView) Get(_ context.Context, key string) ([]byte, error) {
	if key == "gone" {
		return nil, &KeyNotFoundError{Key: key}
	}
	return []byte("1"), nil
}

type vanishingViews struct{}

func (vanishingViews) MVCCService(string, string) (MVCCKVServicer, error) {
	return &vanishingView{}, nil
}

func TestTenantTransferStore_KeyDeletedDuringSnapshotIsAnError(t *testing.T) {
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(vanishingViews{})
	_, err := store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
	var changed *TenantDatabaseChangedError
	if !errors.As(err, &changed) {
		t.Fatalf("err = %v, want *TenantDatabaseChangedError", err)
	}
}
