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

// MVCCService refuses as a node whose state machine is not MVCC does
// (--sm pebble): the store reads and writes through the KV view instead.
func (v backendViews) MVCCService(string, string) (MVCCKVServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (v backendViews) LeaseService(string, string) (LeaseServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (v backendViews) KVService(tenantID, db string) (KVServicer, error) {
	if db == "" {
		// The tenant's default database: never written in these tests.
		return &backendView{db: nil}, nil
	}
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
	if b.db == nil {
		return nil, nil
	}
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
	return nil, &MVCCBackendRequiredError{}
}

func (vanishingViews) LeaseService(string, string) (LeaseServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (vanishingViews) KVService(string, string) (KVServicer, error) {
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

// snapshotThroughFake reads acme/orders from views after seed puts its
// pairs through the database's view.
func snapshotThroughFake(t *testing.T, views *fakeDatabaseViews, seed func(view *fakeDatabaseView)) ([]byte, error) {
	t.Helper()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(views)
	seed(views.view("acme", "orders"))
	return store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
}

// TestTenantTransferStore_SnapshotIsOnePointInTime updates two keys
// together while the snapshot is being read: the snapshot holds both old
// values, never one old and one new.
func TestTenantTransferStore_SnapshotIsOnePointInTime(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, views, func(view *fakeDatabaseView) {
		for _, k := range []string{"a", "b"} {
			if err := view.Put(ctx, k, []byte("old")); err != nil {
				t.Fatal(err)
			}
		}
		views.onRevision = func() {
			for _, k := range []string{"a", "b"} {
				if err := view.Put(ctx, k, []byte("new")); err != nil {
					t.Error(err)
				}
			}
		}
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	_, pairs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 2 || string(pairs[0].Value) != "old" || string(pairs[1].Value) != "old" {
		t.Fatalf("snapshot = %+v, want both keys at their old value", pairs)
	}
}

// TestTenantTransferStore_SnapshotOfCompactedRevisionFails fails the
// export when its pinned revision is compacted under the read.
func TestTenantTransferStore_SnapshotOfCompactedRevisionFails(t *testing.T) {
	views := newFakeDatabaseViews()
	_, err := snapshotThroughFake(t, views, func(view *fakeDatabaseView) {
		if err := view.Put(context.Background(), "a", []byte("1")); err != nil {
			t.Fatal(err)
		}
		views.onRevision = func() {
			views.mu.Lock()
			views.compacted = views.rev + 1
			views.mu.Unlock()
		}
	})
	var compacted *RevisionCompactedError
	if !errors.As(err, &compacted) {
		t.Fatalf("err = %v, want *RevisionCompactedError", err)
	}
}

// TestTenantTransferStore_ImportedLeasedKeyExpires exports a key attached
// to a lease and imports it: the imported key is attached to a lease with
// the TTL it had left, and is gone once that lease expires. A key with
// no lease is still there.
func TestTenantTransferStore_ImportedLeasedKeyExpires(t *testing.T) {
	ctx := context.Background()
	src := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, src, func(view *fakeDatabaseView) {
		l, err := fakeLeases{views: src}.Grant(ctx, 45)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := view.PutWithLease(ctx, "session", []byte("s"), l.ID); err != nil {
			t.Fatal(err)
		}
		if err := view.Put(ctx, "durable", []byte("d")); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}

	dst := newFakeDatabaseViews()
	dstMgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	store := NewTenantTransferStore(dstMgr, tenants, fakeTransferOnboarding(tenants))
	store.SetDatabaseViews(dst)
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	view := dst.view("acme", "orders")
	kvs, _, _, err := view.Range(ctx, []byte("session"), nil)
	if err != nil || len(kvs) != 1 || kvs[0].LeaseID == 0 {
		t.Fatalf("imported leased key = %+v, %v; want one key attached to a lease", kvs, err)
	}
	if l, err := (fakeLeases{views: dst}).TimeToLive(ctx, kvs[0].LeaseID); err != nil || l.RemainingTTL != 45 {
		t.Fatalf("imported lease = %+v, %v; want 45s remaining", l, err)
	}
	dst.expire(kvs[0].LeaseID)
	if _, err := view.Get(ctx, "session"); err == nil {
		t.Fatal("the imported leased key outlived its lease")
	}
	if v, err := view.Get(ctx, "durable"); err != nil || string(v) != "d" {
		t.Fatalf("unleased key = %q, %v", v, err)
	}
}

// TestTenantTransferStore_KVOnlyViewRoundTrip exports and imports through
// a node whose state machine is not MVCC (--sm pebble): the store reads
// and writes through the KV view.
func TestTenantTransferStore_KVOnlyViewRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"k1": "v1", "k2": "v2"})
	src := NewTenantTransferStore(srcMgr, newFakeTransferTenants(), withBackendViews(srcMgr))
	data, err := src.SnapshotTenantDatabase(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	dstMgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	dst := NewTenantTransferStore(dstMgr, tenants, withBackendViews(dstMgr), fakeTransferOnboarding(tenants))
	if _, err := dst.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	if err := dst.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	d, err := dstMgr.GetOwned("orders", "acme")
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"k1": "v1", "k2": "v2"} {
		if v, err := d.Backend().Get(ctx, []byte(k)); err != nil || string(v) != want {
			t.Fatalf("%s = %q, %v; want %q", k, v, err, want)
		}
	}
}
