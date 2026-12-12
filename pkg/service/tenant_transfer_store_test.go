package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sort"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// fakeTransferTenants is an in-memory TenantTransferTenants that records
// undone creates.
type fakeTransferTenants struct {
	mu      sync.Mutex
	tenants map[string]*tenant.TenantInfo
	undone  []string
	deleted []string
	noUndo  bool
}

func newFakeTransferTenants(infos ...*tenant.TenantInfo) *fakeTransferTenants {
	f := &fakeTransferTenants{tenants: map[string]*tenant.TenantInfo{}}
	for _, info := range infos {
		f.tenants[info.ID] = info
	}
	return f
}

func (f *fakeTransferTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.tenants[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return info, nil
}

func (f *fakeTransferTenants) CreateTenant(_ context.Context, id, name string, iso tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.tenants[id]; ok {
		return nil, errors.New("tenant exists")
	}
	info := &tenant.TenantInfo{ID: id, Name: name, IsolationType: iso}
	f.tenants[id] = info
	return info, nil
}

func (f *fakeTransferTenants) DeleteTenant(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tenants, id)
	f.deleted = append(f.deleted, id)
	return nil
}

// undoingTransferTenants adds UndoCreateTenant.
type undoingTransferTenants struct{ *fakeTransferTenants }

func (f undoingTransferTenants) UndoCreateTenant(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tenants, id)
	f.undone = append(f.undone, id)
	return nil
}

func newTransferManager(t *testing.T) *database.Manager {
	t.Helper()
	mgr := databasetest.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func seedTransferDatabase(t *testing.T, mgr *database.Manager, tenantID, name string, kvs map[string]string) {
	t.Helper()
	db, err := mgr.Create(database.DatabaseConfig{TenantID: tenantID, Name: name, Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("create %s/%s: %v", tenantID, name, err)
	}
	for k, v := range kvs {
		if err := db.Backend().Put(context.Background(), []byte(k), []byte(v)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
}

func readTransferDatabase(t *testing.T, mgr *database.Manager, tenantID, name string) map[string]string {
	t.Helper()
	db, err := mgr.GetOwned(name, tenantID)
	if err != nil {
		t.Fatalf("get %s/%s: %v", tenantID, name, err)
	}
	kvs, err := db.Backend().Range(context.Background(), []byte{}, nil, 0)
	if err != nil {
		t.Fatalf("range %s/%s: %v", tenantID, name, err)
	}
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		out[string(kv.Key)] = string(kv.Value)
	}
	return out
}

func equalStringMaps(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// TestTenantTransferStore_ExportImportRoundTrip exports a tenant's real
// databases from one manager and imports them into another: the
// importing side holds the same tenant, the same databases and the same
// pairs.
func TestTenantTransferStore_ExportImportRoundTrip(t *testing.T) {
	ctx := context.Background()
	orders := map[string]string{"o/1": "widget", "o/2": "gadget", "o/\x00bin": "\x00\xff"}
	users := map[string]string{"u/alice": "admin"}

	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", orders)
	seedTransferDatabase(t, srcMgr, "acme", "users", users)
	seedTransferDatabase(t, srcMgr, "other", "secret", map[string]string{"k": "not acme's"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants)
	SetTenantTransferStore(exporter, srcStore, srcStore)

	keyRef := writeTestKeyFile(t, 0xE1)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != "users" {
		t.Fatalf("exported databases = %v, want [orders users]", got)
	}

	dstMgr := newTransferManager(t)
	dstTenants := newFakeTransferTenants()
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants)
	SetTenantTransferStore(importer, dstStore, dstStore)
	imported, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationBarrier})
	if err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" || imported.Isolation != tenant.IsolationBarrier {
		t.Fatalf("imported = %+v, want acme on barrier", imported)
	}
	info, err := dstTenants.GetTenant(ctx, "acme")
	if err != nil || info.Name != "Acme" || info.IsolationType != tenant.IsolationBarrier {
		t.Fatalf("imported tenant = %+v (%v), want Acme on barrier", info, err)
	}
	names, err := dstMgr.TenantDatabases(ctx, "acme")
	if err != nil {
		t.Fatalf("TenantDatabases: %v", err)
	}
	sort.Strings(names)
	if len(names) != 2 || names[0] != "orders" || names[1] != "users" {
		t.Fatalf("imported databases = %v, want [orders users]", names)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "orders"); !equalStringMaps(got, orders) {
		t.Fatalf("orders = %v, want %v", got, orders)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "users"); !equalStringMaps(got, users) {
		t.Fatalf("users = %v, want %v", got, users)
	}
	if others, _ := dstMgr.TenantDatabases(ctx, "other"); len(others) != 0 {
		t.Fatalf("another tenant's databases were imported: %v", others)
	}
}

// TestTenantTransferStore_DeleteImportedTenant drops the imported
// databases and undoes the create, so the same id can be imported again.
func TestTenantTransferStore_DeleteImportedTenant(t *testing.T) {
	ctx := context.Background()
	for _, undo := range []bool{true, false} {
		mgr := newTransferManager(t)
		fake := newFakeTransferTenants()
		var tenants TenantTransferTenants = fake
		if undo {
			tenants = undoingTransferTenants{fake}
		}
		store := NewTenantTransferStore(mgr, tenants)
		if err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix); err != nil {
			t.Fatalf("CreateImportedTenant: %v", err)
		}
		snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory},
			[]database.KeyValue{{Key: []byte("k"), Value: []byte("v")}})
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap); err != nil {
			t.Fatalf("RestoreTenantDatabase: %v", err)
		}
		if err := store.DeleteImportedTenant(ctx, "acme"); err != nil {
			t.Fatalf("DeleteImportedTenant: %v", err)
		}
		if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
			t.Fatalf("undo=%t: databases left behind: %v", undo, names)
		}
		if _, err := fake.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
			t.Fatalf("undo=%t: tenant left behind (err=%v)", undo, err)
		}
		if undo && (len(fake.undone) != 1 || len(fake.deleted) != 0) {
			t.Fatalf("undo=%t: undone=%v deleted=%v, want the create undone", undo, fake.undone, fake.deleted)
		}
		if !undo && len(fake.deleted) != 1 {
			t.Fatalf("undo=%t: deleted=%v, want the tenant deleted", undo, fake.deleted)
		}
	}
}

// TestTenantTransferStore_ListRefusesUnknownTenant refuses to export a
// tenant the tenant service does not know.
func TestTenantTransferStore_ListRefusesUnknownTenant(t *testing.T) {
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants())
	if _, err := store.ListTenantDatabases(context.Background(), "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("ListTenantDatabases(ghost) err = %v, want ErrTenantNotFound", err)
	}
}

// TestTenantTransfer_NotConfigured refuses both verbs on a service with
// no store installed.
func TestTenantTransfer_NotConfigured(t *testing.T) {
	svc := newTenantExportService(t)
	var notConfigured *TenantTransferNotConfiguredError
	if _, err := svc.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: "k"}); !errors.As(err, &notConfigured) {
		t.Fatalf("ExportTenantBundle err = %v, want *TenantTransferNotConfiguredError", err)
	}
	if _, err := svc.ImportTenantBundle(context.Background(), ImportTenantOptions{Isolation: tenant.IsolationPrefix}); !errors.As(err, &notConfigured) {
		t.Fatalf("ImportTenantBundle err = %v, want *TenantTransferNotConfiguredError", err)
	}
}

// TestTenantDatabaseSnapshot_Codec round-trips a snapshot and refuses a
// malformed one.
func TestTenantDatabaseSnapshot_Codec(t *testing.T) {
	cfg := tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, Mode: database.DatabaseMode("kv"), StorageCodec: "raw"}
	kvs := []database.KeyValue{{Key: []byte("a"), Value: []byte("1")}, {Key: []byte("b"), Value: nil}}
	data, err := encodeTenantDatabaseSnapshot(cfg, kvs)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	gotCfg, gotKVs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if gotCfg != cfg || len(gotKVs) != 2 || !bytes.Equal(gotKVs[0].Key, []byte("a")) || !bytes.Equal(gotKVs[0].Value, []byte("1")) || len(gotKVs[1].Value) != 0 {
		t.Fatalf("decode = %+v %+v, want %+v %+v", gotCfg, gotKVs, cfg, kvs)
	}
	bad := map[string][]byte{
		"empty":         nil,
		"wrong version": append([]byte{9}, data[1:]...),
		"truncated":     data[:len(data)-1],
		"trailing":      append(append([]byte(nil), data...), 0),
	}
	for name, b := range bad {
		var snapErr *TenantDatabaseSnapshotError
		if _, _, err := decodeTenantDatabaseSnapshot(b); !errors.As(err, &snapErr) {
			t.Fatalf("%s: err = %v, want *TenantDatabaseSnapshotError", name, err)
		}
	}
}
