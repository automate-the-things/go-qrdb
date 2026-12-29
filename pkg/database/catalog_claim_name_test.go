package database

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

const secretName = "payrollledger"

// requireNoName fails when a key or a value of the system store holds name.
func requireNoName(t *testing.T, system kvstore.KVStore, step, name string) {
	t.Helper()
	if err := system.Scan(context.Background(), "", func(key string, value []byte) error {
		if strings.Contains(key, name) || bytes.Contains(value, []byte(name)) {
			t.Errorf("after the %s, system store record %s = %s holds the database's name", step, key, value)
		}
		return nil
	}); err != nil {
		t.Fatalf("scan the system store after the %s: %v", step, err)
	}
}

// TestKVCatalog_RootClaimsHoldNoDatabaseName: from its create through a
// relocation, including one whose claim still holds both roots, to its drop,
// no key and no value of the system store holds the name of an isolated
// tenant's database. The default data directory ends in the name; the claim
// covers its parent. The directory it moves to is the operator's and is
// claimed exactly.
func TestKVCatalog_RootClaimsHoldNoDatabaseName(t *testing.T) {
	ctx := context.Background()
	cat, system, _, _ := newFaultCatalog(t)
	meta := DatabaseMeta{
		ID: "test-id", TenantID: "iso", Name: secretName, Incarnation: "i1", Backend: BackendMemory,
		DataDir: "/data/tenants/iso/databases/" + secretName, DataDirDefault: true,
	}
	if err := cat.Create(ctx, meta); err != nil {
		t.Fatalf("Create: %v", err)
	}
	requireNoName(t, system, "create", secretName)
	if claim := readClaim(t, cat, meta); claim.DataDir != "/data/tenants/iso/databases" || claim.Incarnation != "i1" {
		t.Fatalf("claim = %+v, want i1 over the default directory's parent", claim)
	}

	boom := errors.New("system store down")
	system.failOn("CompareAndSwap", RootClaimKeyPrefix, boom)
	move := func(rec *DatabaseMeta) error {
		rec.DataDir, rec.DataDirDefault = "/new/volume", false
		return nil
	}
	// The record moves and the settle of its claim fails, which leaves the
	// claim holding both roots.
	if err := cat.Update(ctx, "iso", secretName, "i1", move); !errors.Is(err, boom) || strings.Contains(err.Error(), secretName) {
		t.Fatalf("Update = %v, want %v and no database name", err, boom)
	}
	claim := readClaim(t, cat, meta)
	if claim.Prior == nil || claim.Prior.Name != "" || claim.Prior.DataDir != "/data/tenants/iso/databases" || claim.DataDir != "/new/volume" {
		t.Fatalf("claim of an unsettled relocation = %+v, want both roots and no name", claim)
	}
	requireNoName(t, system, "unsettled relocation", secretName)

	system.failOn("", "", nil)
	if err := cat.Update(ctx, "iso", secretName, "i1", moveTo("/newer/volume")); err != nil {
		t.Fatalf("Update: %v", err)
	}
	requireNoName(t, system, "relocation", secretName)
	roots, err := cat.ListRoots(ctx)
	if err != nil {
		t.Fatalf("ListRoots: %v", err)
	}
	if !slices.ContainsFunc(roots, func(r DatabaseMeta) bool { return r.DataDir == "/newer/volume" }) {
		t.Fatalf("roots after the relocation = %+v, want /newer/volume", roots)
	}

	if err := cat.Delete(ctx, "iso", secretName, "i1", ""); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	requireNoName(t, system, "drop", secretName)
	if claimExists(t, system, "iso", "i1") {
		t.Fatal("the drop kept the root claim")
	}
}

// TestManager_IsolatedDatabaseLifecycleKeepsItsNameOutOfTheSystemStore: a
// database created and dropped through the manager in an isolated tenant,
// in its default directory, leaves no trace of its name in the system store,
// and still reserves its root while the tenant is sealed.
func TestManager_IsolatedDatabaseLifecycleKeepsItsNameOutOfTheSystemStore(t *testing.T) {
	ctx := context.Background()
	m, _, _ := newRootedManager(t)
	m.SetKeyspaceReclaimer(&spyReclaimer{})
	homes := &sealableHomes{
		isolatedHomes: isolatedHomes{homes: map[string]kvstore.KVStore{"iso": kvstoretest.NewGuardedMemoryStore()}},
		sealed:        map[string]bool{},
	}
	system := kvstoretest.NewGuardedMemoryStore()
	cat, err := NewKVCatalog(system, homes)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	m.SetCatalog(cat)
	db, err := m.Create(DatabaseConfig{TenantID: "iso", Name: secretName, Backend: BackendMemory})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	requireNoName(t, system, "create", secretName)

	// The directory that holds the database's own, named after it.
	parent := filepath.Dir(filepath.Dir(db.dataDir))
	homes.sealed["iso"] = true
	_, err = m.Create(DatabaseConfig{Name: "evil", Backend: BackendMemory, DataDir: parent})
	var conflict *DataDirConflictError
	if !errors.As(err, &conflict) || conflict.With != "tenant iso" || strings.Contains(err.Error(), secretName) {
		t.Fatalf("Create over the sealed tenant's root %s: err = %v, want *DataDirConflictError with tenant iso", parent, err)
	}
	homes.sealed["iso"] = false

	if err := m.DropForTenant(tenantContext("iso"), secretName); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	requireNoName(t, system, "drop", secretName)
	if err := system.Scan(ctx, RootClaimKeyPrefix, func(key string, _ []byte) error {
		t.Errorf("the drop left root claim %s", key)
		return nil
	}); err != nil {
		t.Fatalf("Scan claims: %v", err)
	}
}

// TestKVCatalog_RecordWithoutIncarnation: a root claim names its record by
// incarnation alone, so a create with none is refused before it writes
// anything, and a tenant holding an older record with none is never marked
// as claimed: once sealed, its roots are unknown and the listing fails.
func TestKVCatalog_RecordWithoutIncarnation(t *testing.T) {
	ctx := context.Background()
	var refused *rootClaimIncarnationError

	t.Run("create is refused", func(t *testing.T) {
		cat, system, home, _ := newSealableCatalog(t)
		err := cat.Create(ctx, DatabaseMeta{ID: "test-id", TenantID: "iso", Name: secretName, Backend: BackendMemory, DataDir: "/r"})
		if !errors.As(err, &refused) || refused.TenantID != "iso" || strings.Contains(refused.Error(), secretName) {
			t.Fatalf("Create = %v, want *rootClaimIncarnationError of iso", err)
		}
		for store, kv := range map[string]kvstore.KVStore{"system": system, "home": home} {
			if err := kv.Scan(ctx, "", func(key string, _ []byte) error {
				t.Errorf("the refused create wrote %s in the %s store", key, store)
				return nil
			}); err != nil {
				t.Fatalf("Scan %s: %v", store, err)
			}
		}
	})

	t.Run("older record leaves the tenant unmarked", func(t *testing.T) {
		cat, system, home, homes := newSealableCatalog(t)
		putRecord(t, home, DatabaseMeta{TenantID: "iso", Name: secretName, Backend: BackendMemory, DataDir: "/old"})
		if err := cat.Create(ctx, DatabaseMeta{ID: "test-id", TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/app"}); err != nil {
			t.Fatalf("Create beside an older record: %v", err)
		}
		if err := cat.Update(ctx, "iso", secretName, "", moveTo("/new")); err != nil {
			t.Fatalf("Update of the older record: %v", err)
		}
		requireNoName(t, system, "update", secretName)
		homes.sealed["iso"] = true
		if roots, err := cat.ListRoots(ctx); err == nil {
			t.Fatalf("ListRoots of a sealed tenant with an unclaimed record = %+v, want an error", roots)
		}
	})

	t.Run("move in a marked tenant is refused", func(t *testing.T) {
		cat, system, home, _ := newSealableCatalog(t)
		if err := system.Put(ctx, rootClaimIndexedKey("iso"), []byte("1")); err != nil {
			t.Fatal(err)
		}
		putRecord(t, home, DatabaseMeta{TenantID: "iso", Name: secretName, Backend: BackendMemory, DataDir: "/old"})
		if err := cat.Update(ctx, "iso", secretName, "", moveTo("/new")); !errors.As(err, &refused) {
			t.Fatalf("Update = %v, want *rootClaimIncarnationError", err)
		}
		if rec, err := cat.Get(ctx, "iso", secretName); err != nil || rec.DataDir != "/old" {
			t.Fatalf("record after the refused move = %+v, %v; want it unchanged", rec, err)
		}
	})

	t.Run("move with an unreadable marker is refused", func(t *testing.T) {
		cat, system, home, _ := newFaultCatalog(t)
		putRecord(t, home, DatabaseMeta{TenantID: "iso", Name: secretName, Backend: BackendMemory, DataDir: "/old"})
		boom := errors.New("system store down")
		system.failOn("Exists", RootClaimIndexedPrefix, boom)
		if err := cat.Update(ctx, "iso", secretName, "", moveTo("/new")); !errors.Is(err, boom) {
			t.Fatalf("Update = %v, want %v", err, boom)
		}
	})
}

// TestManager_ForeignRecordErrorsNameNoDatabase: a root check that fails on
// a record of another tenant reports that one exists, not what it is called;
// one that fails on the caller's own tenant's record reports it in full.
func TestManager_ForeignRecordErrorsNameNoDatabase(t *testing.T) {
	m := NewManager(slog.New(slog.DiscardHandler), t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	self := keyFor("iso", "mine")
	boom := errors.New("store down")
	for name, tc := range map[string]struct {
		err      error
		withheld bool
	}{
		"foreign record read":     {&CatalogReadError{Key: CatalogKey("acme", secretName), Err: boom}, true},
		"foreign revision read":   {&CatalogReadError{Key: catalogRevisionKey("acme", secretName), Err: boom}, true},
		"foreign record write":    {&CatalogWriteError{Key: CatalogKey("acme", secretName), Err: boom}, true},
		"nested foreign record":   {&OpenError{Name: "mine", Err: &CatalogReadError{Key: CatalogKey("acme", secretName), Err: boom}}, true},
		"own record":              {&CatalogReadError{Key: CatalogKey("iso", "mine"), Err: boom}, false},
		"error that names no key": {boom, false},
	} {
		t.Run(name, func(t *testing.T) {
			got := m.foreignCatalogErr(self, tc.err)
			if !errors.Is(got, boom) {
				t.Fatalf("got %v, which does not wrap its cause", got)
			}
			if tc.withheld && strings.Contains(got.Error(), secretName) {
				t.Fatalf("got %v, which names another tenant's database", got)
			}
			if !tc.withheld && got.Error() != tc.err.Error() {
				t.Fatalf("got %v, want %v as it is", got, tc.err)
			}
		})
	}
	if got := conflictWith(self, "iso", "app"); got != "app" {
		t.Fatalf("conflictWith in the caller's tenant = %q, want app", got)
	}
}
