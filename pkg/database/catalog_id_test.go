package database

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TestNewDatabaseID_IsOpaqueAndNeverReused: a database id is 128 random
// bits, hex encoded, and no two allocations collide.
func TestNewDatabaseID_IsOpaqueAndNeverReused(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		id, err := NewDatabaseID()
		if err != nil {
			t.Fatalf("NewDatabaseID: %v", err)
		}
		raw, err := hex.DecodeString(id)
		if err != nil || len(raw) != 16 {
			t.Fatalf("id %q is not 128 bits of hex", id)
		}
		if seen[id] {
			t.Fatalf("id %q allocated twice", id)
		}
		seen[id] = true
	}
}

// TestKVCatalog_CreateRefusesARecordWithoutAnID: every record outside the
// catalog names the database by its id, so a record with none is refused.
func TestKVCatalog_CreateRefusesARecordWithoutAnID(t *testing.T) {
	cat, _ := newTestCatalog(t, nil)
	err := cat.Create(context.Background(), DatabaseMeta{TenantID: "acme", Name: "orders", Backend: BackendMemory})
	var required *DatabaseIDRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("Create without an id: err = %v, want *DatabaseIDRequiredError", err)
	}
	if !strings.Contains(required.Error(), "orders") {
		t.Fatalf("DatabaseIDRequiredError = %q", required.Error())
	}
	cause := errors.New("cause")
	if idErr := (&DatabaseIDError{Err: cause}); !errors.Is(idErr, cause) || !strings.Contains(idErr.Error(), "database id") {
		t.Fatalf("DatabaseIDError = %q", idErr.Error())
	}
}

// TestManager_Create_RecordsTheDatabaseIDInTheCatalog: create allocates the
// id and stores it in the catalog record; the database and its info carry
// the same id; a database dropped and created again under the same name
// gets a different one.
func TestManager_Create_RecordsTheDatabaseIDInTheCatalog(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr := newCatalogManager(nil, dir)
	defer func() { _ = mgr.Close() }()

	db, err := mgr.Create(DatabaseConfig{Name: "orders", Backend: BackendMemory})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	meta, err := testCatalogFor(dir).Get(ctx, "", "orders")
	if err != nil {
		t.Fatalf("catalog Get: %v", err)
	}
	if meta.ID == "" || meta.ID != db.ID() || db.Info().ID != meta.ID {
		t.Fatalf("catalog id %q, database id %q, info id %q: want one non-empty id", meta.ID, db.ID(), db.Info().ID)
	}
	if strings.Contains(meta.ID, "orders") {
		t.Fatalf("id %q carries the database name", meta.ID)
	}

	if err := mgr.Drop(ctx, "orders"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	again, err := mgr.Create(DatabaseConfig{Name: "orders", Backend: BackendMemory})
	if err != nil {
		t.Fatalf("Create again: %v", err)
	}
	if again.ID() == "" || again.ID() == meta.ID {
		t.Fatalf("re-created database id %q, first id %q: an id must never be reused", again.ID(), meta.ID)
	}
}

// storedIDField returns the id stored for tenantID's database name, and
// whether one is stored at all. It is in the record's extension: an id in the
// record itself, which a released binary could not read, fails the test.
func storedIDField(t *testing.T, system kvstore.KVStore, tenantID, name string) (string, bool) {
	t.Helper()
	readAsReleased(t, system, tenantID, name)
	key := catalogExtensionKey(CatalogKey(tenantID, name))
	data, err := system.Get(context.Background(), key)
	if err != nil || data == nil {
		t.Fatalf("stored extension of %s/%s: %q, %v", tenantID, name, data, err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatalf("decode stored extension: %v", err)
	}
	raw, ok := fields["id"]
	if !ok {
		return "", false
	}
	var id string
	if err := json.Unmarshal(raw, &id); err != nil {
		t.Fatalf("decode stored id: %v", err)
	}
	return id, true
}

// TestManager_Provision_NodesAgreeOnTheNameAsID: a database every node
// provisions takes its name as its id, so nodes that provision it with no
// record to read from each other agree on the id, and through it on the
// placement key. The stored record has no id field, also after an update,
// and reads back with the name as the id. Dropped and provisioned again it
// has the same id.
func TestManager_Provision_NodesAgreeOnTheNameAsID(t *testing.T) {
	ctx := context.Background()
	cfg := DatabaseConfig{TenantID: "system", Name: "system", Backend: BackendMemory}
	provision := func(cat *KVCatalog) (*Manager, *Database) {
		t.Helper()
		mgr := NewManager(nil, t.TempDir())
		mgr.SetCatalog(cat)
		t.Cleanup(func() { _ = mgr.Close() })
		db, err := mgr.Provision(ctx, cfg)
		if err != nil {
			t.Fatalf("Provision: %v", err)
		}
		return mgr, db
	}
	catA, systemA := newTestCatalog(t, nil)
	catB, _ := newTestCatalog(t, nil)
	mgr, creator := provision(catA)
	_, reader := provision(catA)      // reads the record the first node wrote
	_, independent := provision(catB) // has no record of another node to read
	for _, db := range []*Database{creator, reader, independent} {
		if db.ID() != "system" || db.Info().ID != "system" {
			t.Fatalf("provisioned id %q, info id %q: want the name", db.ID(), db.Info().ID)
		}
	}

	checkStored := func(when string) {
		t.Helper()
		if id, ok := storedIDField(t, systemA, "system", "system"); ok {
			t.Fatalf("%s: the stored record has the id field %q, want none", when, id)
		}
		id, incarnation, ok, err := mgr.RecordedIdentity(ctx, "system", "system")
		if err != nil || !ok || id != "system" || incarnation != "" {
			t.Fatalf("%s: RecordedIdentity = %q, %q, %v, %v; want the name as the id", when, id, incarnation, ok, err)
		}
	}
	checkStored("provisioned")
	if err := catA.Update(ctx, "system", "system", "", func(rec *DatabaseMeta) error {
		rec.Dropping = true
		return nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	checkStored("updated")

	if err := catA.Delete(ctx, "system", "system", "", ""); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, again := provision(catA); again.ID() != "system" {
		t.Fatalf("provisioned again: id %q, want the name", again.ID())
	}
	checkStored("provisioned again")
}

// TestManager_Create_AfterAProvisionedNameStoresAFreshID: a caller's create
// under a name a node provisioned and dropped gets a fresh id, stored in its
// record, so it never resolves to the provisioned database's placement key.
func TestManager_Create_AfterAProvisionedNameStoresAFreshID(t *testing.T) {
	ctx := context.Background()
	cat, system := newTestCatalog(t, nil)
	mgr := NewManager(nil, t.TempDir())
	mgr.SetCatalog(cat)
	t.Cleanup(func() { _ = mgr.Close() })
	cfg := DatabaseConfig{Name: "orders", Backend: BackendMemory}
	if _, err := mgr.Provision(ctx, cfg); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	seen := map[string]bool{"orders": true}
	for range 2 {
		if err := mgr.Drop(ctx, "orders"); err != nil {
			t.Fatalf("Drop: %v", err)
		}
		db, err := mgr.Create(cfg)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		id, ok := storedIDField(t, system, "", "orders")
		if !ok || id != db.ID() || seen[id] {
			t.Fatalf("stored id %q (present %v), database id %q: want one fresh id", id, ok, db.ID())
		}
		seen[id] = true
	}
}
