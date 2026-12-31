package database

import (
	"context"
	"path/filepath"
	"testing"
)

// A drop that stops after deleting the catalog record, and before it
// removes the roots file (dropStepCatalogDeleted), leaves that file's
// records behind. A later create of the name on another member is a new
// generation, and this member opens it after its restart: the records of
// the earlier generation are forgotten, not checked against the new
// database's roots (round 7 finding 5, D3 of docs/plans/923.md).
func TestDrop_CrashAfterCatalogDeletedDoesNotRefuseASuccessorCreatedElsewhere(t *testing.T) {
	base := t.TempDir()
	node := filepath.Join(base, "node")
	catalogPath := filepath.Join(base, "catalog.json")
	m := newDropCrashManager(t, base, node, catalogPath, false)
	if _, err := m.Create(DatabaseConfig{Name: dropCrashName, Backend: BackendPebble}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	dbDir := m.dbDir("", dropCrashName)
	dropCrashingAt(t, m, dropCrashName, dropStepCatalogDeleted)
	left, err := readAdoptedRoots(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) == 0 {
		t.Fatal("setup: the crashed drop left no root records")
	}
	for path, rec := range left {
		if rec.Made && rec.Generation != 1 {
			t.Fatalf("setup: record of %s has generation %d, want the first create's (1)", path, rec.Generation)
		}
	}
	_ = m.Close()

	other := newDropCrashManager(t, base, filepath.Join(base, "other-node"), catalogPath, false)
	if _, err := other.Create(DatabaseConfig{Name: dropCrashName, Backend: BackendPebble}); err != nil {
		t.Fatalf("Create of the successor on another member: %v", err)
	}
	if err := other.Close(); err != nil {
		t.Fatalf("Close of the other member: %v", err)
	}

	restarted := newDropCrashManager(t, base, node, catalogPath, false)
	defer func() { _ = restarted.Close() }()
	if err := restarted.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll after the restart: %v", err)
	}
	if _, err := restarted.Get(dropCrashName); err != nil {
		t.Fatalf("successor after the restart: %v, want it open", err)
	}
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	for path, rec := range records {
		if rec.Generation == 1 {
			t.Fatalf("record of %s from generation %d kept after the successor opened", path, rec.Generation)
		}
	}
}
