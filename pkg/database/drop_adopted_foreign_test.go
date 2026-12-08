package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// TestDrop_AdoptedDataDir_KeepsFilesAddedAfterCreate pins invariant D1 for
// files put in an adopted data_dir while the database is live (Tenant
// review of #2046 at a0f190ff, B1): a drop removes only what the database
// recorded making there, so an operator's file or directory added after the
// create survives it, beside the one the root held before, and every file of
// the store is gone.
func TestDrop_AdoptedDataDir_KeepsFilesAddedAfterCreate(t *testing.T) {
	for _, raft := range []bool{false, true} {
		mode := "standalone"
		if raft {
			mode = "raft"
		}
		t.Run(mode, func(t *testing.T) {
			node := t.TempDir()
			catalogPath := filepath.Join(t.TempDir(), "catalog.json")
			appDir := filepath.Join(t.TempDir(), "app-data")
			writeForeign(t, appDir, "before.txt")

			m := newDropCrashManager(t, node, catalogPath, raft)
			t.Cleanup(func() { _ = m.Close() })
			db, err := m.Create(dropCrashConfig(appDir, raft))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			storeDir := filepath.Join(appDir, adoptedStorePrefix+dropCrashName)
			if got := db.Config().DataDir; got != storeDir {
				t.Fatalf("DataDir = %q, want the database's own entry %q", got, storeDir)
			}
			if err := db.Backend().Put(context.Background(), []byte("k"), []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if got := entryNames(t, storeDir); len(got) == 0 {
				t.Fatal("the store wrote nothing in its entry of the adopted root")
			}

			// Someone else writes in the root while the database is live.
			writeForeign(t, appDir, "after.txt", filepath.Join("backup", "snap.tar"))

			if err := m.Drop(context.Background(), dropCrashName); err != nil {
				t.Fatalf("Drop: %v", err)
			}
			requireForeign(t, "after the drop", appDir,
				[]string{"before.txt", "after.txt", filepath.Join("backup", "snap.tar")},
				[]string{"after.txt", "backup", "before.txt"})
			if _, err := os.Lstat(storeDir); !os.IsNotExist(err) {
				t.Fatalf("the store's entry after the drop: %v, want it removed", err)
			}
		})
	}
}

// TestRemoveStoreRoot_RefusesAdoptedRootItself: a store root that the
// record names as an adopted root is never removed, nor anything in it.
func TestRemoveStoreRoot_RefusesAdoptedRootItself(t *testing.T) {
	node := t.TempDir()
	dbDir := filepath.Join(node, "db")
	root := filepath.Join(t.TempDir(), "root")
	writeForeign(t, root, "theirs.txt")
	m := NewManager(nil, node)
	if err := os.MkdirAll(dbDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if _, err := m.claimAdoptedRoot(dbDir, root, "app"); err != nil {
		t.Fatalf("claimAdoptedRoot: %v", err)
	}
	var refused *AdoptedRootError
	if err := removeStoreRoot(dbDir, root); !errors.As(err, &refused) {
		t.Fatalf("removeStoreRoot of the adopted root = %v, want *AdoptedRootError", err)
	}
	requireForeign(t, "after the refused removal", root, []string{"theirs.txt"}, []string{"theirs.txt"})
}
