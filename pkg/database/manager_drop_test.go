package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// TestManager_DropKeepsForeignEntriesOfAdoptedDataDir creates a Pebble
// database on the real Manager over an explicit data directory that already
// holds an operator's files, drops it, and checks the operator's files
// survive while every entry the store wrote is gone (go-qrdb#923 r7 P0).
func TestManager_DropKeepsForeignEntriesOfAdoptedDataDir(t *testing.T) {
	m, f, _ := newRootedManager(t)
	f.base = t.TempDir()
	dir := filepath.Join(f.base, "app-data")
	if err := os.MkdirAll(filepath.Join(dir, "keep"), 0o750); err != nil {
		t.Fatal(err)
	}
	foreignFile := filepath.Join(dir, "operator-notes.txt")
	if err := os.WriteFile(foreignFile, []byte("not the database's"), 0o600); err != nil {
		t.Fatal(err)
	}
	foreignNested := filepath.Join(dir, "keep", "x")
	if err := os.WriteFile(foreignNested, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := m.Create(DatabaseConfig{Name: "app", Backend: BackendPebble, DataDir: dir}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if got := entryNames(t, dir); len(got) <= 2 {
		t.Fatalf("entries before the drop = %v, want the store's beside the foreign two", got)
	}

	if err := m.Drop(context.Background(), "app"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	for _, p := range []string{foreignFile, foreignNested} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("foreign %s after the drop: %v, want it kept", p, err)
		}
	}
	if got, want := entryNames(t, dir), []string{"keep", "operator-notes.txt"}; !equalStrings(got, want) {
		t.Fatalf("entries after the drop = %v, want only the foreign %v", got, want)
	}
}

// TestManager_DropRemovesTheDataDirItMade checks that an explicit data
// directory the create made itself is removed whole by the drop.
func TestManager_DropRemovesTheDataDirItMade(t *testing.T) {
	m, f, _ := newRootedManager(t)
	f.base = t.TempDir()
	dir := filepath.Join(f.base, "app-data")

	if _, err := m.Create(DatabaseConfig{Name: "app", Backend: BackendPebble, DataDir: dir}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := m.Drop(context.Background(), "app"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("data dir after the drop: stat err = %v, want it removed", err)
	}
}

// TestManager_DropKeepsAdoptedDataDir proves invariant D1 (go-qrdb#923
// review round 2 P0): the store of a database whose explicit data directory
// already existed lives in a directory of its own the create made inside it;
// a drop removes that directory alone and keeps the adopted one -- empty at
// the create or not -- with every entry put in it after the create.
func TestManager_DropKeepsAdoptedDataDir(t *testing.T) {
	for _, backend := range []BackendType{BackendPebble, BackendFile} {
		t.Run(string(backend), func(t *testing.T) {
			m, f, _ := newRootedManager(t)
			f.base = t.TempDir()
			dir := filepath.Join(f.base, "app-data")
			if err := os.MkdirAll(dir, 0o750); err != nil {
				t.Fatal(err)
			}
			db, err := m.Create(DatabaseConfig{Name: "app", Backend: backend, DataDir: dir})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			store := db.Config().DataDir
			if filepath.Dir(store) != dir || !strings.HasPrefix(filepath.Base(store), adoptedStorePrefix+"app-") {
				t.Fatalf("store root of an adopted data dir = %q, want a qrdb-app-* directory inside %q", store, dir)
			}
			if got := entryNames(t, dir); len(got) != 1 {
				t.Fatalf("adopted data dir after the create = %v, want the store directory alone", got)
			}
			// An operator's files put beside the store after the create.
			writeForeign(t, dir, "later.txt", filepath.Join("later", "y"))
			if err := m.Drop(context.Background(), "app"); err != nil {
				t.Fatalf("Drop: %v", err)
			}
			requireForeign(t, "after the drop", dir, []string{"later.txt", filepath.Join("later", "y")}, []string{"later", "later.txt"})
		})
	}
	t.Run("empty", func(t *testing.T) {
		m, f, _ := newRootedManager(t)
		f.base = t.TempDir()
		dir := filepath.Join(f.base, "app-data")
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		if _, err := m.Create(DatabaseConfig{Name: "app", Backend: BackendPebble, DataDir: dir}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := m.Drop(context.Background(), "app"); err != nil {
			t.Fatalf("Drop: %v", err)
		}
		if got := entryNames(t, dir); len(got) != 0 {
			t.Fatalf("adopted empty data dir after the drop = %v, want it kept and empty", got)
		}
	})
}

// TestRemoveStoreRoot_RefusesReplacedDirectory proves invariant D4 (go-qrdb
// #923 review round 2): a store root replaced by another directory at the
// same path -- created or adopted -- is not removed: it does not hold the
// token the create recorded, so the drop fails with *StoreRootSwappedError
// (Replaced) and every file in the replacement stays.
func TestRemoveStoreRoot_RefusesReplacedDirectory(t *testing.T) {
	for _, adopted := range []bool{false, true} {
		name := "created-root"
		if adopted {
			name = "adopted-root"
		}
		t.Run(name, func(t *testing.T) {
			m, f, _ := newRootedManager(t)
			f.base = t.TempDir()
			dir := filepath.Join(f.base, "app-data")
			if adopted {
				writeForeign(t, dir, "operator-notes.txt")
			}
			db, err := m.Create(DatabaseConfig{Name: "app", Backend: BackendPebble, DataDir: dir})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			store := db.Config().DataDir
			if err := m.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := os.Rename(store, store+".moved"); err != nil {
				t.Fatal(err)
			}
			victim := []string{"a.sst", "MANIFEST", filepath.Join("sub", "b")}
			writeForeign(t, store, victim...)
			dbDir := m.dbDir(db.Config().TenantID, "app")

			err = removeStoreRoot(dbDir, store)
			var swapped *StoreRootSwappedError
			if !errors.As(err, &swapped) || !swapped.Replaced || swapped.Root != store {
				t.Fatalf("removeStoreRoot over a replaced root = %v, want *StoreRootSwappedError{Root: %q, Replaced}", err, store)
			}
			requireForeign(t, "after the refused removal", store, victim, []string{"MANIFEST", "a.sst", "sub"})
			// The directory the create made is still removed by token.
			if err := os.RemoveAll(store); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(store+".moved", store); err != nil {
				t.Fatal(err)
			}
			if err := removeStoreRoot(dbDir, store); err != nil {
				t.Fatalf("removeStoreRoot of the recorded root: %v", err)
			}
			if _, err := os.Lstat(store); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("recorded root after the removal: %v, want it removed", err)
			}
		})
	}
}

func entryNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
