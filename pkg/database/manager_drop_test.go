package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

// TestManager_DropKeepsForeignEntriesOfAdoptedDataDir creates a Pebble
// database on the real Manager over an explicit data directory that already
// holds an operator's files, drops it, and checks the operator's files
// survive while every entry the store wrote is gone (go-qrdb#923 r7 P0).
func TestManager_DropKeepsForeignEntriesOfAdoptedDataDir(t *testing.T) {
	m, _, _ := newRootedManager(t)
	dir := filepath.Join(t.TempDir(), "app-data")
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
	m, _, _ := newRootedManager(t)
	dir := filepath.Join(t.TempDir(), "app-data")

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

// TestManager_DropRemovesAdoptedEmptyDataDir checks that an explicit data
// directory that existed empty is removed once the store's entries are gone.
func TestManager_DropKeepsAdoptedEmptyDataDir(t *testing.T) {
	m, _, _ := newRootedManager(t)
	dir := filepath.Join(t.TempDir(), "app-data")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	db, err := m.Create(DatabaseConfig{Name: "app", Backend: BackendPebble, DataDir: dir})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if want := filepath.Join(dir, adoptedStorePrefix+"app"); db.Config().DataDir != want {
		t.Fatalf("DataDir on an adopted root = %q, want its own entry %q", db.Config().DataDir, want)
	}
	if err := m.Drop(context.Background(), "app"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	// The directory existed before the database: it is not the database's
	// to remove (D1), only the entry the database made in it.
	if got := entryNames(t, dir); len(got) != 0 {
		t.Fatalf("adopted data dir after the drop holds %v, want it empty", got)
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
