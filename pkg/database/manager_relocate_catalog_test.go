package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestManager_RelocateTenantDataDirsNoOps(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	ctx := context.Background()
	for _, roots := range [][2]string{{"", "/b"}, {"/a", ""}, {"/a", "/a/"}} {
		if err := m.RelocateTenantDataDirs(ctx, "iso", roots[0], roots[1]); err != nil {
			t.Fatalf("relocate %q -> %q = %v, want nil without a catalog lookup", roots[0], roots[1], err)
		}
	}
	if err := m.RelocateTenantDataDirs(ctx, "iso", "/a", "/b"); err == nil {
		t.Fatal("relocate without a catalog succeeded")
	}
}

func TestManager_RelocateTenantDataDirsRewritesRecordsUnderTheRoot(t *testing.T) {
	ctx := context.Background()
	cat, _, home, _ := newFaultCatalog(t)
	m := NewManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	m.SetCatalog(cat)
	putRecord(t, home, DatabaseMeta{TenantID: "iso", Name: "moved", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/moved"})
	putRecord(t, home, DatabaseMeta{TenantID: "iso", Name: "kept", Incarnation: "i2", Backend: BackendMemory, DataDir: "/elsewhere/kept"})

	if err := m.RelocateTenantDataDirs(ctx, "iso", "/old", "/new"); err != nil {
		t.Fatalf("relocate: %v", err)
	}
	moved, err := cat.Get(ctx, "iso", "moved")
	if err != nil {
		t.Fatal(err)
	}
	if moved.DataDir != filepath.Join("/new", "moved") {
		t.Fatalf("moved DataDir = %q, want /new/moved", moved.DataDir)
	}
	kept, err := cat.Get(ctx, "iso", "kept")
	if err != nil {
		t.Fatal(err)
	}
	if kept.DataDir != "/elsewhere/kept" {
		t.Fatalf("kept DataDir = %q, want it untouched", kept.DataDir)
	}
}

func TestManager_RelocateTenantDataDirsReportsCatalogFailures(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("catalog down")
	tests := []struct {
		name   string
		method string
	}{
		{name: "list", method: "Scan"},
		{name: "update", method: "Get"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cat, _, home, _ := newFaultCatalog(t)
			m := NewManager(nil, t.TempDir())
			defer func() { _ = m.Close() }()
			m.SetCatalog(cat)
			putRecord(t, home, DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory, DataDir: "/old/app"})
			home.failOn(tt.method, CatalogKeyPrefix, boom)
			if err := m.RelocateTenantDataDirs(ctx, "iso", "/old", "/new"); !errors.Is(err, boom) {
				t.Fatalf("relocate err = %v, want the %s failure", err, tt.name)
			}
		})
	}
}

func TestManager_RelocateTenantDataDirsClosesTheOpenDatabase(t *testing.T) {
	ctx := context.Background()
	m := newCatalogManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	cfg := validDedicatedMemoryConfig(t, "dedicated")
	if _, err := m.Create(cfg); err != nil {
		t.Fatal(err)
	}
	meta := catalogRecord(t, m, "", "dedicated")
	if _, open := m.databases.Load(keyFor(meta.TenantID, meta.Name)); !open {
		t.Fatal("created database is not open")
	}
	from := filepath.Dir(cfg.DataDir)
	to := filepath.Join(t.TempDir(), "moved")
	movedDir, _ := relocatedPath(meta.DataDir, from, to)
	copyTreeForMove(t, meta.DataDir, movedDir)
	if err := m.RelocateTenantDataDirs(ctx, meta.TenantID, from, to); err != nil {
		t.Fatalf("relocate: %v", err)
	}
	if _, open := m.databases.Load(keyFor(meta.TenantID, meta.Name)); open {
		t.Fatal("database at the old root is still open")
	}
	// cfg.DataDir was adopted: the record names the store directory
	// inside it, and the relocation keeps that path under the new root.
	rel, err := filepath.Rel(from, meta.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(to, rel)
	if got := catalogRecord(t, m, meta.TenantID, meta.Name).DataDir; got != want {
		t.Fatalf("DataDir = %q, want %q", got, want)
	}
}

// TestManager_RelocationRebasesTheStoreRootRecord pins D4 across a
// relocation of a persistent store (round 5 P1, earlier 9, of go-qrdb#923):
// the identity record of the store root moves with the catalog record's
// DataDir, its adopted directory rebased. The store the operator moves to
// the new root keeps its marker, so the record still proves the create
// made it; a directory someone else put at the relocated path is refused,
// its files kept; and a drop of the real relocated root removes it, store
// files and all.
func TestManager_RelocationRebasesTheStoreRootRecord(t *testing.T) {
	ctx := context.Background()
	m := newCatalogManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	cfg := DatabaseConfig{Name: "dedicated", Backend: BackendPebble, DataDir: t.TempDir()}
	db, err := m.Create(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, owns := db.storeBackend().(DataRootOwner); !owns {
		t.Fatalf("backend %T owns no store root: the test needs a persistent store", db.storeBackend())
	}
	if err := db.Backend().Put(ctx, []byte("acked"), []byte("kept")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	meta := catalogRecord(t, m, "", "dedicated")
	dbDir := m.dbDir(meta.TenantID, meta.Name)
	made := mustRootRecord(t, dbDir, filepath.Clean(meta.DataDir))
	if !made.Made || made.Token == "" {
		t.Fatalf("store root record after the create = %+v, want one the create made and marked", made)
	}
	from := filepath.Dir(cfg.DataDir)
	to := filepath.Join(t.TempDir(), "moved")
	// The operator moves the files to the new root before the relocation:
	// the store there keeps the marker the create wrote.
	if err := os.MkdirAll(to, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(cfg.DataDir, filepath.Join(to, filepath.Base(cfg.DataDir))); err != nil {
		t.Fatal(err)
	}
	if err := m.RelocateTenantDataDirs(ctx, meta.TenantID, from, to); err != nil {
		t.Fatalf("relocate: %v", err)
	}
	moved := catalogRecord(t, m, meta.TenantID, meta.Name).DataDir
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, stale := records[filepath.Clean(meta.DataDir)]; stale {
		t.Fatalf("records = %+v still name the old root %q", records, meta.DataDir)
	}
	rec, ok := records[filepath.Clean(moved)]
	if !ok {
		t.Fatalf("records = %+v, want one for the relocated root %q", records, moved)
	}
	if want := filepath.Join(to, filepath.Base(cfg.DataDir)); rec.Adopted != want {
		t.Fatalf("adopted = %q, want it rebased to %q", rec.Adopted, want)
	}
	if rec.Token != made.Token || !rec.Made {
		t.Fatalf("relocated record = %+v, want the create's token %q and made", rec, made.Token)
	}
	if token, err := markerToken(moved); err != nil || token != rec.Token {
		t.Fatalf("marker of the relocated store = %q, %v; want the create's token %q", token, err, rec.Token)
	}
	entries, err := os.ReadDir(moved)
	if err != nil || len(entries) < 2 {
		t.Fatalf("relocated store root holds %d entries, %v; want the store's files beside its marker", len(entries), err)
	}

	// A directory someone else put at the relocated path is not the
	// store's: it is refused and keeps its files.
	aside := moved + ".store"
	if err := os.Rename(moved, aside); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(moved, 0o750); err != nil {
		t.Fatal(err)
	}
	foreign := filepath.Join(moved, "theirs")
	if err := os.WriteFile(foreign, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	requireReplaced(t, removeStoreRoot(dbDir, moved))
	requireReplaced(t, m.prepareStoreRoot(dbDir, moved, 0))
	if data, err := os.ReadFile(foreign); err != nil || string(data) != "keep" {
		t.Fatalf("the replacement's own file after the refusals = %q, %v; want it kept", data, err)
	}
	if token, err := markerToken(moved); err != nil || token != "" {
		t.Fatalf("marker of the replacement = %q, %v; want none", token, err)
	}
	if err := os.RemoveAll(moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(aside, moved); err != nil {
		t.Fatal(err)
	}

	if err := removeStoreRoot(dbDir, moved); err != nil {
		t.Fatalf("removeStoreRoot of the relocated root: %v", err)
	}
	if _, err := os.Lstat(moved); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("relocated store root after the drop: %v, want it removed", err)
	}
	if _, err := os.Lstat(rec.Adopted); err != nil {
		t.Fatalf("adopted directory after the drop: %v, want it kept", err)
	}
}
