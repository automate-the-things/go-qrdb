package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// errDropCrash stands for the node stopping at a drop step.
var errDropCrash = errors.New("drop crashed at a step")

// dropCrashingAt runs Drop of name on m, stopping it at step as a crash
// would: the hook panics there and nothing after the step runs.
func dropCrashingAt(t *testing.T, m *Manager, name string, step dropStepName) {
	t.Helper()
	dropStepHook = func(at dropStepName) {
		if at == step {
			panic(errDropCrash)
		}
	}
	defer func() {
		dropStepHook = nil
		if r := recover(); r != errDropCrash {
			t.Fatalf("Drop stopped with %v, want the crash at %s", r, step)
		}
	}()
	_ = m.Drop(context.Background(), name)
	t.Fatalf("Drop of %s did not reach %s", name, step)
}

// A default embedded Pebble store has a Made root record, marked at the
// create (round 7 finding 4). A drop that stops after clearDBDir has removed that root, and
// before the catalog record goes, is completed by the retry after a
// restart: the open does not make the lost root again, and the retried
// drop finishes (round 6 finding 4, D2 of docs/plans/923.md).
func TestDrop_CrashAfterDBDirClearedWithADefaultRootCompletesAfterRestart(t *testing.T) {
	base := t.TempDir()
	node := filepath.Join(base, "node")
	catalogPath := filepath.Join(base, "catalog.json")
	m := newDropCrashManager(t, base, node, catalogPath, false)
	db, err := m.Create(DatabaseConfig{Name: dropCrashName, Backend: BackendPebble})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	root := db.DataDir()
	if root == "" {
		t.Fatal("setup: the default store has no data directory")
	}
	records, err := readAdoptedRoots(m.dbDir("", dropCrashName))
	if err != nil {
		t.Fatal(err)
	}
	if rec, ok := records[filepath.Clean(root)]; !ok || !rec.Made || rec.Token == "" {
		t.Fatalf("setup: root record of the default store = %+v (found %v), want Made and marked", rec, ok)
	}
	dropCrashingAt(t, m, dropCrashName, dropStepDBDirCleared)
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("setup: default root after clearDBDir: %v, want it removed", err)
	}
	_ = m.Close()

	restarted := newDropCrashManager(t, base, node, catalogPath, false)
	if err := restarted.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll after the restart: %v", err)
	}
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("default root after the restart: %v, want it not made again", err)
	}
	if err := restarted.Drop(context.Background(), dropCrashName); err != nil {
		t.Fatalf("retried Drop: %v", err)
	}
	var notFound *NotFoundError
	if _, err := restarted.GetIgnoringFence(dropCrashName); !errors.As(err, &notFound) {
		t.Fatalf("database after the retried drop: %v, want NotFound", err)
	}
	if _, err := os.Stat(restarted.dbDir("", dropCrashName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("catalog directory after the retried drop: %v, want it removed", err)
	}
	if err := restarted.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// A catalog directory put at a dropped database's path after its drop
// deleted the catalog record -- a successor's -- keeps everything it
// holds, its own roots file included: the drop retires only the directory
// it cleared, by identity, never by a recursive removal of the path
// (review finding 1 of PR #2793, round 9).
func TestDrop_KeepsACatalogDirectoryPutAtThePathAfterTheRecordGoes(t *testing.T) {
	base := t.TempDir()
	node := filepath.Join(base, "node")
	m := newDropCrashManager(t, base, node, filepath.Join(base, "catalog.json"), false)
	t.Cleanup(func() { _ = m.Close() })
	if _, err := m.Create(DatabaseConfig{Name: dropCrashName, Backend: BackendPebble}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	dbDir := m.dbDir("", dropCrashName)
	theirs := []string{filepath.Join(dbDir, "theirs"), filepath.Join(dbDir, adoptedRootsFile)}
	dropStepHook = func(at dropStepName) {
		if at != dropStepCatalogDeleted {
			return
		}
		if err := os.Rename(dbDir, dbDir+".moved"); err != nil {
			t.Error(err)
			return
		}
		if err := os.Mkdir(dbDir, 0o750); err != nil {
			t.Error(err)
			return
		}
		for _, p := range theirs {
			if err := os.WriteFile(p, []byte("successor"), 0o600); err != nil {
				t.Error(err)
			}
		}
	}
	t.Cleanup(func() { dropStepHook = nil })
	if err := m.Drop(context.Background(), dropCrashName); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	dropStepHook = nil
	for _, p := range theirs {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("the drop removed %s, in a directory put at its path after the record went: %v", p, err)
		}
	}

	// Without a replacement, the drop leaves nothing of the directory.
	if _, err := m.Create(DatabaseConfig{Name: "plain", Backend: BackendPebble}); err != nil {
		t.Fatalf("Create(plain): %v", err)
	}
	if err := m.Drop(context.Background(), "plain"); err != nil {
		t.Fatalf("Drop(plain): %v", err)
	}
	if _, err := os.Stat(m.dbDir("", "plain")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("catalog directory after the drop: %v, want it removed", err)
	}
}

// swappingFactory opens the store and then puts another directory at its
// path, as a rename between the root's proof and the factory's open would.
type swappingFactory struct {
	EmbeddedBackendFactory
	closed bool
}

type closeTrackingBackend struct {
	Backend
	f *swappingFactory
}

func (b closeTrackingBackend) Close() error {
	b.f.closed = true
	return b.Backend.Close()
}

func (f *swappingFactory) Create(cfg DatabaseConfig, dataDir string) (Backend, error) {
	be, err := f.EmbeddedBackendFactory.Create(cfg, dataDir)
	if err != nil {
		return nil, err
	}
	if err := os.Rename(dataDir, dataDir+".proved"); err != nil {
		return nil, errors.Join(err, be.Close())
	}
	if err := os.MkdirAll(dataDir, 0o750); err != nil {
		return nil, errors.Join(err, be.Close())
	}
	return closeTrackingBackend{Backend: be, f: f}, nil
}

// An open whose root path names another directory once the factory has
// opened it is refused and its backend closed: the identity prepareStoreRoot
// proved is checked again after the open by path (round 9 finding 9, D4).
func TestOpen_ARootSwappedDuringTheFactoryOpenIsRefused(t *testing.T) {
	base := t.TempDir()
	node := filepath.Join(base, "node")
	catalogPath := filepath.Join(base, "catalog.json")
	m := newDropCrashManager(t, base, node, catalogPath, false)
	db, err := m.Create(DatabaseConfig{Name: dropCrashName, Backend: BackendPebble})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	root := db.DataDir()
	if rec := mustRootRecord(t, m.dbDir("", dropCrashName), filepath.Clean(root)); !rec.Made || rec.Ino == 0 {
		t.Skip("no directory identity on this platform")
	}
	_ = m.Close()

	restarted := newDropCrashManager(t, base, node, catalogPath, false)
	f := &swappingFactory{}
	if err := restarted.SetBackendFactory(f); err != nil {
		t.Fatalf("SetBackendFactory: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	_ = restarted.OpenAll(context.Background())
	if !f.closed {
		t.Fatal("the backend opened on a swapped root was kept open")
	}
}
