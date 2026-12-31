package database

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// externalDirBackend is a Backend that reports files it keeps outside its
// data directory, as a store with an external write-ahead log does.
type externalDirBackend struct {
	Backend
	dirs []string
}

func (b *externalDirBackend) ExternalDirs() []string { return b.dirs }

// externalDirFactory opens embedded backends that own dirs outside their
// data directory.
type externalDirFactory struct {
	BackendFactory
	dirs []string
}

func (f *externalDirFactory) Create(cfg DatabaseConfig, dataDir string) (Backend, error) {
	backend, err := f.BackendFactory.Create(cfg, dataDir)
	if err != nil {
		return nil, err
	}
	return &externalDirBackend{Backend: backend, dirs: f.dirs}, nil
}

func TestManager_DropRemovesTheStoreExternalDirs(t *testing.T) {
	wal := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(wal, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wal, "000001.log"), []byte("log"), 0o600); err != nil {
		t.Fatal(err)
	}
	factory := &externalDirFactory{BackendFactory: NewEmbeddedBackendFactory(), dirs: []string{"  ", wal}}
	m := newCatalogManager(nil, t.TempDir(), WithBackendFactory(factory))
	defer func() { _ = m.Close() }()
	if _, err := m.Create(DatabaseConfig{Name: "orders", Backend: BackendMemory}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := m.Drop(context.Background(), "orders"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	if _, err := os.Stat(wal); !os.IsNotExist(err) {
		t.Fatalf("external dir after drop: stat err = %v, want it removed", err)
	}
}
