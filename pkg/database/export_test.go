package database

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// NewPebbleCatalogManagerForTest is a manager on the default backend
// factory whose KVCatalog is persisted in a pebble store at catalogDir,
// synced on every write as a node's system store keeps it. closeAll
// closes the manager, then the catalog store; it runs at cleanup too.
func NewPebbleCatalogManagerForTest(t *testing.T, node, catalogDir string) (m *Manager, closeAll func()) {
	t.Helper()
	cfg := pebblestore.TestConfig(catalogDir)
	cfg.SyncWrites = true
	store, err := pebblestore.New(cfg)
	if err != nil {
		t.Fatalf("open the catalog store: %v", err)
	}
	cat, err := NewKVCatalog(unindexedCatalogStore{NewBackendStorageAdapter(NewStandaloneBackend(store))}, nil)
	if err != nil {
		_ = store.Close()
		t.Fatalf("NewKVCatalog: %v", err)
	}
	m = NewManager(slog.Default(), node)
	m.SetCatalog(cat)
	var once sync.Once
	closeAll = func() {
		once.Do(func() {
			_ = m.Close()
			_ = store.Close()
		})
	}
	t.Cleanup(closeAll)
	return m, closeAll
}

// unindexedCatalogStore is a backend adapter as the catalog's store. The
// catalog keeps no index and writes no multi-key batch, so the store
// refuses both, as the kvstore contract requires of a store without them.
type unindexedCatalogStore struct{ *BackendStorageAdapter }

var errCatalogStoreVerb = errors.New("database test: the catalog store serves single-key verbs only")

func (unindexedCatalogStore) RegisterEntityType(string, []kvstore.EntityIndex) error {
	return kvstore.ErrIndexUnsupported
}

func (unindexedCatalogStore) RegisterEntityIndexes(string, []kvstore.EntityIndex) error {
	return kvstore.ErrIndexUnsupported
}

func (unindexedCatalogStore) PutAllIfUnchanged(context.Context, string, []byte, []kvstore.KV) (bool, error) {
	return false, errCatalogStoreVerb
}

func (unindexedCatalogStore) PutIfAllAbsent(context.Context, string, []byte, ...string) (bool, error) {
	return false, errCatalogStoreVerb
}

func (unindexedCatalogStore) QueryIndex(context.Context, string, []byte) ([][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

func (unindexedCatalogStore) ScanIndex(context.Context, string, []byte, []byte) (map[string][][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

func (unindexedCatalogStore) QueryCompoundIndex(context.Context, string, [][]byte) ([][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

func (unindexedCatalogStore) ScanCompoundIndex(context.Context, string, [][]byte, []byte, []byte) (map[string][][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

// CatalogRecordOfManagerForTest reads the system tenant's record of name
// from m's catalog; found is false when it holds none.
func CatalogRecordOfManagerForTest(t *testing.T, m *Manager, name string) (meta DatabaseMeta, found bool) {
	t.Helper()
	cat, err := m.catalog("read the record")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	meta, err = cat.Get(context.Background(), "", name)
	var notFound *NotFoundError
	if errors.As(err, &notFound) {
		return DatabaseMeta{}, false
	}
	if err != nil {
		t.Fatalf("catalog Get(%s): %v", name, err)
	}
	return meta, true
}

// This file exports the drop crash fixtures to package database_test, whose
// power-loss tests import pkg/util/fsync/powerloss (which imports this
// package).

// DropCrashNameForTest is the name the drop crash fixtures create.
const DropCrashNameForTest = dropCrashName

// NewDropCrashManagerForTest is newDropCrashManager.
func NewDropCrashManagerForTest(t *testing.T, base, node, catalogPath string, raft bool) *Manager {
	return newDropCrashManager(t, base, node, catalogPath, raft)
}

// DropCrashConfigForTest is dropCrashConfig.
func DropCrashConfigForTest(dataDir string, raft bool) DatabaseConfig {
	return dropCrashConfig(dataDir, raft)
}

// CatalogRecordForTest reads the system tenant's record of name from the
// drop crash catalog file at path; found is false when it holds none.
func CatalogRecordForTest(t *testing.T, base, path, name string) (meta DatabaseMeta, found bool) {
	t.Helper()
	store, err := openDropCrashKV(base, path)
	if err != nil {
		t.Fatalf("open the catalog store: %v", err)
	}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	meta, err = cat.Get(context.Background(), "", name)
	var notFound *NotFoundError
	if errors.As(err, &notFound) {
		return DatabaseMeta{}, false
	}
	if err != nil {
		t.Fatalf("catalog Get(%s): %v", name, err)
	}
	return meta, true
}
