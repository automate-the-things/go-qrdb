package database

import (
	"context"
	"errors"
	"testing"
)

// This file exports the drop crash fixtures to package database_test, whose
// power-loss tests import pkg/util/fsync/powerloss (which imports this
// package).

// DropCrashNameForTest is the name the drop crash fixtures create.
const DropCrashNameForTest = dropCrashName

// NewDropCrashManagerForTest is newDropCrashManager.
func NewDropCrashManagerForTest(t *testing.T, node, catalogPath string, raft bool) *Manager {
	return newDropCrashManager(t, node, catalogPath, raft)
}

// DropCrashConfigForTest is dropCrashConfig.
func DropCrashConfigForTest(dataDir string, raft bool) DatabaseConfig {
	return dropCrashConfig(dataDir, raft)
}

// CatalogRecordForTest reads the system tenant's record of name from the
// drop crash catalog file at path; found is false when it holds none.
func CatalogRecordForTest(t *testing.T, path, name string) (meta DatabaseMeta, found bool) {
	t.Helper()
	store, err := openDropCrashKV(path)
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
