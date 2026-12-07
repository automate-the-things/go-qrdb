package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestManager_ListRecordsNeedsACatalog(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	var required *CatalogRequiredError
	if _, err := m.ListRecords(context.Background()); !errors.As(err, &required) {
		t.Fatalf("ListRecords err = %v, want *CatalogRequiredError", err)
	}
}

func TestManager_ListRecordsSkipsDroppingRecords(t *testing.T) {
	cat, system, _, _ := newFaultCatalog(t)
	m := NewManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	m.SetCatalog(cat)
	putRecord(t, system, DatabaseMeta{TenantID: "system", Name: "live", Incarnation: "i1", Backend: BackendMemory})
	putRecord(t, system, DatabaseMeta{TenantID: "system", Name: "going", Incarnation: "i2", Backend: BackendMemory, Dropping: true})

	metas, err := m.ListRecords(context.Background())
	if err != nil {
		t.Fatalf("ListRecords: %v", err)
	}
	if len(metas) != 1 || metas[0].Name != "live" {
		t.Fatalf("ListRecords = %+v, want only the live record", metas)
	}
}

func TestManager_ListRecordsReturnsTheCatalogFailure(t *testing.T) {
	boom := errors.New("scan down")
	cat, system, _, _ := newFaultCatalog(t)
	m := NewManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	m.SetCatalog(cat)
	system.failOn("Scan", CatalogKeyPrefix, boom)
	if _, err := m.ListRecords(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("ListRecords err = %v, want the scan failure", err)
	}
}

func TestManager_UpdateMetaAndDropFenceRollbackNeedACatalog(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	defer func() { _ = m.Close() }()
	var required *CatalogRequiredError
	if err := m.updateMeta(context.Background(), nil, func(*DatabaseMeta) error { return nil }); !errors.As(err, &required) {
		t.Fatalf("updateMeta err = %v, want *CatalogRequiredError", err)
	}
	if m.rollbackDropFence(context.Background(), "orders", nil, "claim") {
		t.Fatal("rollbackDropFence cleared a fence with no catalog")
	}
}

func TestWriteFileAtomicReportsWriteFailures(t *testing.T) {
	dir := t.TempDir()
	var werr *MetaWriteError
	if err := writeFileAtomic(filepath.Join(dir, "missing"), "meta.json", []byte("{}")); !errors.As(err, &werr) {
		t.Fatalf("write into a missing dir: err = %v, want *MetaWriteError", err)
	}
	// The final name is a non-empty directory: the rename onto it fails and
	// the temp file is cleaned up.
	if err := os.MkdirAll(filepath.Join(dir, "meta.json", "child"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(dir, "meta.json", []byte("{}")); !errors.As(err, &werr) {
		t.Fatalf("rename onto a directory: err = %v, want *MetaWriteError", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("temp file %s left behind", e.Name())
		}
	}
}

func TestBackendIsolationConflictErrorNamesTheIsolation(t *testing.T) {
	err := &BackendIsolationConflictError{Backend: BackendMemory, Name: "orders", Isolation: "full"}
	msg := err.Error()
	for _, want := range []string{`"memory"`, `"orders"`, `"full"-isolated`} {
		if !strings.Contains(msg, want) {
			t.Fatalf("Error() = %q, want it to contain %s", msg, want)
		}
	}
}
