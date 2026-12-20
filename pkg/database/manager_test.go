// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package database

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

// failingCloseBackendError is a sentinel error used by failingCloseBackend.
type failingCloseBackendError struct{}

func (e *failingCloseBackendError) Error() string {
	return "backend: simulated close failure in manager tests"
}

// failingCloseBackend implements Backend but returns an error on Close.
type failingCloseBackend struct{}

func (b *failingCloseBackend) Get(_ context.Context, _ []byte) ([]byte, error) { return nil, nil }
func (b *failingCloseBackend) Put(_ context.Context, _, _ []byte) error        { return nil }
func (b *failingCloseBackend) Delete(_ context.Context, _ []byte) error        { return nil }

func (b *failingCloseBackend) DeleteRange(_ context.Context, _, _ []byte) error   { return nil }
func (b *failingCloseBackend) List(_ context.Context, _ string) ([]string, error) { return nil, nil }
func (b *failingCloseBackend) Range(_ context.Context, _, _ []byte, _ int) ([]KeyValue, error) {
	return nil, nil
}
func (b *failingCloseBackend) Batch(_ context.Context, _ []BatchOp) error { return nil }
func (b *failingCloseBackend) Close() error {
	return &failingCloseBackendError{}
}

// newTestManager creates a Manager rooted at a temporary directory.
func newTestManager(t *testing.T) *Manager {
	t.Helper()
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	// Every production Manager has a shard ID claimer; so does a test one, so
	// a raft database created here gets a real shard ID.
	m := newCatalogManager(logger, dataDir)
	m.SetShardIDClaimer(testShardClaimer(t))
	return m
}

// validMemoryConfig returns a DatabaseConfig with the given name using the
// in-memory backend and the KV engine. This config has NO dedicated store
// (empty DataDir, non-Raft backend): HasDedicatedStore() is false, so it must
// not be used with Barrier.Enabled -- use validDedicatedMemoryConfig instead.
func validMemoryConfig(name string) DatabaseConfig {
	return DatabaseConfig{
		Name:    name,
		Backend: BackendMemory,
	}
}

// validDedicatedMemoryConfig returns a DatabaseConfig identical to
// validMemoryConfig but with an explicit DataDir, so HasDedicatedStore()
// reports true and the config is eligible to enable a per-database
// encryption barrier.
func validDedicatedMemoryConfig(t *testing.T, name string) DatabaseConfig {
	t.Helper()
	cfg := validMemoryConfig(name)
	cfg.DataDir = t.TempDir()
	return cfg
}

func TestManager_Create(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("testdb")
	db, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}
	if db.Name() != "testdb" {
		t.Errorf("Name() = %q, want %q", db.Name(), "testdb")
	}
	if db.Status() != StatusOpen {
		t.Errorf("Status() = %q, want %q", db.Status(), StatusOpen)
	}

	// Verify it appears in List.
	list := mgr.List()
	if len(list) != 1 {
		t.Fatalf("List() returned %d entries, want 1", len(list))
	}
	if list[0].Name != "testdb" {
		t.Errorf("List()[0].Name = %q, want %q", list[0].Name, "testdb")
	}
}

func TestManager_Create_InvalidConfig(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	tests := []struct {
		name string
		cfg  DatabaseConfig
	}{
		{
			name: "empty_name",
			cfg:  DatabaseConfig{Name: "", Backend: BackendMemory},
		},
		{
			name: "invalid_name_chars",
			cfg:  DatabaseConfig{Name: "my.db", Backend: BackendMemory},
		},
		{
			name: "invalid_backend",
			cfg:  DatabaseConfig{Name: "testdb", Backend: BackendType("bad")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := mgr.Create(tt.cfg)
			if err == nil {
				t.Fatal("Create() returned nil, want error for invalid config")
			}
		})
	}
}

func TestManager_Create_Duplicate(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("dupdb")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("first Create() returned unexpected error: %v", err)
	}

	_, err := mgr.Create(cfg)
	if err == nil {
		t.Fatal("second Create() returned nil, want *AlreadyExistsError")
	}
	var existsErr *AlreadyExistsError
	if !errors.As(err, &existsErr) {
		t.Fatalf("second Create() error type = %T, want *AlreadyExistsError", err)
	}
	if existsErr.Name != "dupdb" {
		t.Errorf("AlreadyExistsError.Name = %q, want %q", existsErr.Name, "dupdb")
	}
}

func TestManager_Create_PebbleBackend(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr.Close() }()

	cfg := DatabaseConfig{
		Name:    "pebble-db",
		Backend: BackendPebble,
	}
	db, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create(pebble) returned unexpected error: %v", err)
	}
	if db.BackendType() != BackendPebble {
		t.Errorf("BackendType() = %q, want %q", db.BackendType(), BackendPebble)
	}
	if db.Status() != StatusOpen {
		t.Errorf("Status() = %q, want %q", db.Status(), StatusOpen)
	}

	if meta := catalogRecord(t, mgr, "", "pebble-db"); meta.Backend != BackendPebble {
		t.Errorf("catalog record Backend = %q, want %q", meta.Backend, BackendPebble)
	}
}

func TestManager_Create_FileBackend(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr.Close() }()

	cfg := DatabaseConfig{
		Name:    "file-db",
		Backend: BackendFile,
	}
	db, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create(file) returned unexpected error: %v", err)
	}
	if db.BackendType() != BackendFile {
		t.Errorf("BackendType() = %q, want %q", db.BackendType(), BackendFile)
	}
	if db.Status() != StatusOpen {
		t.Errorf("Status() = %q, want %q", db.Status(), StatusOpen)
	}

	// Verify the data directory was created.
	dataDirPath := filepath.Join(dataDir, databasesDir, "file-db", dataSubDir)
	info, err := os.Stat(dataDirPath)
	if os.IsNotExist(err) {
		t.Errorf("data directory not found at %s", dataDirPath)
	} else if !info.IsDir() {
		t.Errorf("data path is not a directory: %s", dataDirPath)
	}
}

func TestManager_Open(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	// Create a database with the first manager, then close the manager.
	mgr1 := newCatalogManager(logger, dataDir)
	cfg := validMemoryConfig("open-db")
	if _, err := mgr1.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}
	if err := mgr1.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}

	// Create a new manager and open the existing database.
	mgr2 := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr2.Close() }()

	db, err := mgr2.Open(context.Background(), "", "open-db")
	if err != nil {
		t.Fatalf("Open() returned unexpected error: %v", err)
	}
	if db.Name() != "open-db" {
		t.Errorf("Name() = %q, want %q", db.Name(), "open-db")
	}
	if db.Status() != StatusOpen {
		t.Errorf("Status() = %q, want %q", db.Status(), StatusOpen)
	}
	if db.BackendType() != BackendMemory {
		t.Errorf("BackendType() = %q, want %q", db.BackendType(), BackendMemory)
	}
}

func TestManager_Open_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	_, err := mgr.Open(context.Background(), "", "nonexistent")
	if err == nil {
		t.Fatal("Open() returned nil, want error for non-existent database")
	}
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("Open() error type = %T, want *NotFoundError", err)
	}
}

func TestManager_Open_AlreadyOpen(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("already-open-db")
	created, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Open the same database again; it should return the existing instance.
	opened, err := mgr.Open(context.Background(), "", "already-open-db")
	if err != nil {
		t.Fatalf("Open() returned unexpected error: %v", err)
	}
	if opened != created {
		t.Error("Open() returned a different instance, want same pointer as Create()")
	}
}

func TestManager_Get(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("get-db")
	created, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	got, err := mgr.Get("get-db")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	if got != created {
		t.Error("Get() returned a different instance than Create()")
	}
}

func TestManager_Get_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	_, err := mgr.Get("missing-db")
	if err == nil {
		t.Fatal("Get() returned nil, want *NotFoundError")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("Get() error type = %T, want *NotFoundError", err)
	}
	if notFoundErr.Name != "missing-db" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "missing-db")
	}
}

func TestManager_Drop(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("drop-db")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	if err := mgr.Drop(context.Background(), "drop-db"); err != nil {
		t.Fatalf("Drop() returned unexpected error: %v", err)
	}

	// Verify removed from List.
	list := mgr.List()
	if len(list) != 0 {
		t.Errorf("List() returned %d entries after Drop(), want 0", len(list))
	}

	// Verify Get returns NotFoundError.
	_, err := mgr.Get("drop-db")
	if err == nil {
		t.Fatal("Get() after Drop() returned nil, want *NotFoundError")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("Get() after Drop() error type = %T, want *NotFoundError", err)
	}

	// Verify directory was deleted.
	dbDir := filepath.Join(dataDir, databasesDir, "drop-db")
	if _, err := os.Stat(dbDir); !os.IsNotExist(err) {
		t.Errorf("database directory still exists at %s after Drop()", dbDir)
	}
}

func TestManager_Drop_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.Drop(context.Background(), "phantom-db")
	if err == nil {
		t.Fatal("Drop() returned nil, want *NotFoundError")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("Drop() error type = %T, want *NotFoundError", err)
	}
	if notFoundErr.Name != "phantom-db" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "phantom-db")
	}
}

func TestManager_List(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	names := []string{"alpha", "beta", "gamma"}
	for _, name := range names {
		if _, err := mgr.Create(validMemoryConfig(name)); err != nil {
			t.Fatalf("Create(%q) returned unexpected error: %v", name, err)
		}
	}

	list := mgr.List()
	if len(list) != 3 {
		t.Fatalf("List() returned %d entries, want 3", len(list))
	}

	// Verify sorted order.
	expected := []string{"alpha", "beta", "gamma"}
	for i, want := range expected {
		if list[i].Name != want {
			t.Errorf("List()[%d].Name = %q, want %q", i, list[i].Name, want)
		}
	}
}

func TestManager_List_Empty(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	list := mgr.List()
	if len(list) != 0 {
		t.Errorf("List() on empty manager returned %d entries, want 0", len(list))
	}
}

func TestManager_Close(t *testing.T) {
	mgr := newTestManager(t)

	names := []string{"close-a", "close-b"}
	dbs := make([]*Database, 0, len(names))
	for _, name := range names {
		db, err := mgr.Create(validMemoryConfig(name))
		if err != nil {
			t.Fatalf("Create(%q) returned unexpected error: %v", name, err)
		}
		dbs = append(dbs, db)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}

	// Both databases should be closed.
	for _, db := range dbs {
		if got := db.Status(); got != StatusClosed {
			t.Errorf("database %q status = %q after manager Close(), want %q",
				db.Name(), got, StatusClosed)
		}
	}

	// List should be empty after close.
	list := mgr.List()
	if len(list) != 0 {
		t.Errorf("List() after Close() returned %d entries, want 0", len(list))
	}
}

func TestManager_OpenAll(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	// Create two databases and close the manager.
	mgr1 := newCatalogManager(logger, dataDir)
	names := []string{"openall-a", "openall-b"}
	for _, name := range names {
		if _, err := mgr1.Create(validMemoryConfig(name)); err != nil {
			t.Fatalf("Create(%q) returned unexpected error: %v", name, err)
		}
	}
	if err := mgr1.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}

	// Create a fresh manager and call OpenAll.
	mgr2 := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr2.Close() }()

	if err := mgr2.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll() returned unexpected error: %v", err)
	}

	list := mgr2.List()
	if len(list) != 2 {
		t.Fatalf("List() after OpenAll() returned %d entries, want 2", len(list))
	}

	// Verify both databases are accessible and open.
	for _, name := range names {
		db, err := mgr2.Get(name)
		if err != nil {
			t.Fatalf("Get(%q) after OpenAll() returned unexpected error: %v", name, err)
		}
		if db.Status() != StatusOpen {
			t.Errorf("database %q status = %q after OpenAll(), want %q", name, db.Status(), StatusOpen)
		}
	}
}

func TestManager_OpenAll_EmptyDir(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	// No databases directory exists yet; OpenAll should succeed without error.
	if err := mgr.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll() on empty data dir returned unexpected error: %v", err)
	}

	list := mgr.List()
	if len(list) != 0 {
		t.Errorf("List() after OpenAll() on empty dir returned %d entries, want 0", len(list))
	}
}

func TestManager_DataDir(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr.Close() }()

	if got := mgr.DataDir(); got != dataDir {
		t.Errorf("DataDir() = %q, want %q", got, dataDir)
	}
}

func TestManager_DataDir_Stable(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	dir1 := mgr.DataDir()
	dir2 := mgr.DataDir()
	if dir1 != dir2 {
		t.Errorf("DataDir() returned different values on consecutive calls: %q vs %q", dir1, dir2)
	}
}

func TestManager_NewManager_NilLogger(t *testing.T) {
	dataDir := t.TempDir()
	mgr := newCatalogManager(nil, dataDir)
	defer func() { _ = mgr.Close() }()

	// Should use slog.Default() without panicking.
	cfg := validMemoryConfig("nil-logger-db")
	db, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create() with nil logger returned unexpected error: %v", err)
	}
	if db.Name() != "nil-logger-db" {
		t.Errorf("Name() = %q, want %q", db.Name(), "nil-logger-db")
	}
}

func TestManager_Create_RaftBackend_PlaceholderBackend(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := DatabaseConfig{
		Name:    "raft-db",
		Backend: BackendRaft,
	}
	// A raft-backed database is created with an in-memory placeholder Backend so
	// its catalog record is tracked; the authoritative data
	// plane is the per-database shard on the shared system Host (IsolationRaft),
	// wired at the server layer.
	db, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create(raft) returned unexpected error: %v", err)
	}
	if db.Info().Backend != BackendRaft {
		t.Fatalf("Create(raft) backend = %q, want %q", db.Info().Backend, BackendRaft)
	}
}

func TestManager_List_SortOrder(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	// Create in reverse alphabetical order to verify sorting.
	names := []string{"zebra", "apple", "mango"}
	for _, name := range names {
		if _, err := mgr.Create(validMemoryConfig(name)); err != nil {
			t.Fatalf("Create(%q) returned unexpected error: %v", name, err)
		}
	}

	list := mgr.List()
	expected := []string{"apple", "mango", "zebra"}
	if len(list) != len(expected) {
		t.Fatalf("List() returned %d entries, want %d", len(list), len(expected))
	}
	for i, want := range expected {
		if list[i].Name != want {
			t.Errorf("List()[%d].Name = %q, want %q", i, list[i].Name, want)
		}
	}
}

func TestManager_Drop_VerifiesDirectoryCleanup(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr.Close() }()

	cfg := DatabaseConfig{
		Name:    "pebble-drop",
		Backend: BackendPebble,
	}
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Verify the database directory exists before drop.
	dbDir := filepath.Join(dataDir, databasesDir, "pebble-drop")
	if _, err := os.Stat(dbDir); os.IsNotExist(err) {
		t.Fatalf("database directory does not exist before Drop(): %s", dbDir)
	}

	if err := mgr.Drop(context.Background(), "pebble-drop"); err != nil {
		t.Fatalf("Drop() returned unexpected error: %v", err)
	}

	// Verify the database directory is removed.
	if _, err := os.Stat(dbDir); !os.IsNotExist(err) {
		t.Errorf("database directory still exists after Drop(): %s", dbDir)
	}
}

func TestManager_OpenAll_SkipsNonDirectoryEntries(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	// Create the databases directory with a plain file inside (not a DB dir).
	dbsDir := filepath.Join(dataDir, databasesDir)
	if err := os.MkdirAll(dbsDir, 0o750); err != nil {
		t.Fatalf("MkdirAll() returned unexpected error: %v", err)
	}
	spuriousFile := filepath.Join(dbsDir, "not-a-database.txt")
	if err := os.WriteFile(spuriousFile, []byte("junk"), 0o600); err != nil {
		t.Fatalf("WriteFile() returned unexpected error: %v", err)
	}

	mgr := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr.Close() }()

	// OpenAll should skip files and not return an error.
	if err := mgr.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll() returned unexpected error: %v", err)
	}

	list := mgr.List()
	if len(list) != 0 {
		t.Errorf("List() returned %d entries, want 0", len(list))
	}
}

func TestManager_Close_Idempotent(t *testing.T) {
	mgr := newTestManager(t)

	cfg := validMemoryConfig("idempotent-db")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("first Close() returned unexpected error: %v", err)
	}

	// Second close should succeed (no databases left).
	if err := mgr.Close(); err != nil {
		t.Fatalf("second Close() returned unexpected error: %v", err)
	}
}

// TestManager_Close_ClosesSealedDatabases pins that Manager.Close releases a
// sealed database's backend, not only the open ones.
func TestManager_Close_ClosesSealedDatabases(t *testing.T) {
	mgr := newTestManager(t)

	db, err := mgr.Create(validMemoryConfig("sealed-close-db"))
	if err != nil {
		t.Fatalf("Create(): %v", err)
	}
	db.SetStatus(StatusSealed)

	if err := mgr.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error for sealed database: %v", err)
	}
	if db.Status() != StatusClosed {
		t.Errorf("Status() after Manager.Close() = %q, want %q", db.Status(), StatusClosed)
	}
}

func TestManager_Create_RecordsInTheCatalog(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr.Close() }()

	cfg := DatabaseConfig{
		Name:    "meta-check",
		Backend: BackendMemory,
	}
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	meta := catalogRecord(t, mgr, "", "meta-check")
	if meta.Name != "meta-check" || meta.Backend != BackendMemory {
		t.Errorf("catalog record = %+v, want name meta-check, backend memory", meta)
	}
}

func TestManager_Drop_ClosedDatabase(t *testing.T) {
	mgr := newTestManager(t)

	cfg := validMemoryConfig("drop-closed-db")
	db, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Close the database before dropping.
	if err := db.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}

	// Drop should succeed even when the database is already closed.
	if err := mgr.Drop(context.Background(), "drop-closed-db"); err != nil {
		t.Fatalf("Drop() on closed database returned unexpected error: %v", err)
	}

	// Verify removed from listing.
	list := mgr.List()
	if len(list) != 0 {
		t.Errorf("List() returned %d entries after Drop(), want 0", len(list))
	}
}

func TestManager_OpenAll_SkipsCorruptedDatabases(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	// Create a valid database.
	mgr1 := newCatalogManager(logger, dataDir)
	if _, err := mgr1.Create(validMemoryConfig("valid-db")); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}
	if err := mgr1.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}

	// A stray database directory the catalog has no record of.
	corruptDir := filepath.Join(dataDir, databasesDir, "broken-db")
	if err := os.MkdirAll(corruptDir, 0o750); err != nil {
		t.Fatalf("MkdirAll() returned unexpected error: %v", err)
	}

	// OpenAll should open the valid database and skip the broken one.
	mgr2 := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr2.Close() }()

	if err := mgr2.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll() returned unexpected error: %v", err)
	}

	list := mgr2.List()
	if len(list) != 1 {
		t.Fatalf("List() after OpenAll() returned %d entries, want 1", len(list))
	}
	if list[0].Name != "valid-db" {
		t.Errorf("List()[0].Name = %q, want %q", list[0].Name, "valid-db")
	}
}

func TestManager_Open_PebbleBackend(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	// Create a pebble-backed database, then close the manager.
	mgr1 := newCatalogManager(logger, dataDir)
	cfg := DatabaseConfig{
		Name:    "pebble-reopen",
		Backend: BackendPebble,
	}
	if _, err := mgr1.Create(cfg); err != nil {
		t.Fatalf("Create(pebble) returned unexpected error: %v", err)
	}
	if err := mgr1.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}

	// Reopen with a new manager.
	mgr2 := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr2.Close() }()

	db, err := mgr2.Open(context.Background(), "", "pebble-reopen")
	if err != nil {
		t.Fatalf("Open(pebble) returned unexpected error: %v", err)
	}
	if db.BackendType() != BackendPebble {
		t.Errorf("BackendType() = %q, want %q", db.BackendType(), BackendPebble)
	}
	if db.Status() != StatusOpen {
		t.Errorf("Status() = %q, want %q", db.Status(), StatusOpen)
	}
}

func TestManager_Drop_CloseError(t *testing.T) {
	mgr := newTestManager(t)

	// Inject a database with a failing backend directly into the sync.Map.
	cfg := DatabaseConfig{
		Name:    "fail-drop-db",
		Backend: BackendMemory,
	}
	db := NewDatabase(cfg, &failingCloseBackend{}, "/tmp/test/fail-drop-db")
	mgr.databases.Store(keyFor("", "fail-drop-db"), db)
	// The catalog record and directory a real database has, so the drop
	// gets past persisting its local fence to the close under test.
	if err := testCatalogFor(mgr.dataDir).Create(context.Background(), withTestID(metaFromConfig(cfg, false, ""))); err != nil {
		t.Fatalf("catalog Create: %v", err)
	}
	if err := os.MkdirAll(mgr.dbDir("", "fail-drop-db"), 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	err := mgr.Drop(context.Background(), "fail-drop-db")
	if err == nil {
		t.Fatal("Drop() returned nil, want *DropError")
	}
	var dropErr *DropError
	if !errors.As(err, &dropErr) {
		t.Fatalf("Drop() error type = %T, want *DropError", err)
	}
	if dropErr.Name != "fail-drop-db" {
		t.Errorf("DropError.Name = %q, want %q", dropErr.Name, "fail-drop-db")
	}
}

func TestManager_Close_WithFailingBackend(t *testing.T) {
	mgr := newTestManager(t)

	// Inject a database with a failing backend directly into the sync.Map.
	cfg := DatabaseConfig{
		Name:    "fail-close-mgr-db",
		Backend: BackendMemory,
	}
	db := NewDatabase(cfg, &failingCloseBackend{}, "/tmp/test/fail-close-mgr-db")
	mgr.databases.Store(keyFor("", "fail-close-mgr-db"), db)

	err := mgr.Close()
	if err == nil {
		t.Fatal("Close() returned nil, want error from failing backend")
	}
}

func TestManager_List_InfoContents(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := DatabaseConfig{
		Name:    "info-list-db",
		Backend: BackendMemory,
	}
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	list := mgr.List()
	if len(list) != 1 {
		t.Fatalf("List() returned %d entries, want 1", len(list))
	}

	info := list[0]
	if info.Backend != BackendMemory {
		t.Errorf("Info.Backend = %q, want %q", info.Backend, BackendMemory)
	}
	if info.Status != StatusOpen {
		t.Errorf("Info.Status = %q, want %q", info.Status, StatusOpen)
	}
}

// ---------------------------------------------------------------------------
// Shard ID claim tests
// ---------------------------------------------------------------------------

// validRaftConfig returns a DatabaseRaftConfig naming the given shard ID.
// Pass shardID == 0, as every request does, for the cluster to issue one; a
// non-zero ID is a caller's choice, which create refuses.
func validRaftConfig(shardID uint64) *DatabaseRaftConfig {
	return &DatabaseRaftConfig{
		ClusterMode: RaftNone,
		ShardID:     shardID,
	}
}

func TestManager_CreateClaimsShardIDs(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	names := []string{"alloc-a", "alloc-b", "alloc-c"}
	seen := make(map[uint64]string, len(names))

	for _, name := range names {
		cfg := DatabaseConfig{
			Name:    name,
			Backend: BackendMemory,
			Raft:    validRaftConfig(0), // ShardID == 0 → auto-allocate
		}
		db, err := mgr.Create(cfg)
		if err != nil {
			t.Fatalf("Create(%q) returned unexpected error: %v", name, err)
		}
		id := db.ShardID()
		if id == 0 {
			t.Errorf("database %q: ShardID() = 0 after auto-allocation, want non-zero", name)
		}
		if prev, exists := seen[id]; exists {
			t.Errorf("duplicate shard ID %d assigned to %q and %q", id, name, prev)
		}
		seen[id] = name
	}
}

// containsSubstring reports whether s contains substr.
func containsSubstring(s, substr string) bool {
	return len(s) >= len(substr) && searchSubstring(s, substr)
}

// searchSubstring performs a simple substring search.
func searchSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestManager_WithBackendFactory(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	// Use a custom factory via WithBackendFactory option.
	customFactory := NewEmbeddedBackendFactory()
	mgr := newCatalogManager(logger, dataDir, WithBackendFactory(customFactory))
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("factory-db")
	db, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create() with custom factory returned unexpected error: %v", err)
	}
	if db.Name() != "factory-db" {
		t.Errorf("Name() = %q, want %q", db.Name(), "factory-db")
	}
}

func TestManager_UpdateEtcd_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateEtcd("nonexistent", &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379"})
	if err == nil {
		t.Fatal("UpdateEtcd() returned nil, want *NotFoundError")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateEtcd() error type = %T, want *NotFoundError", err)
	}
	if notFoundErr.Name != "nonexistent" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "nonexistent")
	}
}

func TestManager_UpdateEtcd_InvalidConfig(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("etcd-invalid-db")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Etcd enabled but missing ListenAddr should fail validation.
	err := mgr.UpdateEtcd("etcd-invalid-db", &EtcdConfig{Enabled: true, ListenAddr: ""})
	if err == nil {
		t.Fatal("UpdateEtcd() returned nil, want error for invalid etcd config")
	}
	var addrErr *EtcdListenAddrRequiredError
	if !errors.As(err, &addrErr) {
		t.Fatalf("UpdateEtcd() error type = %T, want *EtcdListenAddrRequiredError", err)
	}
}

// The etcd revision counter needs a replicated log: an update enabling etcd
// refuses every non-raft backend with the same typed error ResolveBinding
// returns at create, leaves the record unchanged, and accepts a raft backend.
// Disabling etcd is accepted on every backend.
func TestManager_UpdateEtcd_RequiresRaftBackend(t *testing.T) {
	tests := []struct {
		backend BackendType
		refused bool
	}{
		{BackendPebble, true},
		{BackendMemory, true},
		{BackendFile, true},
		{BackendRaft, false},
	}
	for _, tt := range tests {
		t.Run(string(tt.backend), func(t *testing.T) {
			mgr := newTestManager(t)
			defer func() { _ = mgr.Close() }()

			name := "etcd-" + string(tt.backend) + "-db"
			if _, err := mgr.Create(DatabaseConfig{Name: name, Backend: tt.backend}); err != nil {
				t.Fatalf("Create(%s) error = %v", tt.backend, err)
			}

			err := mgr.UpdateEtcd(name, &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379"})
			if !tt.refused {
				if err != nil {
					t.Fatalf("UpdateEtcd() on %s = %v, want nil", tt.backend, err)
				}
				return
			}
			var raftErr *EtcdRequiresRaftBackendError
			if !errors.As(err, &raftErr) || raftErr.Name != name || raftErr.Backend != tt.backend {
				t.Fatalf("UpdateEtcd() on %s = %v, want *EtcdRequiresRaftBackendError{%s, %s}", tt.backend, err, name, tt.backend)
			}
			db, err := mgr.Get(name)
			if err != nil {
				t.Fatalf("Get() error = %v", err)
			}
			if e := db.Config().Protocol.Etcd; e != nil && e.Enabled {
				t.Fatalf("refused UpdateEtcd() left etcd enabled on %s: %+v", tt.backend, e)
			}
			if err := mgr.UpdateEtcd(name, &EtcdConfig{Enabled: false}); err != nil {
				t.Fatalf("UpdateEtcd(disabled) on %s = %v, want nil", tt.backend, err)
			}
		})
	}
}

func TestManager_UpdateRaft_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateRaft("nonexistent", &DatabaseRaftConfig{ClusterMode: RaftNone})
	if err == nil {
		t.Fatal("UpdateRaft() returned nil, want *NotFoundError")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateRaft() error type = %T, want *NotFoundError", err)
	}
}

func TestManager_UpdateRaft_InvalidConfig(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := DatabaseConfig{Name: "raft-invalid-db", Backend: BackendRaft}
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Invalid cluster mode should fail validation.
	err := mgr.UpdateRaft("raft-invalid-db", &DatabaseRaftConfig{ClusterMode: RaftClusterMode("bad-mode")})
	if err == nil {
		t.Fatal("UpdateRaft() returned nil, want error for invalid raft config")
	}
	var raftErr *InvalidRaftClusterModeError
	if !errors.As(err, &raftErr) {
		t.Fatalf("UpdateRaft() error type = %T, want *InvalidRaftClusterModeError", err)
	}
}

func TestManager_UpdateBarrier_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateBarrier("nonexistent", &DatabaseBarrierConfig{Enabled: true})
	if err == nil {
		t.Fatal("UpdateBarrier() returned nil, want *NotFoundError")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateBarrier() error type = %T, want *NotFoundError", err)
	}
}

// TestManager_UpdateBarrier_Enable_RejectedNotMigrated verifies that
// enabling a barrier via UpdateBarrier on a database that was created
// WITHOUT one active is rejected: this API never re-encrypts existing data,
// so a barrier's Enabled state is fixed at creation time.
func TestManager_UpdateBarrier_Enable_RejectedNotMigrated(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validDedicatedMemoryConfig(t, "barrier-update-db")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	barrierCfg := &DatabaseBarrierConfig{Enabled: true, Mode: "passphrase"}
	err := mgr.UpdateBarrier("barrier-update-db", barrierCfg)
	if err == nil {
		t.Fatal("UpdateBarrier() enabling a never-active barrier = nil, want *BarrierMigrationNotSupportedError")
	}
	var migErr *BarrierMigrationNotSupportedError
	if !errors.As(err, &migErr) {
		t.Fatalf("error type = %T, want *BarrierMigrationNotSupportedError", err)
	}
	if migErr.Direction != "enable" {
		t.Errorf("BarrierMigrationNotSupportedError.Direction = %q, want %q", migErr.Direction, "enable")
	}

	// The rejected update must not have been persisted.
	db, getErr := mgr.Get("barrier-update-db")
	if getErr != nil {
		t.Fatalf("Get() returned unexpected error: %v", getErr)
	}
	if db.BarrierEnabled() {
		t.Error("BarrierEnabled() = true after a rejected UpdateBarrier, want false")
	}
}

// TestManager_UpdateBarrier_Disable_RejectedWhenActive verifies that
// disabling an ACTIVELY barrier-wrapped database via UpdateBarrier is
// rejected: doing so without decrypting the existing ciphertext would
// corrupt (not remove) protection, since subsequent reads would stop
// decrypting data that is still encrypted on disk.
func TestManager_UpdateBarrier_Disable_RejectedWhenActive(t *testing.T) {
	bm := newTestBarrierManager(t)
	mgr := newCatalogManager(nil, t.TempDir(), WithBarrierManager(bm))
	defer func() { _ = mgr.Close() }()

	cfg := validDedicatedMemoryConfig(t, "barrier-active-disable-db")
	cfg.Barrier = &DatabaseBarrierConfig{Enabled: true, Mode: "passphrase"}
	if _, err := mgr.CreateWithCredentials(context.Background(), cfg, testCreds()); err != nil {
		t.Fatalf("CreateWithCredentials() error = %v", err)
	}

	err := mgr.UpdateBarrier("barrier-active-disable-db", &DatabaseBarrierConfig{Enabled: false})
	if err == nil {
		t.Fatal("UpdateBarrier() disabling an active barrier = nil, want *BarrierMigrationNotSupportedError")
	}
	var migErr *BarrierMigrationNotSupportedError
	if !errors.As(err, &migErr) {
		t.Fatalf("error type = %T, want *BarrierMigrationNotSupportedError", err)
	}
	if migErr.Direction != "disable" {
		t.Errorf("BarrierMigrationNotSupportedError.Direction = %q, want %q", migErr.Direction, "disable")
	}

	db, getErr := mgr.Get("barrier-active-disable-db")
	if getErr != nil {
		t.Fatalf("Get() returned unexpected error: %v", getErr)
	}
	if !db.BarrierEnabled() {
		t.Error("BarrierEnabled() = false after a rejected UpdateBarrier(disable), want true")
	}
}

// TestManager_UpdateBarrier_IdempotentRefresh_Allowed verifies that
// UpdateBarrier still performs the one safe transition: re-affirming
// Enabled=true on a database whose barrier is already active, which
// refreshes non-secret bookkeeping (Mode/SharesRequired/SharesTotal)
// without changing the active encryption state.
func TestManager_UpdateBarrier_IdempotentRefresh_Allowed(t *testing.T) {
	bm := newTestBarrierManager(t)
	mgr := newCatalogManager(nil, t.TempDir(), WithBarrierManager(bm))
	defer func() { _ = mgr.Close() }()

	cfg := validDedicatedMemoryConfig(t, "barrier-idempotent-db")
	cfg.Barrier = &DatabaseBarrierConfig{Enabled: true, Mode: "passphrase"}
	if _, err := mgr.CreateWithCredentials(context.Background(), cfg, testCreds()); err != nil {
		t.Fatalf("CreateWithCredentials() error = %v", err)
	}

	barrierCfg := &DatabaseBarrierConfig{Enabled: true, Mode: "passphrase"}
	if err := mgr.UpdateBarrier("barrier-idempotent-db", barrierCfg); err != nil {
		t.Fatalf("UpdateBarrier() re-affirming an active barrier returned unexpected error: %v", err)
	}

	db, err := mgr.Get("barrier-idempotent-db")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	if !db.BarrierEnabled() {
		t.Error("BarrierEnabled() = false after idempotent UpdateBarrier, want true")
	}
	info := db.Info()
	if info.Barrier == nil || !info.Barrier.Enabled {
		t.Error("Info().Barrier.Enabled = false after idempotent UpdateBarrier, want true")
	}
}

func TestManager_UpdateConnection_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	conn := &DatabaseConnectionConfig{Transport: "grpc", Address: "127.0.0.1:9090"}
	err := mgr.UpdateConnection("nonexistent", conn)
	if err == nil {
		t.Fatal("UpdateConnection() returned nil, want *NotFoundError")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateConnection() error type = %T, want *NotFoundError", err)
	}
}

func TestManager_UpdateConnection_InvalidConfig(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("conn-invalid-db")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Missing address should fail validation.
	err := mgr.UpdateConnection("conn-invalid-db", &DatabaseConnectionConfig{Transport: "grpc", Address: ""})
	if err == nil {
		t.Fatal("UpdateConnection() returned nil, want error for invalid connection config")
	}
	var connErr *ConnectionRequiredError
	if !errors.As(err, &connErr) {
		t.Fatalf("UpdateConnection() error type = %T, want *ConnectionRequiredError", err)
	}
}

func TestManager_UpdateConnection_Success(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("conn-update-db")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	conn := &DatabaseConnectionConfig{Transport: "grpc", Address: "127.0.0.1:9090"}
	if err := mgr.UpdateConnection("conn-update-db", conn); err != nil {
		t.Fatalf("UpdateConnection() returned unexpected error: %v", err)
	}

	db, err := mgr.Get("conn-update-db")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	info := db.Info()
	if info.Connection == nil {
		t.Fatal("Info().Connection = nil, want non-nil after UpdateConnection")
	}
	if info.Connection.Transport != "grpc" {
		t.Errorf("Connection.Transport = %q, want %q", info.Connection.Transport, "grpc")
	}
}

// A create enabling etcd is refused on every non-raft backend with the same
// typed error UpdateEtcd returns, and nothing is created; a raft backend is
// accepted. Before, only the "not compiled in" capability check refused it, so
// a binary with qrdb_etcd recorded etcd on a pebble database.
func TestManager_Create_EtcdRequiresRaftBackend(t *testing.T) {
	tests := []struct {
		backend BackendType
		refused bool
	}{
		{BackendPebble, true},
		{BackendMemory, true},
		{BackendFile, true},
		{BackendRaft, false},
	}
	for _, tt := range tests {
		t.Run(string(tt.backend), func(t *testing.T) {
			mgr := newTestManager(t)
			defer func() { _ = mgr.Close() }()

			name := "etcd-create-" + string(tt.backend) + "-db"
			_, err := mgr.Create(DatabaseConfig{
				Name:     name,
				Backend:  tt.backend,
				Protocol: ProtocolConfig{Etcd: &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379"}},
			})
			if !tt.refused {
				if err != nil {
					t.Fatalf("Create() on %s = %v, want nil", tt.backend, err)
				}
				return
			}
			var raftErr *EtcdRequiresRaftBackendError
			if !errors.As(err, &raftErr) || raftErr.Name != name || raftErr.Backend != tt.backend {
				t.Fatalf("Create() on %s = %v, want *EtcdRequiresRaftBackendError{%s, %s}", tt.backend, err, name, tt.backend)
			}
			if _, gerr := mgr.Get(name); gerr == nil {
				t.Fatalf("Get(%s) after a refused create found the database", name)
			}
		})
	}
}

func TestManager_UpdateEtcd_NilConfig(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("etcd-nil-db")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// nil etcd config should be accepted (disabling etcd).
	if err := mgr.UpdateEtcd("etcd-nil-db", nil); err != nil {
		t.Fatalf("UpdateEtcd(nil) returned unexpected error: %v", err)
	}
}

func TestManager_UpdateRaft_NilConfig(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("raft-nil-db")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// nil raft config should be accepted.
	if err := mgr.UpdateRaft("raft-nil-db", nil); err != nil {
		t.Fatalf("UpdateRaft(nil) returned unexpected error: %v", err)
	}
}

func TestManager_UpdateConnection_NilConfig(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("conn-nil-db")
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// nil connection config should be accepted.
	if err := mgr.UpdateConnection("conn-nil-db", nil); err != nil {
		t.Fatalf("UpdateConnection(nil) returned unexpected error: %v", err)
	}
}

// TestManager_UpdateReplicas_NotFound verifies UpdateReplicasForTenant returns
// *NotFoundError for a database that does not exist, mirroring UpdateRaft's
// not-found behavior.
func TestManager_UpdateReplicas_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateReplicasForTenant(context.Background(), "nonexistent", 3)
	if err == nil {
		t.Fatal("UpdateReplicas() returned nil, want *NotFoundError")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateReplicas() error type = %T, want *NotFoundError", err)
	}
}

// TestManager_UpdateReplicas_UpdatesInMemoryConfig verifies UpdateReplicas
// updates the in-memory Database config immediately (reflected by Info() and
// Get() without a reopen).
func TestManager_UpdateReplicas_UpdatesInMemoryConfig(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("replicas-mem-db")
	cfg.Replicas = 1
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	if err := mgr.UpdateReplicasForTenant(context.Background(), "replicas-mem-db", 3); err != nil {
		t.Fatalf("UpdateReplicas() returned unexpected error: %v", err)
	}

	db, err := mgr.Get("replicas-mem-db")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	if got := db.Info().Replicas; got != 3 {
		t.Errorf("Info().Replicas = %d, want 3", got)
	}
	if got := db.Config().Replicas; got != 3 {
		t.Errorf("Config().Replicas = %d, want 3", got)
	}
}

// TestManager_UpdateReplicas_PersistsToCatalog verifies UpdateReplicas
// round-trips through the catalog: a manager reopened against the same data
// directory after UpdateReplicas observes the new replica count, exactly like
// UpdateRaft's persisted DatabaseRaftConfig does.
func TestManager_UpdateReplicas_PersistsToCatalog(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	mgr1 := newCatalogManager(logger, dataDir)
	cfg := validMemoryConfig("replicas-persist-db")
	cfg.Replicas = 1
	if _, err := mgr1.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}
	if err := mgr1.UpdateReplicasForTenant(context.Background(), "replicas-persist-db", 5); err != nil {
		t.Fatalf("UpdateReplicas() returned unexpected error: %v", err)
	}
	if err := mgr1.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}

	mgr2 := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr2.Close() }()

	db, err := mgr2.Open(context.Background(), "", "replicas-persist-db")
	if err != nil {
		t.Fatalf("Open() returned unexpected error: %v", err)
	}
	if got := db.Info().Replicas; got != 5 {
		t.Errorf("reopened Info().Replicas = %d, want 5 (persisted in the catalog)", got)
	}
}

func TestManager_BarrierManager_ReturnsNil(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	if bm := mgr.BarrierManager(); bm != nil {
		t.Errorf("BarrierManager() = %v, want nil for manager without barrier", bm)
	}
}

func TestManager_Create_WithSQL(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr.Close() }()

	cfg := DatabaseConfig{
		Name:     "sql-create-db",
		Backend:  BackendMemory,
		Protocol: ProtocolConfig{MySQL: true, PostgreSQL: true},
	}
	db, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Verify the in-memory config.
	sql := db.ProtocolConfig()
	if !sql.MySQL {
		t.Error("ProtocolConfig().MySQL = false, want true")
	}
	if !sql.PostgreSQL {
		t.Error("ProtocolConfig().PostgreSQL = false, want true")
	}

	// Verify Info() includes Protocol.
	info := db.Info()
	if !info.Protocol.MySQL {
		t.Error("Info().Protocol.MySQL = false, want true")
	}
	if !info.Protocol.PostgreSQL {
		t.Error("Info().Protocol.PostgreSQL = false, want true")
	}

	if meta := catalogRecord(t, mgr, "", "sql-create-db"); !meta.Protocol.MySQL || !meta.Protocol.PostgreSQL {
		t.Errorf("catalog record Protocol = %+v, want MySQL and PostgreSQL", meta.Protocol)
	}
}

func TestManager_Open_ReadsSQL(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

	// Create a database with Protocol config, then close the manager.
	mgr1 := newCatalogManager(logger, dataDir)
	cfg := DatabaseConfig{
		Name:     "sql-reopen-db",
		Backend:  BackendMemory,
		Protocol: ProtocolConfig{MySQL: true, PostgreSQL: false},
	}
	if _, err := mgr1.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}
	if err := mgr1.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}

	// Create a new manager and reopen the database.
	mgr2 := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr2.Close() }()

	db, err := mgr2.Open(context.Background(), "", "sql-reopen-db")
	if err != nil {
		t.Fatalf("Open() returned unexpected error: %v", err)
	}

	sql := db.ProtocolConfig()
	if !sql.MySQL {
		t.Error("ProtocolConfig().MySQL = false after reopen, want true")
	}
	if sql.PostgreSQL {
		t.Error("ProtocolConfig().PostgreSQL = true after reopen, want false")
	}
}

func TestManager_UpdateProtocol_Success(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	cfg := validMemoryConfig("sql-update-mgr-db")
	db, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Initial Protocol config should be zero.
	sql := db.ProtocolConfig()
	if sql.MySQL || sql.PostgreSQL {
		t.Fatal("initial ProtocolConfig() is not zero value")
	}

	// Update Protocol config via manager.
	if err := mgr.UpdateProtocol("sql-update-mgr-db", ProtocolConfig{MySQL: true, PostgreSQL: true}); err != nil {
		t.Fatalf("UpdateProtocol() returned unexpected error: %v", err)
	}

	// Verify in-memory state updated.
	sql = db.ProtocolConfig()
	if !sql.MySQL {
		t.Error("ProtocolConfig().MySQL = false after UpdateProtocol, want true")
	}
	if !sql.PostgreSQL {
		t.Error("ProtocolConfig().PostgreSQL = false after UpdateProtocol, want true")
	}
}

func TestManager_UpdateProtocol_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateProtocol("nonexistent-db", ProtocolConfig{MySQL: true})
	if err == nil {
		t.Fatal("UpdateProtocol() returned nil, want *NotFoundError")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateProtocol() error type = %T, want *NotFoundError", err)
	}
	if notFoundErr.Name != "nonexistent-db" {
		t.Errorf("NotFoundError.Name = %q, want %q", notFoundErr.Name, "nonexistent-db")
	}
}

func TestManager_UpdateProtocol_PersistsToMeta(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr.Close() }()

	cfg := DatabaseConfig{
		Name:     "sql-persist-db",
		Backend:  BackendMemory,
		Protocol: ProtocolConfig{MySQL: false, PostgreSQL: false},
	}
	if _, err := mgr.Create(cfg); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	// Update Protocol config.
	if err := mgr.UpdateProtocol("sql-persist-db", ProtocolConfig{MySQL: true, PostgreSQL: true}); err != nil {
		t.Fatalf("UpdateProtocol() returned unexpected error: %v", err)
	}

	if meta := catalogRecord(t, mgr, "", "sql-persist-db"); !meta.Protocol.MySQL || !meta.Protocol.PostgreSQL {
		t.Errorf("catalog record Protocol = %+v after UpdateProtocol, want MySQL and PostgreSQL", meta.Protocol)
	}

	// A fresh manager over the same catalog reads it back.
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}

	mgr2 := newCatalogManager(logger, dataDir)
	defer func() { _ = mgr2.Close() }()

	db, err := mgr2.Open(context.Background(), "", "sql-persist-db")
	if err != nil {
		t.Fatalf("Open() returned unexpected error: %v", err)
	}

	sql := db.ProtocolConfig()
	if !sql.MySQL {
		t.Error("ProtocolConfig().MySQL = false after reopen, want true")
	}
	if !sql.PostgreSQL {
		t.Error("ProtocolConfig().PostgreSQL = false after reopen, want true")
	}
}
