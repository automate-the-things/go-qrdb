package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// migrationDatabaseCanary is a value written in plaintext to a database's
// own store; after the migration no file of that store may still hold it.
var migrationDatabaseCanary = []byte("qrdb-system-migration-database-canary")

// newMigrationDatabase builds the boot database manager the daemon builds,
// with its binding factory, and creates a prefix tenant's pebble database
// in a store of its own holding the canary.
func newMigrationDatabase(t *testing.T, dataDir string, raftMode bool) (*database.Manager, *int) {
	t.Helper()
	m := newBootDatabaseManager(dataDir, database.Defaults{})
	if _, err := installBindingFactory(m, dataDir, database.Defaults{}, nil, qrdbconfig.StorageConfig{},
		func() tenant.TenantServicer { return prefixTenantService{} },
		func() *seal.BarrierRegistry { return nil }, raftMode); err != nil {
		t.Fatalf("installBindingFactory: %v", err)
	}
	cat, err := database.NewKVCatalog(kvstore.NewMemoryKVStore(), nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	m.SetCatalog(cat)
	db, err := m.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendPebble})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := db.Backend().Put(context.Background(), []byte("k"), migrationDatabaseCanary); err != nil {
		t.Fatalf("Put: %v", err)
	}
	closes := new(int)
	t.Cleanup(func() { _ = m.Close() })
	return m, closes
}

// storesHoldingCanary names the files under root that still hold the canary.
func storesHoldingCanary(t *testing.T, root string) []string {
	t.Helper()
	var hits []string
	// Walk and read through an os.Root so a path is never reopened by name
	// outside the tree it was found in (gosec G122).
	r, err := os.OpenRoot(root)
	if err != nil {
		t.Fatalf("open root %s: %v", root, err)
	}
	defer func() { _ = r.Close() }()
	err = fs.WalkDir(r.FS(), ".", func(rel string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		path := filepath.Join(root, rel)
		data, rerr := r.ReadFile(rel)
		if rerr != nil {
			return rerr
		}
		if bytes.Contains(data, migrationDatabaseCanary) {
			hits = append(hits, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return hits
}

// TestHandleSystemMigration_ReencryptsDatabaseStores pins that the daemon's
// system encryption migration re-encrypts every database the node barrier
// encrypts in a store of its own, after closing the databases to release
// their store locks. A skipped store keeps its plaintext.
func TestHandleSystemMigration_ReencryptsDatabaseStores(t *testing.T) {
	for _, raftMode := range []bool{true, false} {
		t.Run(fmt.Sprintf("raftMode=%v", raftMode), func(t *testing.T) {
			dataDir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dataDir, "wal"), 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			m, closes := newMigrationDatabase(t, dataDir, raftMode)
			dbRoot := filepath.Join(dataDir, "tenants", "acme")
			closeDatabases := func() error { *closes++; return m.Close() }
			if hits := storesHoldingCanary(t, dbRoot); len(hits) == 0 {
				t.Fatalf("no store under %s holds the canary before the migration", dbRoot)
			}

			source := newRecodeSourceBarrier(t)
			req := &systemMigrationRequest{opts: validSystemMigrateOpts(), done: make(chan error, 1)}
			f := &startFlags{dataDir: dataDir, smType: "pebble"}
			reboot, err := handleSystemMigration(req, f, nil, nil, nil, nil, nil, nil, nil,
				&sealSubsystem{SealBarrier: source}, migrationDatabases{manager: m, close: closeDatabases})
			if err != nil || !reboot {
				t.Fatalf("handleSystemMigration = %v, %v; want a reboot", reboot, err)
			}
			if doneErr := <-req.done; doneErr != nil {
				t.Fatalf("req.done = %v, want nil", doneErr)
			}
			if *closes != 1 {
				t.Fatalf("database close calls = %d, want 1", *closes)
			}
			if hits := storesHoldingCanary(t, dbRoot); len(hits) != 0 {
				t.Fatalf("database store files still in plaintext after the migration: %v", hits)
			}
		})
	}
}

// TestHandleSystemMigration_DatabaseCloseFailureStopsBeforeStaging: a
// database close that fails during the quiesce leaves no verified,
// quiescent source, so the migration returns the close error to the
// request and the boot loop, and stages, re-encrypts and swaps nothing:
// the database store still holds its data under the old (plaintext) key
// (Codex round 9, P1 system_migrate.go:340).
func TestHandleSystemMigration_DatabaseCloseFailureStopsBeforeStaging(t *testing.T) {
	for _, raftMode := range []bool{true, false} {
		t.Run(fmt.Sprintf("raftMode=%v", raftMode), func(t *testing.T) {
			dataDir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dataDir, "wal"), 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			m, closes := newMigrationDatabase(t, dataDir, raftMode)
			dbRoot := filepath.Join(dataDir, "tenants", "acme")
			flushFailed := errors.New("flush failed")
			closeDatabases := func() error { *closes++; return errors.Join(m.Close(), flushFailed) }

			source := newRecodeSourceBarrier(t)
			req := &systemMigrationRequest{opts: validSystemMigrateOpts(), done: make(chan error, 1)}
			f := &startFlags{dataDir: dataDir, smType: "pebble"}
			reboot, err := handleSystemMigration(req, f, nil, nil, nil, nil, nil, nil, nil,
				&sealSubsystem{SealBarrier: source}, migrationDatabases{manager: m, close: closeDatabases})
			var closeErr *SystemMigrationDatabaseCloseError
			if reboot || !errors.As(err, &closeErr) || !errors.Is(err, flushFailed) {
				t.Fatalf("handleSystemMigration = %v, %v; want no reboot and *SystemMigrationDatabaseCloseError", reboot, err)
			}
			if doneErr := <-req.done; !errors.As(doneErr, &closeErr) {
				t.Fatalf("req.done = %v, want *SystemMigrationDatabaseCloseError", doneErr)
			}
			if hits := storesHoldingCanary(t, dbRoot); len(hits) == 0 {
				t.Fatal("the migration re-encrypted a database store after its close failed")
			}
		})
	}
}

// TestHandleSystemMigration_RefusesUnmovableDatabaseStore pins that a
// database store the migration cannot move refuses it before the data plane
// is torn down.
func TestHandleSystemMigration_RefusesUnmovableDatabaseStore(t *testing.T) {
	dataDir := t.TempDir()
	m, closes := newMigrationDatabase(t, dataDir, true)
	source := newRecodeSourceBarrier(t)
	req := &systemMigrationRequest{opts: validSystemMigrateOpts(), done: make(chan error, 1)}
	f := &startFlags{dataDir: dataDir, smType: "pebble",
		storageConfig: qrdbconfig.StorageConfig{WALDir: filepath.Join(dataDir, "external-wal")}}
	bootCtx, bootCancel := context.WithCancel(context.Background())
	defer bootCancel()
	reboot, err := handleSystemMigration(req, f, nil, nil, nil, nil, nil, nil, bootCancel,
		&sealSubsystem{SealBarrier: source}, migrationDatabases{manager: m, close: func() error { *closes++; return nil }})
	var unsupported *database.StoreMigrationUnsupportedError
	if reboot || !errors.As(err, &unsupported) {
		t.Fatalf("handleSystemMigration = %v, %v; want *StoreMigrationUnsupportedError, no reboot", reboot, err)
	}
	if doneErr := <-req.done; !errors.Is(doneErr, err) {
		t.Fatalf("req.done = %v, want %v", doneErr, err)
	}
	if bootCtx.Err() != nil || *closes != 0 {
		t.Fatalf("data plane torn down before the refusal (boot ctx %v, closes %d)", bootCtx.Err(), *closes)
	}
	if got := source.ActiveStrategy(); got != seal.StrategyNone {
		t.Fatalf("active strategy = %q, want %q", got, seal.StrategyNone)
	}
}

// TestHandleSystemMigration_RefusesWhileMemoryDatabasesLive drives the real
// migration entry point on a Raft node's real database manager holding a live
// memory database: the migration is refused with a typed error naming it,
// before anything is torn down, and the memory database keeps its data
// (go-qrdb#923 r7 P0).
func TestHandleSystemMigration_RefusesWhileMemoryDatabasesLive(t *testing.T) {
	// The memory database lives on a standalone node and on a raft-mode
	// node alike (ruling 1350): the refusal must name it on both, before
	// anything is torn down.
	memoryCache := database.DatabaseConfig{TenantID: "acme", Name: "cache", Backend: database.BackendMemory}
	// A raft group whose state storage is memory holds this node's replica
	// in this process only, exactly like a memory database.
	raftGroupCache := database.DatabaseConfig{TenantID: "acme", Name: "cache", Backend: database.BackendRaft,
		Raft: &database.DatabaseRaftConfig{StateStorage: database.BackendMemory}}
	for _, tc := range []struct {
		name     string
		raftMode bool
		cfg      database.DatabaseConfig
	}{
		{name: "standalone", raftMode: false, cfg: memoryCache},
		{name: "raft", raftMode: true, cfg: memoryCache},
		{name: "raft group", raftMode: true, cfg: raftGroupCache},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			m, closes := newMigrationDatabase(t, dataDir, tc.raftMode)
			if tc.cfg.Backend == database.BackendRaft {
				claimer, err := shard.NewClaimer(kvstore.NewMemoryKVStore())
				if err != nil {
					t.Fatalf("shard.NewClaimer: %v", err)
				}
				m.SetShardIDClaimer(claimer)
			}
			mem, err := m.Create(tc.cfg)
			if err != nil {
				t.Fatalf("Create memory database: %v", err)
			}
			if err := mem.Backend().Put(context.Background(), []byte("k"), migrationDatabaseCanary); err != nil {
				t.Fatalf("Put: %v", err)
			}
			source := newRecodeSourceBarrier(t)
			req := &systemMigrationRequest{opts: validSystemMigrateOpts(), done: make(chan error, 1)}
			f := &startFlags{dataDir: dataDir, smType: "pebble"}
			bootCtx, bootCancel := context.WithCancel(context.Background())
			defer bootCancel()
			reboot, err := handleSystemMigration(req, f, nil, nil, nil, nil, nil, nil, bootCancel,
				&sealSubsystem{SealBarrier: source}, migrationDatabases{manager: m, close: func() error { *closes++; return nil }})
			var memErr *SystemMigrationMemoryDatabasesError
			if reboot || !errors.As(err, &memErr) || len(memErr.Databases) != 1 || memErr.Databases[0] != "acme/cache" {
				t.Fatalf("handleSystemMigration = %v, %v; want *SystemMigrationMemoryDatabasesError naming acme/cache, no reboot", reboot, err)
			}
			if doneErr := <-req.done; !errors.Is(doneErr, err) {
				t.Fatalf("req.done = %v, want %v", doneErr, err)
			}
			if bootCtx.Err() != nil || *closes != 0 {
				t.Fatalf("data plane torn down before the refusal (boot ctx %v, closes %d)", bootCtx.Err(), *closes)
			}
			got, err := mem.Backend().Get(context.Background(), []byte("k"))
			if err != nil || string(got) != string(migrationDatabaseCanary) {
				t.Fatalf("memory database after the refusal: %q, %v; want the canary", got, err)
			}
			if active := source.ActiveStrategy(); active != seal.StrategyNone {
				t.Fatalf("active strategy = %q, want %q", active, seal.StrategyNone)
			}
		})
	}
}

// TestPreflightSystemMigration_RefusesBeforeTeardown pins go-qrdb#1771
// round 6 P1 7: the boot loop runs the refusal checks before it stops any
// service of its own, so an unmovable store answers the client while the
// node keeps serving, and the create fence is lifted again.
func TestPreflightSystemMigration_RefusesBeforeTeardown(t *testing.T) {
	dataDir := t.TempDir()
	m, closes := newMigrationDatabase(t, dataDir, true)
	req := &systemMigrationRequest{opts: validSystemMigrateOpts(), done: make(chan error, 1)}
	f := &startFlags{dataDir: dataDir, smType: "pebble",
		storageConfig: qrdbconfig.StorageConfig{WALDir: filepath.Join(dataDir, "external-wal")}}
	pre, err := preflightSystemMigration(req, f, &sealSubsystem{SealBarrier: newRecodeSourceBarrier(t)},
		migrationDatabases{manager: m, close: func() error { *closes++; return nil }})
	var unsupported *database.StoreMigrationUnsupportedError
	if pre != nil || !errors.As(err, &unsupported) {
		t.Fatalf("preflight = %v, %v; want nil, *StoreMigrationUnsupportedError", pre, err)
	}
	if doneErr := <-req.done; !errors.Is(doneErr, err) {
		t.Fatalf("req.done = %v, want %v", doneErr, err)
	}
	if *closes != 0 {
		t.Fatalf("preflight closed the database manager %d times", *closes)
	}
	if _, err := m.Create(database.DatabaseConfig{TenantID: "acme", Name: "after", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("create after a refused preflight: %v (fence not lifted)", err)
	}

	pre, err = preflightSystemMigration(&systemMigrationRequest{opts: validSystemMigrateOpts(), done: make(chan error, 1)},
		f, nil, migrationDatabases{manager: m})
	var disabled *SystemMigrationSealDisabledError
	if pre != nil || !errors.As(err, &disabled) {
		t.Fatalf("preflight without seal = %v, %v; want *SystemMigrationSealDisabledError", pre, err)
	}
}

// The system migration fences database creates before it lists the stores;
// the release lifts the fence.
func TestSystemMigrationDatabases_FenceCreates(t *testing.T) {
	migrationDatabases{}.fenceCreates()()
	m, _ := newMigrationDatabase(t, t.TempDir(), false)
	release := migrationDatabases{manager: m}.fenceCreates()
	_, err := m.Create(database.DatabaseConfig{TenantID: "acme", Name: "billing", Backend: database.BackendMemory})
	var fenced *database.CreatesFencedError
	if !errors.As(err, &fenced) {
		t.Fatalf("create under the fence: err = %v, want *database.CreatesFencedError", err)
	}
	release()
	if _, err := m.Create(database.DatabaseConfig{TenantID: "acme", Name: "billing", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("create after the release: %v", err)
	}
}
