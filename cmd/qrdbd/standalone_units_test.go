package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	vectorstorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

type countingFencer struct{ fences, releases int }

func (c *countingFencer) Fence(context.Context) (func(), error) {
	c.fences++
	return func() { c.releases++ }, nil
}

// The boot restore runs in the boot's order: the trail before anything is
// attached, the system unit once the data plane is, the tenants after.
func TestStandaloneUnits_BootRestoreInBootOrder(t *testing.T) {
	key := string(server.SystemDatabasePrefix("default")[0]) + "s1"
	srcStore := memory.NewStorage()
	t.Cleanup(func() { _ = srcStore.Close() })
	bootPut(t, srcStore, key, "sys")
	src := server.NewStandaloneUnits([]string{"default"})
	src.AttachSystem(srcStore, &countingFencer{})
	srcTrail := complianceAuditPath(t.TempDir())
	trail := []byte("rec-1\n")
	if err := os.WriteFile(srcTrail, trail, 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir := t.TempDir()
	keyDir, _ := seedStandaloneBackupFrom(t, backupDir, "boot", src.Provider(srcTrail))
	f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "boot"}
	ctx := context.Background()

	dataDir := t.TempDir()
	units := server.NewStandaloneUnits(nil)
	p := units.Provider(complianceAuditPath(dataDir))
	if err := restoreStandaloneFromBackup(ctx, f, p, service.RestorePartAudit, nil, audit.FailClosed); err != nil {
		t.Fatalf("audit part: %v", err)
	}
	if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("trail = %q, %v; want %q", got, err, trail)
	}

	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	fencer := &countingFencer{}
	units.AttachSystem(stg, fencer)
	units.BeginBootRestore(nil)
	if err := restoreStandaloneFromBackup(ctx, f, p, service.RestorePartSystem, nil, audit.FailClosed); err != nil {
		t.Fatalf("system part: %v", err)
	}
	if got := bootGet(t, stg, key); got != "sys" {
		t.Fatalf("system default/s1 = %q, want sys", got)
	}
	if err := restoreStandaloneFromBackup(ctx, f, p, service.RestorePartTenants, nil, audit.FailClosed); err != nil {
		t.Fatalf("tenants part: %v", err)
	}
	units.EndBootRestore()
	if fencer.fences != fencer.releases {
		t.Fatalf("fences %d, releases %d; every fence is released", fencer.fences, fencer.releases)
	}

	err := restoreStandaloneFromBackup(ctx, f, p, service.RestorePartSystem, nil, audit.FailClosed)
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) {
		t.Fatalf("second system import = %v, want *service.RestoreTargetNotEmptyError", err)
	}
}

// TestStandaloneUnits_BootRestorePreflightRefusesNonEmptyData: a data dir
// holding a system store or a tenant data root refuses the boot restore with
// RestoreTargetNotEmptyError naming the path before the audit phase imports
// anything (the empty trail stays empty), and the restore runs once the dir
// is clean.
func TestStandaloneUnits_BootRestorePreflightRefusesNonEmptyData(t *testing.T) {
	srcStore := memory.NewStorage()
	t.Cleanup(func() { _ = srcStore.Close() })
	src := server.NewStandaloneUnits([]string{"default"})
	src.AttachSystem(srcStore, &countingFencer{})
	srcTrail := complianceAuditPath(t.TempDir())
	trail := []byte("rec-1\n")
	if err := os.WriteFile(srcTrail, trail, 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir := t.TempDir()
	keyDir, _ := seedStandaloneBackupFrom(t, backupDir, "boot", src.Provider(srcTrail))
	ctx := context.Background()

	for _, name := range bootRestoreStoreDirs {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			held := filepath.Join(dataDir, name)
			if err := os.MkdirAll(filepath.Join(held, "000001"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(complianceAuditPath(dataDir), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			f := &startFlags{dataDir: dataDir, backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "boot"}
			err := bootRestoreAudit(ctx, f, server.NewStandaloneUnits(nil), audit.FailClosed)
			var notEmpty *service.RestoreTargetNotEmptyError
			if !errors.As(err, &notEmpty) || notEmpty.Unit != held {
				t.Fatalf("boot restore into a data dir holding %s = %v, want *service.RestoreTargetNotEmptyError naming %s", name, err, held)
			}
			if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || len(got) != 0 {
				t.Fatalf("trail after the refusal = %q, %v; want untouched and empty", got, err)
			}

			if err := os.RemoveAll(held); err != nil {
				t.Fatal(err)
			}
			if err := bootRestoreAudit(ctx, f, server.NewStandaloneUnits(nil), audit.FailClosed); err != nil {
				t.Fatalf("retry on the cleaned data dir: %v", err)
			}
			if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || !bytes.Equal(got, trail) {
				t.Fatalf("trail after the retry = %q, %v; want %q", got, err, trail)
			}
		})
	}
}


// TestStandaloneUnits_BootRestorePreflightRefusesNonEmptyPool: a configured
// volume-pool root outside the data dir that holds a tenant volume refuses
// the boot restore with RestoreTargetNotEmptyError naming the root before the
// audit phase imports anything; an empty root (or one holding only
// lost+found) and an absent root admit it.
func TestStandaloneUnits_BootRestorePreflightRefusesNonEmptyPool(t *testing.T) {
	srcStore := memory.NewStorage()
	t.Cleanup(func() { _ = srcStore.Close() })
	src := server.NewStandaloneUnits([]string{"default"})
	src.AttachSystem(srcStore, &countingFencer{})
	srcTrail := complianceAuditPath(t.TempDir())
	trail := []byte("rec-1\n")
	if err := os.WriteFile(srcTrail, trail, 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir := t.TempDir()
	keyDir, _ := seedStandaloneBackupFrom(t, backupDir, "boot", src.Provider(srcTrail))
	ctx := context.Background()

	dataDir := t.TempDir()
	if err := os.WriteFile(complianceAuditPath(dataDir), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	poolRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(poolRoot, "acme", "barrier"), 0o700); err != nil {
		t.Fatal(err)
	}
	f := &startFlags{dataDir: dataDir, backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "boot"}
	f.storageConfig.VolumePools = []qrdbconfig.VolumePoolConfig{
		{Name: "absent", Path: filepath.Join(t.TempDir(), "missing")},
		{Name: "pool-a", Path: poolRoot},
	}
	err := bootRestoreAudit(ctx, f, server.NewStandaloneUnits(nil), audit.FailClosed)
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) || notEmpty.Unit != poolRoot {
		t.Fatalf("boot restore with a pool root holding a tenant volume = %v, want *service.RestoreTargetNotEmptyError naming %s", err, poolRoot)
	}
	if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || len(got) != 0 {
		t.Fatalf("trail after the refusal = %q, %v; want untouched and empty", got, err)
	}
	if _, err := os.Stat(filepath.Join(poolRoot, "acme", "barrier")); err != nil {
		t.Fatalf("the surviving tenant volume after the refusal: %v; want it kept", err)
	}

	if err := os.RemoveAll(filepath.Join(poolRoot, "acme")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(poolRoot, "lost+found"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := bootRestoreAudit(ctx, f, server.NewStandaloneUnits(nil), audit.FailClosed); err != nil {
		t.Fatalf("retry with an empty pool root: %v", err)
	}
	if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("trail after the retry = %q, %v; want %q", got, err, trail)
	}
}

// TestStandaloneUnits_BootRestorePreflightRefusesEveryRealStore builds each
// local store lifecycle opens under a data dir -- every local backend's
// system store (the objstore backend's Pebble state included) and the
// vector store -- and pins that a boot restore into that data dir is refused
// naming one of bootRestoreStoreDirs, with the audit trail untouched.
func TestStandaloneUnits_BootRestorePreflightRefusesEveryRealStore(t *testing.T) {
	srcStore := memory.NewStorage()
	t.Cleanup(func() { _ = srcStore.Close() })
	src := server.NewStandaloneUnits([]string{"default"})
	src.AttachSystem(srcStore, &countingFencer{})
	srcTrail := complianceAuditPath(t.TempDir())
	if err := os.WriteFile(srcTrail, []byte("rec-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir := t.TempDir()
	keyDir, _ := seedStandaloneBackupFrom(t, backupDir, "boot", src.Provider(srcTrail))
	ctx := context.Background()

	backend := func(bt database.BackendType) func(t *testing.T, dataDir string) {
		return func(t *testing.T, dataDir string) {
			stg, err := lifecycle.NewLocalStorage(bt, dataDir, nil, qrdbconfig.StorageConfig{})
			if err != nil {
				t.Fatalf("NewLocalStorage(%s): %v", bt, err)
			}
			if err := stg.Set([]byte("k"), []byte("v")); err != nil {
				t.Fatalf("Set: %v", err)
			}
			if err := stg.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}
	}
	stores := map[string]func(t *testing.T, dataDir string){
		"file":     backend(database.BackendFile),
		"pebble":   backend(database.BackendPebble),
		"objstore": backend(database.BackendObjstore),
		"vector": func(t *testing.T, dataDir string) {
			lg, err := logger.NewWithHandler(slog.DiscardHandler, logger.LogConfig{})
			if err != nil {
				t.Fatal(err)
			}
			vs, err := vectorstorage.NewPebbleVectorStorage(vectorstorage.DefaultConfig(filepath.Join(dataDir, lifecycle.VectorDir)), logger.NewAdapter(lg))
			if err != nil {
				t.Fatalf("NewPebbleVectorStorage: %v", err)
			}
			if err := vs.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		},
	}
	for name, build := range stores {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			build(t, dataDir)
			if err := os.WriteFile(complianceAuditPath(dataDir), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			f := &startFlags{dataDir: dataDir, backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "boot"}
			err := bootRestoreAudit(ctx, f, server.NewStandaloneUnits(nil), audit.FailClosed)
			var notEmpty *service.RestoreTargetNotEmptyError
			if !errors.As(err, &notEmpty) {
				t.Fatalf("boot restore into a data dir holding a %s store = %v, want *service.RestoreTargetNotEmptyError", name, err)
			}
			named := false
			for _, dir := range bootRestoreStoreDirs {
				named = named || notEmpty.Unit == filepath.Join(dataDir, dir)
			}
			if !named {
				t.Fatalf("refusal names %q, want one of the boot restore store dirs", notEmpty.Unit)
			}
			if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || len(got) != 0 {
				t.Fatalf("trail after the refusal = %q, %v; want untouched and empty", got, err)
			}
		})
	}
}

// Before the data plane is attached the fence is a no-op; after, it is the
// data plane's.
func TestStandaloneUnits_FenceFollowsAttach(t *testing.T) {
	units := server.NewStandaloneUnits(nil)
	release, err := units.Fence(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	fencer := &countingFencer{}
	units.AttachSystem(memory.NewStorage(), fencer)
	release, err = units.Fence(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	if fencer.fences != 1 || fencer.releases != 1 {
		t.Fatalf("fences %d, releases %d; want 1, 1", fencer.fences, fencer.releases)
	}
}

// TestStandaloneUnits_FenceHoldsTenantWriters: with the tenant registry
// attached, the units' fence drains the tenant writers before it takes the
// system fence (a tenant write in flight holds it off, and a fence that gives
// up takes neither), refuses tenant writes while held, and releases both.
func TestStandaloneUnits_FenceHoldsTenantWriters(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	reg, err := seal.NewBarrierRegistry(logger, newRecodeSourceBarrier(t))
	if err != nil {
		t.Fatal(err)
	}
	hosts := server.NewTenantHostRegistry(reg, nil, logger)
	units := server.NewStandaloneUnits(nil)
	fencer := &countingFencer{}
	units.AttachSystem(memory.NewStorage(), fencer)
	units.AttachTenants(reg, hosts)

	inflight, err := hosts.AdmitHome("acme")
	if err != nil {
		t.Fatal(err)
	}
	gaveUp, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := units.Fence(gaveUp); !errors.Is(err, context.Canceled) {
		t.Fatalf("fence with a tenant write in flight = %v, want context.Canceled", err)
	}
	if fencer.fences != 0 {
		t.Fatalf("system fences %d before the tenant writers drained, want 0", fencer.fences)
	}
	inflight()

	release, err := units.Fence(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hosts.AdmitHome("acme"); !errors.Is(err, server.ErrTenantBackupInProgress) {
		t.Fatalf("AdmitHome under the fence = %v, want ErrTenantBackupInProgress", err)
	}
	if fencer.fences != 1 {
		t.Fatalf("system fences %d, want 1", fencer.fences)
	}
	release()
	if fencer.releases != 1 {
		t.Fatalf("system releases %d, want 1", fencer.releases)
	}
	done, err := hosts.AdmitHome("acme")
	if err != nil {
		t.Fatalf("AdmitHome after release: %v", err)
	}
	done()
}
