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
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

type countingFencer struct{ fences, releases int }

func (c *countingFencer) Fence(context.Context) (func(), error) {
	c.fences++
	return func() { c.releases++ }, nil
}

// The boot restore runs in the boot's order: the trail before anything is
// attached, the system unit once the data plane is, the tenants after.
func TestStandaloneUnits_BootRestoreInBootOrder(t *testing.T) {
	key := string(systemDatabasePrefix("default")[0]) + "s1"
	srcStore := memory.NewStorage()
	t.Cleanup(func() { _ = srcStore.Close() })
	bootPut(t, srcStore, key, "sys")
	src := newStandaloneUnits([]string{"default"})
	src.attachSystem(srcStore, &countingFencer{})
	srcTrail := complianceAuditPath(t.TempDir())
	trail := []byte("rec-1\n")
	if err := os.WriteFile(srcTrail, trail, 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir := t.TempDir()
	keyDir, _ := seedStandaloneBackupFrom(t, backupDir, "boot", src.provider(srcTrail))
	f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "boot"}
	ctx := context.Background()

	dataDir := t.TempDir()
	units := newStandaloneUnits(nil)
	p := units.provider(complianceAuditPath(dataDir))
	if err := restoreStandaloneFromBackup(ctx, f, p, service.RestorePartAudit, nil, audit.FailClosed); err != nil {
		t.Fatalf("audit part: %v", err)
	}
	if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("trail = %q, %v; want %q", got, err, trail)
	}

	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	fencer := &countingFencer{}
	units.attachSystem(stg, fencer)
	units.beginBootRestore(nil)
	if err := restoreStandaloneFromBackup(ctx, f, p, service.RestorePartSystem, nil, audit.FailClosed); err != nil {
		t.Fatalf("system part: %v", err)
	}
	if got := bootGet(t, stg, key); got != "sys" {
		t.Fatalf("system default/s1 = %q, want sys", got)
	}
	if err := restoreStandaloneFromBackup(ctx, f, p, service.RestorePartTenants, nil, audit.FailClosed); err != nil {
		t.Fatalf("tenants part: %v", err)
	}
	units.endBootRestore()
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
	src := newStandaloneUnits([]string{"default"})
	src.attachSystem(srcStore, &countingFencer{})
	srcTrail := complianceAuditPath(t.TempDir())
	trail := []byte("rec-1\n")
	if err := os.WriteFile(srcTrail, trail, 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir := t.TempDir()
	keyDir, _ := seedStandaloneBackupFrom(t, backupDir, "boot", src.provider(srcTrail))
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
			err := bootRestoreAudit(ctx, f, newStandaloneUnits(nil), audit.FailClosed)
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
			if err := bootRestoreAudit(ctx, f, newStandaloneUnits(nil), audit.FailClosed); err != nil {
				t.Fatalf("retry on the cleaned data dir: %v", err)
			}
			if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || !bytes.Equal(got, trail) {
				t.Fatalf("trail after the retry = %q, %v; want %q", got, err, trail)
			}
		})
	}
}

// Before the data plane is attached the fence is a no-op; after, it is the
// data plane's.
func TestStandaloneUnits_FenceFollowsAttach(t *testing.T) {
	units := newStandaloneUnits(nil)
	release, err := units.fence(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	fencer := &countingFencer{}
	units.attachSystem(memory.NewStorage(), fencer)
	release, err = units.fence(context.Background())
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
	units := newStandaloneUnits(nil)
	fencer := &countingFencer{}
	units.attachSystem(memory.NewStorage(), fencer)
	units.attachTenants(reg, hosts)

	inflight, err := hosts.AdmitHome("acme")
	if err != nil {
		t.Fatal(err)
	}
	gaveUp, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := units.fence(gaveUp); !errors.Is(err, context.Canceled) {
		t.Fatalf("fence with a tenant write in flight = %v, want context.Canceled", err)
	}
	if fencer.fences != 0 {
		t.Fatalf("system fences %d before the tenant writers drained, want 0", fencer.fences)
	}
	inflight()

	release, err := units.fence(context.Background())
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

// A tenant registered after the boot restore began is one the restore
// creates, never an existing target tenant.
func TestStandaloneUnits_BeginBootRestoreRecordsPresentTenants(t *testing.T) {
	units := newStandaloneUnits(nil)
	units.beginBootRestore([]string{"acme"})
	if _, ok := units.restoring["acme"]; !ok {
		t.Fatal("a tenant present at the start was not recorded")
	}
	if _, ok := units.restoring["globex"]; ok {
		t.Fatal("an absent tenant was recorded as present")
	}
	units.endBootRestore()
	if units.restoring != nil {
		t.Fatal("endBootRestore kept the record")
	}
}
