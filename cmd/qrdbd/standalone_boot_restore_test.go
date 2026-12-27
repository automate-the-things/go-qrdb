// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// listingDatabases is a database service whose system tenant holds the named
// databases; ListForTenant is the one method the lister calls.
type listingDatabases struct {
	service.DatabaseServicer
	names []string
	err   error
}

func (d listingDatabases) ListForTenant(ctx context.Context) ([]database.DatabaseInfo, error) {
	if d.err != nil {
		return nil, d.err
	}
	if id := tenant.FromContext(ctx); id != tenantid.System {
		return nil, errors.New("listed for tenant " + id)
	}
	out := make([]database.DatabaseInfo, 0, len(d.names))
	for _, n := range d.names {
		out = append(out, database.DatabaseInfo{Name: n})
	}
	return out, nil
}

// TestSystemDatabaseLister_SortsDedupsAndAlwaysHoldsDefault: the system
// unit's database list names each database once, sorted, the default database
// even when the service does not list it; a list that fails is an error.
func TestSystemDatabaseLister_SortsDedupsAndAlwaysHoldsDefault(t *testing.T) {
	for _, names := range [][]string{
		{"zeta", tenant.DefaultDatabase, "alpha", "zeta"},
		{"zeta", "alpha"},
	} {
		got, err := server.SystemDatabaseLister(listingDatabases{names: names})(context.Background(), tenantid.System)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"alpha", tenant.DefaultDatabase, "zeta"}; !slices.Equal(got, want) {
			t.Fatalf("databases of %v = %v, want %v", names, got, want)
		}
	}
	boom := errors.New("catalog unavailable")
	if _, err := server.SystemDatabaseLister(listingDatabases{err: boom})(context.Background(), tenantid.System); !errors.Is(err, boom) {
		t.Fatalf("lister error = %v, want %v", err, boom)
	}
}

// bootFencer is a write fence no writer contends for.
type bootFencer struct{}

func (bootFencer) Fence(context.Context) (func(), error) { return func() {}, nil }

// bootCatalog is a tenant catalog that records no tenant.
type bootCatalog struct{}

func (bootCatalog) RecordedTenantIDs(context.Context) ([]string, error) { return nil, nil }

// bootNodeUnits is the server's own unit set over an in-memory system store,
// and the store and audit trail path it reaches.
func bootNodeUnits(t *testing.T) (units service.StandaloneUnitProvider, system storage.Storage, trail string) {
	t.Helper()
	system = memory.NewStorage()
	t.Cleanup(func() { _ = system.Close() })
	set := server.NewStandaloneUnits([]string{"default"})
	set.AttachSystem(system, bootFencer{})
	set.AttachCatalog(bootCatalog{})
	trail = filepath.Join(t.TempDir(), "compliance.trail")
	return set.Provider(trail), system, trail
}

// seedBootRestoreBackup writes a standalone backup holding a system unit
// and a compliance trail, as a standalone node's backup does.
func seedBootRestoreBackup(t *testing.T) (backupDir, keyDir string, trail []byte) {
	t.Helper()
	units, system, trailPath := bootNodeUnits(t)
	bootPut(t, system, "restored", "sys")
	trail = []byte("rec-1\n")
	if err := os.WriteFile(trailPath, trail, 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir = t.TempDir()
	keyDir, _ = seedStandaloneBackupFrom(t, backupDir, "boot", units)
	return backupDir, keyDir, trail
}

// TestRestoreStandaloneFromBackup_FailsByPhase: over the server's own unit
// set, a backup store that cannot be opened fails the open phase, and an id
// the store does not hold fails the verify phase; neither imports anything,
// and the backup the store does hold then restores.
func TestRestoreStandaloneFromBackup_FailsByPhase(t *testing.T) {
	ctx := context.Background()
	notADir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir, keyDir, trail := seedBootRestoreBackup(t)
	units, system, trailPath := bootNodeUnits(t)
	for _, tc := range []struct {
		name, phase string
		f           *startFlags
	}{
		{"open", "open-backup-store", &startFlags{backupDir: notADir, restoreBackupID: "boot"}},
		{"verify", "verify", &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "absent"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := restoreStandaloneFromBackup(ctx, tc.f, units, service.RestorePartAll, nil, audit.FailClosed)
			requirePhase(t, err, tc.phase)
			if err := units.CheckRestoreTargets(ctx, []service.BackupUnit{{Kind: service.BackupUnitSystem}}, true); err != nil {
				t.Fatalf("the failed restore wrote to the node: %v", err)
			}
			if _, err := os.Stat(trailPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the failed restore left an audit trail: %v", err)
			}
		})
	}

	f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "boot"}
	if err := restoreStandaloneFromBackup(ctx, f, units, service.RestorePartAll, nil, audit.FailClosed); err != nil {
		t.Fatalf("restoreStandaloneFromBackup: %v", err)
	}
	if got := bootGet(t, system, "restored"); got != "sys" {
		t.Fatalf("restored = %q, want sys", got)
	}
	if got, err := os.ReadFile(trailPath); err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("audit trail = %q, %v; want %q", got, err, trail)
	}
}
