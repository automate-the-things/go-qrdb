package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// listingDatabases is a database service whose system tenant holds the
// named databases; ListForTenant is the one method the lister calls.
type listingDatabases struct {
	service.DatabaseServicer
	names []string
	err   error
}

func (d listingDatabases) ListForTenant(context.Context) ([]database.DatabaseInfo, error) {
	if d.err != nil {
		return nil, d.err
	}
	out := make([]database.DatabaseInfo, 0, len(d.names))
	for _, n := range d.names {
		out = append(out, database.DatabaseInfo{Name: n})
	}
	return out, nil
}

func sortedNames(names ...string) []string {
	sort.Strings(names)
	return names
}

// TestSystemDatabaseLister_SortsDedupsAndAlwaysHoldsDefault: the system
// unit's database list always names the default database once, sorted.
func TestSystemDatabaseLister_SortsDedupsAndAlwaysHoldsDefault(t *testing.T) {
	list := server.SystemDatabaseLister(listingDatabases{names: []string{"zeta", tenant.DefaultDatabase, "alpha", "zeta"}})
	got, err := list(context.Background(), tenantid.System)
	if err != nil {
		t.Fatal(err)
	}
	if want := sortedNames("alpha", tenant.DefaultDatabase, "zeta"); !reflect.DeepEqual(got, want) {
		t.Fatalf("databases = %v, want %v", got, want)
	}
	boom := errors.New("catalog unavailable")
	if _, err := server.SystemDatabaseLister(listingDatabases{err: boom})(context.Background(), tenantid.System); !errors.Is(err, boom) {
		t.Fatalf("lister error = %v, want %v", err, boom)
	}
}

// TestStandaloneUnits_SourcesWithTenantRegistry: with the tenant registry
// attached, the sources hold the system unit (its live database list) and
// no tenant unit while only the system barrier is registered; a list
// failure fails the sources.
func TestStandaloneUnits_SourcesWithTenantRegistry(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	reg, err := seal.NewBarrierRegistry(logger, newRecodeSourceBarrier(t))
	if err != nil {
		t.Fatal(err)
	}
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	units := server.NewStandaloneUnits([]string{"default"})
	units.AttachSystem(stg, &countingFencer{})
	units.AttachDatabases(server.SystemDatabaseLister(listingDatabases{names: []string{"app"}}))
	units.AttachTenants(reg, server.NewTenantHostRegistry(reg, nil, logger))
	units.BeginBootRestore(nil)
	defer units.EndBootRestore()

	srcs, err := units.Sources(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(srcs) != 1 || srcs[0].Unit.Kind != service.BackupUnitSystem {
		t.Fatalf("sources = %+v, want the system unit alone", srcs)
	}
	if want := sortedNames("app", tenant.DefaultDatabase); !reflect.DeepEqual(srcs[0].Unit.Databases, want) {
		t.Fatalf("system databases = %v, want %v", srcs[0].Unit.Databases, want)
	}

	create := []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "t-restored"}}
	// The restore creates a tenant the node lacks: on a node with no
	// per-tenant store registry the create fails closed, naming it.
	var hostErr *server.TenantHostError
	if _, err := units.Sources(context.Background(), create); !errors.As(err, &hostErr) || hostErr.TenantID != "t-restored" {
		t.Fatalf("sources(create t-restored) = %v, want *server.TenantHostError for t-restored", err)
	}
	if srcs, err := units.Sources(context.Background(), nil); err != nil || len(srcs) != 1 {
		t.Fatalf("sources after a failed create = %d, %v; want the system unit alone", len(srcs), err)
	}

	boom := errors.New("catalog unavailable")
	units.AttachDatabases(func(context.Context, string) ([]string, error) { return nil, boom })
	if _, err := units.Sources(context.Background(), nil); !errors.Is(err, boom) {
		t.Fatalf("sources error = %v, want %v", err, boom)
	}
}

// seedBootRestoreBackup writes a standalone backup holding a system unit
// and a compliance trail, as a standalone node's backup does (#1777).
func seedBootRestoreBackup(t *testing.T) (backupDir, keyDir string, trail []byte) {
	t.Helper()
	srcStore := memory.NewStorage()
	t.Cleanup(func() { _ = srcStore.Close() })
	bootPut(t, srcStore, string(server.SystemDatabasePrefix("default")[0])+"restored", "sys")
	src := server.NewStandaloneUnits([]string{"default"})
	src.AttachSystem(srcStore, &countingFencer{})
	srcTrail := complianceAuditPath(t.TempDir())
	trail = []byte("rec-1\n")
	if err := os.WriteFile(srcTrail, trail, 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir = t.TempDir()
	keyDir, _ = seedStandaloneBackupFrom(t, backupDir, "boot", src.Provider(srcTrail))
	return backupDir, keyDir, trail
}

// TestRunStart_Standalone_BootRestoreServes boots a standalone daemon with
// --restore-backup-id: the trail, the system unit and the tenant units
// import in boot order, then the daemon serves and shuts down cleanly.
func TestRunStart_Standalone_BootRestoreServes(t *testing.T) {
	for _, tc := range []struct {
		name string
		seal qrdbconfig.SealConfig
	}{
		{"no-barrier", qrdbconfig.SealConfig{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backupDir, keyDir, trail := seedBootRestoreBackup(t)
			dataDir := t.TempDir()
			serving := servingHook(t)
			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				f := standaloneStartFlags(dataDir, p, "")
				f.sealConfig = tc.seal
				f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
				return runStartLaunch(t, f, hookFired(serving))
			})
			if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
				t.Fatalf("runStart returned an error after a restored boot: %v", err)
			}
			resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
			got, err := os.ReadFile(complianceAuditPath(dataDir))
			if err != nil || !bytes.HasPrefix(got, trail) {
				t.Fatalf("trail = %q, %v; want the backup's records first", got, err)
			}
		})
	}
}

// TestRunStart_Standalone_BootRestoreWithoutSourceFails: a boot restore
// with no backup store configured stops the boot before serving.
func TestRunStart_Standalone_BootRestoreWithoutSourceFails(t *testing.T) {
	f := standaloneStartFlags(t.TempDir(), daemonPorts{}, "")
	f.restoreBackupID = "boot"
	var src *RestoreBackupSourceRequiredError
	if err := runStartUntilExit(t, f); !errors.As(err, &src) {
		t.Fatalf("runStart = %v, want *RestoreBackupSourceRequiredError", err)
	}
}

// TestRestoreStandaloneFromBackup_FailsByPhase: an unreadable backup
// store fails the open phase, and an id the store does not hold fails
// the verify phase; neither imports anything.
func TestRestoreStandaloneFromBackup_FailsByPhase(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	backupDir, keyDir, _ := seedBootRestoreBackup(t)
	for _, tc := range []struct {
		name, phase string
		f           *startFlags
	}{
		{"open", "open-backup-store", &startFlags{backupDir: notADir, restoreBackupID: "boot"}},
		{"verify", "verify", &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "absent"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := server.NewStandaloneUnits(nil).Provider(complianceAuditPath(t.TempDir()))
			err := restoreStandaloneFromBackup(context.Background(), tc.f, p, service.RestorePartAll, nil, audit.FailClosed)
			var re *RestoreBackupError
			if !errors.As(err, &re) || re.Phase != tc.phase {
				t.Fatalf("restore = %v, want *RestoreBackupError phase %q", err, tc.phase)
			}
		})
	}
}
