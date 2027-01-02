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
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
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

// rotatedTrail is a rotated file of the trail at path, of a day the trail's
// retention keeps.
func rotatedTrail(path string) string {
	ext := filepath.Ext(path)
	return strings.TrimSuffix(path, ext) + "-2999-12-31" + ext
}

// seedBootRestoreBackup writes a standalone backup holding a system unit
// and a compliance trail, as a standalone node's backup does. A non-empty
// rotated is the content of a rotated file of that trail.
func seedBootRestoreBackup(t *testing.T, rotated ...byte) (backupDir, keyDir string, trail []byte) {
	t.Helper()
	units, system, trailPath := bootNodeUnits(t)
	bootPut(t, system, "restored", "sys")
	if len(rotated) > 0 {
		if err := os.WriteFile(rotatedTrail(trailPath), rotated, 0o600); err != nil {
			t.Fatal(err)
		}
	}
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

// restDaemon is a serving standalone daemon and the client that reaches it.
type restDaemon struct {
	t       *testing.T
	dataDir string
	base    string
	client  *http.Client
	done    <-chan error
	stopped bool
}

// startRESTDaemon starts a standalone daemon on a fresh data directory, with
// what set puts on its flags, and returns once it serves.
func startRESTDaemon(t *testing.T, set func(f *startFlags)) *restDaemon {
	t.Helper()
	d := &restDaemon{t: t}
	serving := servingHook(t)
	d.done = startDaemon(t, func(p daemonPorts) daemonLaunch {
		// Fresh per attempt: one that lost a port may have restored its own.
		d.dataDir = t.TempDir()
		d.base = "https://" + net.JoinHostPort(testBindHost, strconv.Itoa(p.admin))
		f := standaloneStartFlags(d.dataDir, p, "")
		set(f)
		return runStartLaunch(t, f, hookFired(serving))
	})
	t.Cleanup(d.stop)
	client, err := daemonCAClient(d.dataDir)
	if err != nil {
		t.Fatal(err)
	}
	d.client = client
	return d
}

// stop ends the daemon and waits for it; a second call does nothing.
func (d *restDaemon) stop() {
	d.t.Helper()
	if d.stopped {
		return
	}
	d.stopped = true
	if err := signalUntilReturn(d.t, d.done, syscall.SIGTERM); err != nil {
		d.t.Errorf("runStart returned an error after a clean shutdown: %v", err)
	}
	daemonReturned(d.t, d.done)
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}

// do sends one request and returns its status and body.
func (d *restDaemon) do(method, path, body string) (int, string) {
	d.t.Helper()
	req, err := http.NewRequest(method, d.base+path, strings.NewReader(body))
	if err != nil {
		d.t.Fatal(err)
	}
	resp, err := d.client.Do(req)
	if err != nil {
		d.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		d.t.Fatal(err)
	}
	return resp.StatusCode, string(got)
}

// TestRunStart_Standalone_BootRestoreServes: the backup one standalone daemon
// takes of itself restores at boot onto a fresh one, which then serves the
// data and takes writes. Its audit trail holds the first node's records, then
// its own. Started again without the restore, a node keeps what it restored;
// started again with it, the restore is refused.
func TestRunStart_Standalone_BootRestoreServes(t *testing.T) {
	backupDir, keyDir := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(keyDir, "backup.key"), bytes.Repeat([]byte{7}, 32), 0o600); err != nil {
		t.Fatal(err)
	}
	src := startRESTDaemon(t, func(f *startFlags) { f.backupDir, f.backupKeyDir = backupDir, keyDir })
	if status, body := src.do(http.MethodPut, "/kv/carried", "from the first node"); status >= 300 {
		t.Fatalf("PUT /kv/carried = %d %s", status, body)
	}
	status, body := src.do(http.MethodPost, "/v1/backups", `{"destination":"standalone","key_ref":"backup.key"}`)
	var info struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(body), &info); err != nil || status >= 300 || info.ID == "" {
		t.Fatalf("create backup = %d %s (%v)", status, body, err)
	}
	if status, body := src.do(http.MethodPut, "/kv/later", "after the backup"); status >= 300 {
		t.Fatalf("PUT /kv/later = %d %s", status, body)
	}
	src.stop()
	srcTrail, err := os.ReadFile(complianceAuditPath(src.dataDir))
	if err != nil {
		t.Fatal(err)
	}
	first, _, found := bytes.Cut(srcTrail, []byte("\n"))
	if !found {
		t.Fatalf("the first node's trail = %q, want at least one record", srcTrail)
	}

	dst := startRESTDaemon(t, func(f *startFlags) {
		f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, info.ID
	})
	if status, body := dst.do(http.MethodGet, "/kv/carried", ""); status != http.StatusOK || body != "from the first node" {
		t.Fatalf("GET /kv/carried on the restored node = %d %q, want the backed-up value", status, body)
	}
	if status, body := dst.do(http.MethodGet, "/kv/later", ""); status != http.StatusNotFound {
		t.Fatalf("GET /kv/later on the restored node = %d %q, want %d: it was written after the backup", status, body, http.StatusNotFound)
	}
	if status, body := dst.do(http.MethodPut, "/kv/own", "x"); status >= 300 {
		t.Fatalf("PUT on the restored node = %d %s", status, body)
	}
	dst.stop()
	dstTrail, err := os.ReadFile(complianceAuditPath(dst.dataDir))
	if err != nil || !bytes.HasPrefix(dstTrail, append(first, '\n')) {
		t.Fatalf("restored trail = %q, %v; want the first node's records first", dstTrail, err)
	}

	again := standaloneStartFlags(dst.dataDir, daemonPorts{}, "")
	again.backupDir, again.backupKeyDir, again.restoreBackupID = backupDir, keyDir, info.ID
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := runStartUntilExit(t, again); !errors.As(err, &notEmpty) {
		t.Fatalf("second restore into the node = %v, want *service.RestoreTargetNotEmptyError", err)
	}
	if got, err := os.ReadFile(complianceAuditPath(dst.dataDir)); err != nil || !bytes.Equal(got, dstTrail) {
		t.Fatalf("the refused restore changed the trail: %v", err)
	}
}

// TestRunStart_Standalone_BootRestoreWithoutSourceFails: a boot restore with
// no backup store configured stops the boot before serving, and leaves no
// trail behind.
func TestRunStart_Standalone_BootRestoreWithoutSourceFails(t *testing.T) {
	dataDir := t.TempDir()
	f := standaloneStartFlags(dataDir, daemonPorts{}, "")
	f.restoreBackupID = "boot"
	var src *RestoreBackupSourceRequiredError
	if err := runStartUntilExit(t, f); !errors.As(err, &src) {
		t.Fatalf("runStart = %v, want *RestoreBackupSourceRequiredError", err)
	}
	if _, err := os.Stat(complianceAuditPath(dataDir)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("trail after the failed restore: %v, want none", err)
	}
}

// TestRunStart_Standalone_BootRestoreOnSealedNodeRefused: a node that is
// sealed at boot refuses the restore. Without the refusal it would open the
// sealed window, a listener, and wait there for an operator. The trail the
// audit phase imported is taken back and no store is made, so the restore
// runs once the node is started without a seal.
func TestRunStart_Standalone_BootRestoreOnSealedNodeRefused(t *testing.T) {
	backupDir, keyDir, _ := seedBootRestoreBackup(t)
	dataDir := t.TempDir()
	f := sealedStartFlags(dataDir, daemonPorts{})
	f.mode = capabilities.ModeStandalone
	f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
	err := runStartUntilExit(t, f)
	requirePhase(t, err, "unseal")
	if !errors.Is(err, errBootRestoreSealed) {
		t.Fatalf("runStart = %v, want %v", err, errBootRestoreSealed)
	}
	if _, err := os.Stat(complianceAuditPath(dataDir)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("trail after the refused restore: %v, want none", err)
	}
	if err := checkBootRestoreTarget(dataDir); err != nil {
		t.Fatalf("the refused restore left data behind: %v", err)
	}
}
