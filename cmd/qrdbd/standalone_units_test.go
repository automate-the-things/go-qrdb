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
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

type countingFencer struct{ fences, releases int }

func (c *countingFencer) Fence(context.Context) (func(), error) {
	c.fences++
	return func() { c.releases++ }, nil
}

// TestStandaloneUnits_FenceFollowsAttach: before the data plane is attached
// the fence is refused; after, it is the data plane's.
func TestStandaloneUnits_FenceFollowsAttach(t *testing.T) {
	units := server.NewStandaloneUnits(nil)
	if _, err := units.Fence(context.Background()); err == nil {
		t.Fatal("Fence before the data plane is attached = nil, want it refused")
	}
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	fencer := &countingFencer{}
	units.AttachSystem(stg, fencer)
	release, err := units.Fence(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fencer.fences != 1 || fencer.releases != 0 {
		t.Fatalf("held: fences %d, releases %d; want 1, 0", fencer.fences, fencer.releases)
	}
	release()
	if fencer.fences != 1 || fencer.releases != 1 {
		t.Fatalf("released: fences %d, releases %d; want 1, 1", fencer.fences, fencer.releases)
	}
}

// TestRunStart_Standalone_ServesBackup: a standalone daemon backs up its
// stores and its audit trail over the network and verifies the backup, and
// refuses to restore it into itself while it serves. It holds its data
// directory's lock until it has shut down.
func TestRunStart_Standalone_ServesBackup(t *testing.T) {
	dataDir, keyDir := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(keyDir, "backup.key"), bytes.Repeat([]byte{7}, 32), 0o600); err != nil {
		t.Fatal(err)
	}
	var (
		client *http.Client
		base   string
	)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		client = nil
		f := &startFlags{
			mode:          "standalone",
			dataDir:       dataDir,
			adminPort:     p.admin,
			enableREST:    true,
			storageConfig: qrdbconfig.StorageConfig{Backend: string(database.BackendPebble)},
			databases:     []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}},
			host:          testBindHost,
			backupDir:     t.TempDir(),
			backupKeyDir:  keyDir,
		}
		base = "https://" + net.JoinHostPort(testBindHost, strconv.Itoa(p.admin))
		return runStartLaunch(t, f, func() bool {
			if client == nil {
				c, err := daemonCAClient(dataDir)
				if err != nil {
					return false // the daemon has not written its CA yet
				}
				client = c
			}
			resp, err := client.Get(base + "/health")
			if err != nil {
				return false
			}
			defer func() { _ = resp.Body.Close() }()
			return resp.StatusCode == http.StatusOK
		})
	})
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
			t.Errorf("runStart returned an error after a clean shutdown: %v", err)
		}
		daemonReturned(t, done)
		resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
	}
	defer stop()

	if _, err := lockDataDir(dataDir); !errors.Is(err, errDataDirInUse) {
		t.Errorf("lockDataDir while the daemon serves = %v, want %v", err, errDataDirInUse)
	}

	post := func(path, body string) (int, []byte) {
		t.Helper()
		resp, err := client.Post(base+path, "application/json", bytes.NewBufferString(body))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, got
	}
	status, body := post("/v1/backups", `{"destination":"standalone","key_ref":"backup.key"}`)
	var info struct {
		ID         string `json:"id"`
		ShardCount int    `json:"shard_count"`
	}
	if err := json.Unmarshal(body, &info); err != nil || status >= 300 || info.ID == "" || info.ShardCount == 0 {
		t.Fatalf("create backup = %d %s (%v), want a backup that holds the node's stores", status, body, err)
	}
	status, body = post("/v1/backups/"+info.ID+"/verify", "")
	var verified struct {
		Valid bool `json:"valid"`
	}
	if err := json.Unmarshal(body, &verified); err != nil || status != http.StatusOK || !verified.Valid {
		t.Fatalf("verify backup = %d %s (%v), want it valid", status, body, err)
	}
	if status, body = post("/v1/backups/restore", fmt.Sprintf(`{"backup_id":%q}`, info.ID)); status != http.StatusConflict {
		t.Fatalf("restore into the serving node = %d %s, want %d", status, body, http.StatusConflict)
	}

	stop()
	release, err := lockDataDir(dataDir)
	if err != nil {
		t.Fatalf("lockDataDir after the daemon stopped: %v", err)
	}
	release()
}

// TestRunStart_Standalone_LocksDataDir: a start on a data directory another
// process holds is refused before it writes the audit trail or a store, and a
// start that fails releases the directory.
func TestRunStart_Standalone_LocksDataDir(t *testing.T) {
	dir := t.TempDir()
	release, err := lockDataDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := runStartUntilExit(t, standaloneStartFlags(dir, daemonPorts{}, "")); !errors.Is(err, errDataDirInUse) {
		t.Fatalf("runStart on a held data directory = %v, want %v", err, errDataDirInUse)
	}
	if _, err := os.Stat(complianceAuditPath(dir)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the refused start touched the audit trail: stat = %v", err)
	}
	if held := nodeStoreRootsHeld(t, dir); len(held) != 0 {
		t.Errorf("the refused start opened node stores %v", held)
	}
	release()

	// A directory in the trail file's place fails the start after the lock.
	if err := os.Mkdir(complianceAuditPath(dir), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := runStartUntilExit(t, standaloneStartFlags(dir, daemonPorts{}, "")); err == nil || errors.Is(err, errDataDirInUse) {
		t.Fatalf("runStart with an unusable audit trail = %v, want the trail's error", err)
	}
	if release, err = lockDataDir(dir); err != nil {
		t.Fatalf("lockDataDir after a failed start: %v", err)
	}
	release()
}

// TestStandaloneUnits_BootRestorePreflightRefusesNonEmptyData: a data dir
// holding a system store or a tenant data root refuses the boot restore with
// RestoreTargetNotEmptyError naming the path before the audit phase imports
// anything (the empty trail stays empty), and the restore runs once the dir
// is clean.
func TestStandaloneUnits_BootRestorePreflightRefusesNonEmptyData(t *testing.T) {
	backupDir, keyDir, trail := seedBootRestoreBackup(t)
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
			err := bootRestoreAudit(ctx, f, audit.FailClosed)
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
			if err := bootRestoreAudit(ctx, f, audit.FailClosed); err != nil {
				t.Fatalf("retry on the cleaned data dir: %v", err)
			}
			if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || !bytes.Equal(got, trail) {
				t.Fatalf("trail after the retry = %q, %v; want %q", got, err, trail)
			}
		})
	}
}
