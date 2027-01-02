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
	"errors"
	"io/fs"
	"os"
	"syscall"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A standalone boot restore that fails once its audit phase has imported the
// trail takes that trail back, so the same command run again restores the
// node (#1777). The trail is put back as it was: removed when it was absent,
// an empty file when it was one, and without the backup's rotated files.
func TestBootRestore_FailureAfterAuditPhaseIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		existing bool
		rotated  string
	}{
		{"trail-absent", false, ""},
		{"trail-empty", true, ""},
		{"trail-absent-backup-rotated", false, "old-1\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backupDir, keyDir, trail := seedBootRestoreBackup(t, []byte(tc.rotated)...)
			dataDir := t.TempDir()
			trailPath := complianceAuditPath(dataDir)
			rotatedPath := rotatedTrail(trailPath)
			wantRotated := func(when, want string) {
				t.Helper()
				got, err := os.ReadFile(rotatedPath)
				if want == "" && errors.Is(err, fs.ErrNotExist) {
					return
				}
				if err != nil || string(got) != want {
					t.Errorf("rotated trail file %s = %q, %v; want %q", when, got, err, want)
				}
			}
			if tc.existing {
				if err := os.WriteFile(trailPath, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}

			injected := errors.New("injected boot restore fault")
			prevFault, prevDone := bootRestoreFault, bootRestoreDone
			t.Cleanup(func() { bootRestoreFault, bootRestoreDone = prevFault, prevDone })
			bootRestoreFault = func() error {
				if got, err := os.ReadFile(trailPath); err != nil || !bytes.HasPrefix(got, trail) {
					t.Errorf("trail at the fault = %q, %v; want the backup's records imported", got, err)
				}
				wantRotated("at the fault", tc.rotated)
				return injected
			}
			f := standaloneStartFlags(dataDir, daemonPorts{}, "")
			f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
			if err := runStartUntilExit(t, f); !errors.Is(err, injected) {
				t.Fatalf("first boot = %v, want the injected fault", err)
			}
			got, err := os.ReadFile(trailPath)
			switch {
			case tc.existing && (err != nil || len(got) != 0):
				t.Fatalf("trail after the failed restore = %q, %v; want the empty file it was", got, err)
			case !tc.existing && !errors.Is(err, fs.ErrNotExist):
				t.Fatalf("trail after the failed restore = %q, %v; want it removed", got, err)
			}
			wantRotated("after the failed restore", "")
			bootRestoreFault = prevFault

			restored := make(chan struct{}, 1)
			bootRestoreDone = func() { restored <- struct{}{} }
			complete := false
			serving := servingHook(t)
			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				f := standaloneStartFlags(dataDir, p, "")
				f.backupDir, f.backupKeyDir = backupDir, keyDir
				// An attempt that restored the node and then lost a port is
				// started again without the restore, as an operator would.
				select {
				case <-restored:
					complete = true
				default:
				}
				if !complete {
					f.restoreBackupID = "boot"
				}
				return runStartLaunch(t, f, hookFired(serving))
			})
			if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
				t.Fatalf("retried boot restore = %v, want a node that serves and stops cleanly", err)
			}
			daemonReturned(t, done)
			resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
			if got, err := os.ReadFile(trailPath); err != nil || !bytes.HasPrefix(got, trail) {
				t.Fatalf("trail after the retry = %q, %v; want the backup's records first", got, err)
			}
			wantRotated("after the retry", tc.rotated)
			stg, err := lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = stg.Close() }()
			if v := bootGet(t, stg, "restored"); v != "sys" {
				t.Fatalf("restored system record = %q, want %q", v, "sys")
			}
		})
	}
}

// A trail that held records before the boot restore refuses it, and the
// failed boot leaves that trail exactly as it was.
func TestBootRestore_PreexistingTrailIsRefusedAndKept(t *testing.T) {
	backupDir, keyDir, _ := seedBootRestoreBackup(t)
	dataDir := t.TempDir()
	trailPath := complianceAuditPath(dataDir)
	own := []byte("own-1\n")
	if err := os.WriteFile(trailPath, own, 0o600); err != nil {
		t.Fatal(err)
	}
	f := standaloneStartFlags(dataDir, daemonPorts{}, "")
	f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := runStartUntilExit(t, f); !errors.As(err, &notEmpty) {
		t.Fatalf("boot restore over a written trail = %v, want *RestoreTargetNotEmptyError", err)
	}
	if got, err := os.ReadFile(trailPath); err != nil || !bytes.Equal(got, own) {
		t.Fatalf("trail after the refused restore = %q, %v; want %q untouched", got, err, own)
	}
}
