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
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A standalone boot restore that fails once its audit phase has imported the
// trail and the node has opened it takes that
// trail back, so the same command run again restores the node (#1777). The
// trail is put back as it was: removed when it was absent, emptied when it
// was an empty file.
func TestBootRestore_FailureAfterAuditPhaseIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		existing bool
	}{
		{"trail-absent", false},
		{"trail-empty", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backupDir, keyDir, trail := seedBootRestoreBackup(t)
			dataDir := t.TempDir()
			trailPath := complianceAuditPath(dataDir)
			if tc.existing {
				if err := os.WriteFile(trailPath, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}

			injected := errors.New("injected boot restore fault")
			prev := bootRestoreFault
			bootRestoreFault = func() error {
				if got, err := os.ReadFile(trailPath); err != nil || !bytes.HasPrefix(got, trail) {
					t.Errorf("trail at the fault = %q, %v; want the backup's records imported", got, err)
				}
				return injected
			}
			t.Cleanup(func() { bootRestoreFault = prev })
			f := standaloneStartFlags(dataDir, daemonPorts{}, "")
			f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
			if err := runStartUntilExit(t, f); !errors.Is(err, injected) {
				t.Fatalf("first boot = %v, want the injected fault", err)
			}
			resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
			got, err := os.ReadFile(trailPath)
			switch {
			case tc.existing && (err != nil || len(got) != 0):
				t.Fatalf("trail after the failed restore = %q, %v; want the empty file it was", got, err)
			case !tc.existing && !errors.Is(err, fs.ErrNotExist):
				t.Fatalf("trail after the failed restore = %q, %v; want it removed", got, err)
			}
			bootRestoreFault = prev

			serving := servingHook(t)
			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				f := standaloneStartFlags(dataDir, p, "")
				f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
				return runStartLaunch(t, f, hookFired(serving))
			})
			if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
				t.Fatalf("retried boot restore = %v, want a node that serves and stops cleanly", err)
			}
			resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
			if got, err := os.ReadFile(trailPath); err != nil || !bytes.HasPrefix(got, trail) {
				t.Fatalf("trail after the retry = %q, %v; want the backup's records first", got, err)
			}
			stg, err := lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = stg.Close() }()
			if v := bootGet(t, stg, string(server.SystemDatabasePrefix("default")[0])+"restored"); v != "sys" {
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
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
	if got, err := os.ReadFile(trailPath); err != nil || !bytes.Equal(got, own) {
		t.Fatalf("trail after the refused restore = %q, %v; want %q untouched", got, err, own)
	}
}
