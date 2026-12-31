package main

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// A boot restore whose backup is gone once the trail is in stops before the
// system unit is imported, and takes the trail it imported back.
func TestBootRestore_SystemPartFailureStopsTheBoot(t *testing.T) {
	backupDir, keyDir, _ := seedBootRestoreBackup(t)
	dataDir := t.TempDir()
	trailPath := complianceAuditPath(dataDir)
	prev := bootRestoreFault
	bootRestoreFault = func() error {
		if err := os.RemoveAll(backupDir); err != nil {
			return err
		}
		return os.Mkdir(backupDir, 0o700)
	}
	t.Cleanup(func() { bootRestoreFault = prev })

	f := standaloneStartFlags(dataDir, daemonPorts{}, "")
	f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
	var re *RestoreBackupError
	if err := runStartUntilExit(t, f); !errors.As(err, &re) || re.Phase != "verify" {
		t.Fatalf("boot restore of a vanished backup = %v, want a verify-phase *RestoreBackupError", err)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
	if _, err := os.Stat(trailPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("trail after the failed restore: %v, want it removed", err)
	}
}

func TestComposeStandaloneSystem_RestoreFailure(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	units := server.NewStandaloneUnits(nil)
	injected := errors.New("injected system restore fault")
	ran := false
	local, err := composeStandaloneSystem(database.BackendPebble, "", stg, nil, nil, units, func() error {
		ran = true
		return injected
	})
	if local != nil || !errors.Is(err, injected) || !ran {
		t.Fatalf("composeStandaloneSystem = %v, %v (ran %v); want the restore's fault", local, err, ran)
	}
}
