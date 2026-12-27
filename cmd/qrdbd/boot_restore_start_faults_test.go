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
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// A boot restore whose backup is gone once the trail is in stops before the
// system unit is imported, and takes the trail it imported back.
func TestBootRestore_SystemPartFailureStopsTheBoot(t *testing.T) {
	backupDir, keyDir, _ := seedBootRestoreBackup(t)
	dataDir := t.TempDir()
	prev := bootRestoreFault
	t.Cleanup(func() { bootRestoreFault = prev })
	bootRestoreFault = func() error {
		if err := os.RemoveAll(backupDir); err != nil {
			return err
		}
		return os.Mkdir(backupDir, 0o700)
	}

	f := standaloneStartFlags(dataDir, daemonPorts{}, "")
	f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
	requirePhase(t, runStartUntilExit(t, f), "verify")
	if _, err := os.Stat(complianceAuditPath(dataDir)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("trail after the failed restore: %v, want it removed", err)
	}

	// The system store was opened, so its directory is there: a retry is
	// refused with its path instead of importing over what it may hold.
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := runStartUntilExit(t, f); !errors.As(err, &notEmpty) || notEmpty.Unit != filepath.Join(dataDir, "pebble") {
		t.Fatalf("retry over the opened store = %v, want *service.RestoreTargetNotEmptyError naming it", err)
	}
}

// A system part that cannot be restored builds no engine over the store and
// attaches nothing to the backup units.
func TestComposeStandaloneSystem_RestoreFailure(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	units := server.NewStandaloneUnits(nil)
	injected := errors.New("injected system restore fault")
	ran := false
	local, err := composeStandaloneSystem(database.BackendPebble, stg, nil, nil, units, func() error {
		ran = true
		return injected
	})
	if local != nil || !errors.Is(err, injected) || !ran {
		t.Fatalf("composeStandaloneSystem = %v, %v (ran %v); want the restore's fault", local, err, ran)
	}
	if _, err := units.Fence(t.Context()); err == nil {
		t.Fatal("the units hold a system store after the failed restore")
	}
}
