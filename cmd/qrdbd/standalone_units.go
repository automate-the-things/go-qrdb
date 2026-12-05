package main

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// complianceAuditPath is the node's compliance trail file below dataDir.
func complianceAuditPath(dataDir string) string {
	return filepath.Join(dataDir, complianceAuditFile)
}

// bootRestoreStoreDirs are the --data-dir entries a node's data units live
// in: every local store directory lifecycle writes (each local backend's
// standalone system store, the objstore backend's Pebble state and object
// cache, and the vector store -- lifecycle.LocalStorageDirs, so the list
// follows the stores) and the tenant data roots under the node's data dir
// (database binding roots). A tenant on a volume-pool root outside the data
// dir is registered in the system store's catalog, so the system store's
// presence covers it.
var bootRestoreStoreDirs = append(lifecycle.LocalStorageDirs(), "tenants")

// checkBootRestoreTarget is the boot restore's emptiness preflight over
// every data unit, run before the audit phase imports anything: the units'
// own CheckRestoreTargets need the stores open, which they are only after
// unseal, so without it a non-empty data unit would be refused only after
// the trail was written. A data dir holding a system store or a tenant data
// root refuses with service.RestoreTargetNotEmptyError naming the path.
func checkBootRestoreTarget(dataDir string) error {
	for _, name := range bootRestoreStoreDirs {
		p := filepath.Join(dataDir, name)
		entries, err := os.ReadDir(p)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return &DataDirError{Path: p, Err: err}
		}
		if len(entries) > 0 {
			return &service.RestoreTargetNotEmptyError{Unit: p}
		}
	}
	return nil
}

// bootRestoreAudit is a standalone boot restore's first phase: the
// boot-wide emptiness preflight over every data unit, then the compliance
// trail's import, so a refused target leaves the trail untouched.
func bootRestoreAudit(ctx context.Context, f *startFlags, units *server.StandaloneUnits, policy audit.FailurePolicy) error {
	if err := checkBootRestoreTarget(f.dataDir); err != nil {
		return err
	}
	return restoreStandaloneFromBackup(ctx, f, units.Provider(complianceAuditPath(f.dataDir)),
		service.RestorePartAudit, nil, policy)
}
