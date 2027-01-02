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
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// errBootRestoreSealed is the cause of a standalone boot restore refused
// because the node is sealed at boot: the data plane it restores into opens
// only after unseal, and no listener that could unseal the node opens before
// the restore is complete.
var errBootRestoreSealed = errors.New("the node is sealed at boot, and a standalone node restores only without a seal")

// complianceAuditPath is the compliance audit trail file of a node whose data
// directory is dataDir: the one openComplianceAudit writes and a standalone
// backup captures.
func complianceAuditPath(dataDir string) string {
	return filepath.Join(dataDir, complianceAuditFile)
}

// bootRestoreStoreDirs are the --data-dir entries a node's data units live
// in: every local store directory lifecycle writes (each local backend's
// standalone system store, the objstore backend's Pebble state and object
// cache, the vector store and the tenants' home stores --
// lifecycle.LocalStorageDirs, so the list follows the stores) and the tenant
// data roots under the node's data dir (database binding roots). A tenant on
// a volume-pool root outside the data dir is registered in the system
// store's catalog, so the system store's presence covers it.
var bootRestoreStoreDirs = append(lifecycle.LocalStorageDirs(), "tenants")

// checkBootRestoreTarget is the boot restore's emptiness preflight over
// every data unit, run before the audit phase imports anything: the units'
// own CheckRestoreTargets need the stores open, which they are only after
// unseal, so without it a non-empty data unit would be refused only after
// the trail was written. A data dir holding a system store or a tenant data
// root refuses with service.RestoreTargetNotEmptyError naming the path. An
// entry that is there but cannot be listed refuses with *DataDirError; that
// includes a symbolic link whose target is missing, such as a store on a
// volume that is not mounted. Only an entry that does not exist is empty.
func checkBootRestoreTarget(dataDir string) error {
	for _, name := range bootRestoreStoreDirs {
		p := filepath.Join(dataDir, name)
		if _, err := os.Lstat(p); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return &DataDirError{Path: p, Err: err}
		}
		entries, err := os.ReadDir(p)
		if err != nil {
			return &DataDirError{Path: p, Err: err}
		}
		if len(entries) > 0 {
			return &service.RestoreTargetNotEmptyError{Unit: p}
		}
	}
	return nil
}

// bootRestoreAudit is the first part of a standalone boot restore: it refuses
// a data directory that holds data, then imports the backup's audit trail,
// before the node opens its own on it. The stores are not open yet, so the
// units have none attached. The restore's own events have no trail to go to;
// the system part, which verifies the backup again, records them.
func bootRestoreAudit(ctx context.Context, f *startFlags, auditPolicy audit.FailurePolicy) error {
	if err := checkBootRestoreTarget(f.dataDir); err != nil {
		return err
	}
	// No store is open yet, so there is only the fence to attach: a unit
	// other than the trail finds no store and is refused.
	units := server.NewStandaloneUnits(nil)
	units.AttachSystem(nil, bootRestoreTarget{})
	return restoreStandaloneFromBackup(ctx, f, units.Provider(complianceAuditPath(f.dataDir)), service.RestorePartAudit, nil, auditPolicy)
}

// bootRestoreSystem imports the backup's system unit into stg, the node's
// empty system store, before an engine is built over it.
func bootRestoreSystem(ctx context.Context, f *startFlags, stg storage.Storage, complianceAudit audit.AuditLogger, auditPolicy audit.FailurePolicy) error {
	units := server.NewStandaloneUnits(nil)
	units.AttachSystem(stg, bootRestoreTarget{})
	units.AttachCatalog(bootRestoreTarget{})
	return restoreStandaloneFromBackup(ctx, f, units.Provider(complianceAuditPath(f.dataDir)), service.RestorePartSystem, complianceAudit, auditPolicy)
}

// bootRestoreTarget is the fence and the tenant catalog of a node that is
// being restored at boot. Nothing else writes its store yet, and the store is
// proven empty before the import, so it records no tenant.
type bootRestoreTarget struct{}

// Fence holds nothing: the restore is the store's only writer.
func (bootRestoreTarget) Fence(context.Context) (release func(), err error) {
	return func() {}, nil
}

// RecordedTenantIDs is empty: the store holds no record.
func (bootRestoreTarget) RecordedTenantIDs(context.Context) ([]string, error) { return nil, nil }
