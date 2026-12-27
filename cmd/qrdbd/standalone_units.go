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

	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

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
