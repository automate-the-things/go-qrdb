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
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
)

// checkBackupRepository refuses a boot that names two backup repositories:
// the --backup-dir file repository and a backup.destination provider.
func checkBackupRepository(f *startFlags) error {
	if f.backupDir != "" && f.Backup.Destination != nil {
		return &BackupDestinationConflictError{}
	}
	return nil
}

// openBackupStore opens the store the backup repository lives on: the
// backup.destination go-objstore provider, or the --backup-dir file
// repository. Neither set returns (nil, nil): the node keeps backups in
// memory only, and an offline restore has no source. It never falls back to
// memory when the named repository fails to open. The caller closes the
// returned store.
func openBackupStore(f *startFlags) (storage.Storage, error) {
	if err := checkBackupRepository(f); err != nil {
		return nil, err
	}
	switch {
	case f.Backup.Destination != nil:
		engine, err := lifecycle.OpenBackupDestination(*f.Backup.Destination)
		if err != nil {
			return nil, err
		}
		return engine, nil
	case f.backupDir != "":
		return file.New(f.backupDir)
	default:
		return nil, nil
	}
}
