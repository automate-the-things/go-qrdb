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

package moderncvfs

import (
	"errors"

	sqlite3 "modernc.org/sqlite/lib"

	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// resultCode is the one error-mapping table of the binding: it turns a page
// store error into the SQLite result code a VFS method returns.
//
//	sqlitevfs.ErrBusy            -> SQLITE_BUSY
//	sqlitevfs.ErrSnapshotChanged -> SQLITE_BUSY_SNAPSHOT
//	sqlitevfs.ErrFull            -> SQLITE_FULL
//	anything else                -> fallback, the SQLITE_IOERR_* code of
//	                                the call (SQLITE_ERROR for
//	                                COMMIT_ATOMIC_WRITE, which must not
//	                                answer an IOERR code)
func resultCode(err error, fallback int32) int32 {
	switch {
	case err == nil:
		return sqlite3.SQLITE_OK
	case errors.Is(err, sqlitevfs.ErrBusy):
		return sqlite3.SQLITE_BUSY
	case errors.Is(err, sqlitevfs.ErrSnapshotChanged):
		return sqlite3.SQLITE_BUSY_SNAPSHOT
	case errors.Is(err, sqlitevfs.ErrFull):
		return sqlite3.SQLITE_FULL
	default:
		return fallback
	}
}
