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
	// The pure-Go SQLite engine; it registers the database/sql driver
	// DriverName wraps.
	_ "modernc.org/sqlite"
)

// DriverName is the database/sql driver this package registers: the
// modernc.org/sqlite driver, whose connections pass each SQL statement's
// context to the backend calls of their qrdb VFS files (see stmtctx.go).
// A database opened through modernc's own driver name works, but its
// backend calls run under context.Background and cannot be cancelled.
const DriverName = "qrdb-sqlite"
