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

// Package moderncvfs is the tier 1 binding of the SQLite VFS design
// (docs/sqlite-vfs/architecture.md) on modernc.org/sqlite: a pure-Go SQLite
// engine, no CGo. It registers the VFS "qrdb" over the page store in
// package sqlitevfs, so a Go application opens file:app.db?vfs=qrdb through
// database/sql.
package moderncvfs
