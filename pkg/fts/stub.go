//go:build !qrdb_fts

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

// Package fts provides full-text search for QRDB entities.
// This file is the no-op stub compiled when the qrdb_fts build tag
// is not set. All operations return empty results or nil errors.
package fts

// Available reports whether FTS is compiled into this build.
func Available() bool {
	return false
}
