//go:build qrdb_sql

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

package driver

// result implements the database/sql driver.Result interface.
//
// For embedded connections both values come from the engine's OkResult and
// are exact. For network connections the wire protocol conveys neither, so
// unsupported is set and both accessors report that rather than returning a
// fabricated zero — a silent zero would read as "nothing was inserted", which
// is indistinguishable from a real result and worse than an error.
type result struct {
	lastInsertID int64
	rowsAffected int64
	unsupported  bool
}

// LastInsertId returns the auto-increment value the engine generated for an
// INSERT, or 0 when the statement generated none.
func (r *result) LastInsertId() (int64, error) {
	if r.unsupported {
		return 0, &ResultMetadataUnsupportedError{Field: "LastInsertId"}
	}
	return r.lastInsertID, nil
}

// RowsAffected returns the number of rows affected by an INSERT, UPDATE,
// or DELETE statement.
func (r *result) RowsAffected() (int64, error) {
	if r.unsupported {
		return 0, &ResultMetadataUnsupportedError{Field: "RowsAffected"}
	}
	return r.rowsAffected, nil
}
