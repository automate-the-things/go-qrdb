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

package engine

// UnsupportedSyntaxError is returned when a PostgreSQL syntax feature has
// no equivalent translation in go-mysql-server.
type UnsupportedSyntaxError struct {
	Feature string
}

// Error returns a human-readable description of the unsupported feature.
func (e *UnsupportedSyntaxError) Error() string {
	return "sql/engine: unsupported PostgreSQL syntax: " + e.Feature
}

// UnsupportedColumnTypeError is returned when a PostgreSQL column type in a
// CREATE TABLE or ALTER TABLE column definition has no go-mysql-server
// counterpart that preserves its meaning. It names the type as written so
// the client sees which declaration was refused, rather than receiving a
// column silently typed as something else -- a translation that runs but is
// wrong is worse than one that is cleanly rejected.
type UnsupportedColumnTypeError struct {
	Type string
}

// Error returns a human-readable description of the unsupported type.
func (e *UnsupportedColumnTypeError) Error() string {
	return "sql/engine: unsupported PostgreSQL column type: " + e.Type
}
