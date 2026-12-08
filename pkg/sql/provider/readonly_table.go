//go:build qrdb_sql

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	sqle "github.com/dolthub/go-mysql-server/sql"
)

// readOnlyTable wraps a sql.Table so that only the base read-oriented
// surface (Name, String, Schema, Collation, Partitions, PartitionRows) is
// reachable through it. The embedded field's static type is the sql.Table
// interface, not the wrapped concrete type, so Go's embedding rules do not
// promote any method outside that interface: a type assertion against
// sql.InsertableTable, sql.UpdatableTable, sql.DeletableTable, or
// sql.ReplaceableTable performed by go-mysql-server's analyzer against a
// *readOnlyTable always fails, regardless of what the wrapped concrete
// table implements. This is a structural guarantee enforced by the Go type
// system — not a runtime permission check — so a DML statement (INSERT/
// UPDATE/DELETE/REPLACE) cannot reach a write path through this table even
// if a caller's permission grant were ever misconfigured to allow it.
//
// Index acceleration (sql.IndexedTable, a non-nil IndexedAccess) is
// intentionally not passed through; only index metadata is, for SHOW INDEX.
// The ad-hoc SQL query surface this
// wrapper protects is a debugging/inspection convenience, not a
// high-throughput path, so trading index push-down for a smaller,
// easier-to-audit read-only boundary is the right default.
type readOnlyTable struct {
	sqle.Table
}

// Compile-time interface assertions: readOnlyTable satisfies sql.Table and
// sql.IndexAddressable, whose GetIndexes reads the wrapped table's index
// metadata so SHOW INDEX lists the PRIMARY key and secondary indexes; it
// has no write, DDL or index-building capability.
var (
	_ sqle.Table            = (*readOnlyTable)(nil)
	_ sqle.IndexAddressable = (*readOnlyTable)(nil)
)

// GetIndexes returns the wrapped table's indexes, so SHOW INDEX through the
// read-only surface names the same indexes the writable surface does. A
// wrapped table without indexes returns none.
func (t *readOnlyTable) GetIndexes(ctx *sqle.Context) ([]sqle.Index, error) {
	ia, ok := t.Table.(sqle.IndexAddressable)
	if !ok {
		return nil, nil
	}
	return ia.GetIndexes(ctx)
}

// IndexedAccess returns nil, which go-mysql-server reads as "this index
// cannot serve the lookup": the read-only surface lists indexes but keeps
// index push-down off (see the type comment), so every read is a full scan
// filtered by the analyzer, and no wrapped concrete table is handed out.
func (t *readOnlyTable) IndexedAccess(*sqle.Context, sqle.IndexLookup) sqle.IndexedTable {
	return nil
}

// PreciseMatch reports false: no indexed access substitutes for a filter.
func (t *readOnlyTable) PreciseMatch() bool { return false }

// newReadOnlyTable wraps t so that write-capability interfaces implemented
// by the underlying concrete table are not reachable through the returned
// value. Returns nil when t is nil.
func newReadOnlyTable(t sqle.Table) sqle.Table {
	if t == nil {
		return nil
	}
	return &readOnlyTable{Table: t}
}
