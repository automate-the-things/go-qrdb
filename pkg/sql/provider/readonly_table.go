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
	"github.com/dolthub/go-mysql-server/sql/types"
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
// The wrapper is index-addressable (sql.IndexAddressable): GetIndexes lists
// the wrapped table's indexes, so SHOW INDEX names PRIMARY and the secondary
// indexes, and IndexedAccess hands the analyzer's chosen index lookup to the
// wrapped table and wraps what it returns in a readOnlyIndexedTable. That
// wrapper is built the same way, its embedded field typed as the
// sql.IndexedTable interface, so the indexed table go-mysql-server scans is
// as write- and DDL-free as this one: a primary-key or secondary-index
// WHERE is served by the index, never by a concrete writable table.
type readOnlyTable struct {
	sqle.Table
}

// Compile-time interface assertions: readOnlyTable satisfies sql.Table and
// sql.IndexAddressable, readOnlyIndexedTable sql.IndexedTable; neither has
// any write, DDL or index-building capability.
var (
	_ sqle.Table            = (*readOnlyTable)(nil)
	_ sqle.IndexAddressable = (*readOnlyTable)(nil)
	_ sqle.IndexedTable     = (*readOnlyIndexedTable)(nil)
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

// IndexedAccess asks the wrapped table for an indexed access serving lookup
// and returns it wrapped read-only, so a primary-key or secondary-index
// WHERE through the read-only surface scans the index the analyzer chose.
// An index with a column whose SQL equality spans several physical keys is
// not probed: the lookup is answered by a scan of every partition, which the
// WHERE filter kept above it (PreciseMatch) narrows. A DOUBLE is one such
// column: the key codec orders floats by their bits, so -0 and 0, equal in
// SQL, have distinct keys, and a probe for 0 would miss a stored -0; a
// string under a case- or accent-insensitive collation is another. Only a
// lookup on integer and binary columns, whose equal values share one key, is
// handed to the wrapped table.
//
// It returns nil only when the wrapped table does (it is not
// index-addressable, or it cannot serve the lookup), as the wrapped table
// itself would.
func (t *readOnlyTable) IndexedAccess(ctx *sqle.Context, lookup sqle.IndexLookup) sqle.IndexedTable {
	ia, ok := t.Table.(sqle.IndexAddressable)
	if !ok {
		return nil
	}
	if !physicalKeysMatchEquality(ctx, lookup.Index) {
		return &readOnlyScanIndexedTable{Table: t.Table}
	}
	return newReadOnlyIndexedTable(ia.IndexedAccess(ctx, lookup))
}

// PreciseMatch reports false: the analyzer keeps the WHERE filter above
// every indexed access through the read-only surface. A wrapped table can
// advertise an index it cannot execute -- an entity or KV table built
// without an index service lists its registered fields as indexes and then
// answers a lookup on one with every partition -- and a filter the analyzer
// had dropped would let those unrelated rows through. Re-checking rows the
// index already narrowed costs a comparison per row, never a wrong answer.
func (t *readOnlyTable) PreciseMatch() bool {
	return false
}

// readOnlyIndexedTable is the indexed table readOnlyTable.IndexedAccess
// returns: the wrapped table's sql.IndexedTable with only the read surface
// (Name, String, Schema, Collation, Partitions, PartitionRows,
// LookupPartitions) reachable. Its embedded field's static type is the
// sql.IndexedTable interface, so no write, DDL or index-building interface
// of the concrete table is promoted, exactly as for readOnlyTable.
type readOnlyIndexedTable struct {
	sqle.IndexedTable
}

// newReadOnlyIndexedTable wraps t read-only, or returns nil for a nil t so
// go-mysql-server reads "no indexed access" rather than a wrapper around
// nothing.
func newReadOnlyIndexedTable(t sqle.IndexedTable) sqle.IndexedTable {
	if t == nil {
		return nil
	}
	return &readOnlyIndexedTable{IndexedTable: t}
}

// physicalKeysMatchEquality reports whether every column of idx has exactly
// one physical key per SQL equality class, so an index probe returns every
// row a scan with the same WHERE would: integer and binary columns. A nil
// index, or one that names no column types, is not trusted.
func physicalKeysMatchEquality(ctx *sqle.Context, idx sqle.Index) bool {
	if idx == nil {
		return false
	}
	cols := idx.ColumnExpressionTypes(ctx)
	if len(cols) == 0 {
		return false
	}
	for _, col := range cols {
		if col.Type == nil || !(types.IsInteger(col.Type) || types.IsBinaryType(col.Type)) {
			return false
		}
	}
	return true
}

// readOnlyScanIndexedTable answers an index lookup readOnlyTable will not
// hand to the wrapped table (see physicalKeysMatchEquality) with every
// partition of the table: the analyzer's WHERE filter, kept above every
// indexed access through the read-only surface, selects the rows. Its
// embedded field is the sql.Table interface, so like readOnlyTable it
// promotes no write or DDL capability.
type readOnlyScanIndexedTable struct {
	sqle.Table
}

var _ sqle.IndexedTable = (*readOnlyScanIndexedTable)(nil)

// LookupPartitions returns every partition of the table, whatever the lookup.
func (t *readOnlyScanIndexedTable) LookupPartitions(ctx *sqle.Context, _ sqle.IndexLookup) (sqle.PartitionIter, error) {
	return t.Table.Partitions(ctx)
}

// newReadOnlyTable wraps t so that write-capability interfaces implemented
// by the underlying concrete table are not reachable through the returned
// value. Returns nil when t is nil.
func newReadOnlyTable(t sqle.Table) sqle.Table {
	if t == nil {
		return nil
	}
	return &readOnlyTable{Table: t}
}
