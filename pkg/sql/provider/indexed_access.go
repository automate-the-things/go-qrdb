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

package provider

import (
	"io"

	sqle "github.com/dolthub/go-mysql-server/sql"
)

// ---------------------------------------------------------------------------
// indexedPartition
// ---------------------------------------------------------------------------

// indexedPartition is a single partition that carries pre-computed entity
// keys returned by an index lookup. It is used by IndexedTable
// implementations (KVTable, CollectionTable) when the query planner has
// chosen an index access path over a full table scan.
type indexedPartition struct {
	keys [][]byte

	// match is the condition a row must still satisfy when it is read, set
	// by RelationalTable when its rows can be newer than the index entries
	// that named them. Nil accepts every row.
	match *indexMatch
}

// matches reports whether row is part of the lookup's answer.
func (p *indexedPartition) matches(row sqle.Row) (bool, error) {
	if p.match == nil {
		return true, nil
	}
	return p.match.matches(row)
}

// Key returns a fixed partition key; there is always exactly one indexed
// partition per index lookup.
func (p *indexedPartition) Key() []byte {
	return []byte("indexed")
}

// ---------------------------------------------------------------------------
// indexedRowIter
// ---------------------------------------------------------------------------

// indexedRowIter is a sql.RowIter that iterates over a pre-built slice of
// SQL rows obtained via index-accelerated lookup. Rows are held in memory
// after the lookup phase and streamed one-by-one during execution.
type indexedRowIter struct {
	rows []sqle.Row
	idx  int
}

// Compile-time interface assertion.
var _ sqle.RowIter = (*indexedRowIter)(nil)

// Next returns the next row, or io.EOF when all rows have been consumed.
func (it *indexedRowIter) Next(_ *sqle.Context) (sqle.Row, error) {
	if it.idx >= len(it.rows) {
		return nil, io.EOF
	}
	row := it.rows[it.idx]
	it.idx++
	return row, nil
}

// Close releases the row slice to allow garbage collection.
func (it *indexedRowIter) Close(_ *sqle.Context) error {
	it.rows = nil
	return nil
}
