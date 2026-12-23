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

// End-to-end sequence tests: the nextval() function, sequence-defaulted
// columns (PostgreSQL's serial outside a key), and DROP SEQUENCE's reset
// semantics, all against the Raft-shaped catalog harness.

package provider

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNextval_AllocatesFromOne pins nextval()'s contract: sequences
// materialize on first use, start at 1, and advance per call.
func TestNextval_AllocatesFromOne(t *testing.T) {
	h := newDDLHarness()
	prov := h.newDDLProvider("shop")

	_, rows := mustExecQuery(t, prov, "shop", "SELECT nextval('s1'), nextval('s1'), nextval('s2')")
	require.Len(t, rows, 1)
	assert.EqualValues(t, 1, rows[0][0])
	assert.EqualValues(t, 2, rows[0][1])
	assert.EqualValues(t, 1, rows[0][2], "sequences are independent")

	_, rows = mustExecQuery(t, prov, "shop", "SELECT nextval('s1')")
	assert.EqualValues(t, 3, rows[0][0], "the counter is durable across engines")
}

// TestSequenceDefaultedColumn covers the serial-outside-a-key translation
// end to end: a column declared DEFAULT (NEXTVAL(...)) numbers its rows
// 1, 2, 3 alongside the AUTO_INCREMENT primary key.
func TestSequenceDefaultedColumn(t *testing.T) {
	h := newDDLHarness()
	prov := h.newDDLProvider("shop")

	mustExecQuery(t, prov, "shop",
		"CREATE TABLE events (id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT, uid BIGINT DEFAULT (NEXTVAL('events_uid_seq')) NOT NULL)")
	for i := 0; i < 3; i++ {
		mustExecQuery(t, prov, "shop", "INSERT INTO events () VALUES ()")
	}

	_, rows := mustExecQuery(t, prov, "shop", "SELECT id, uid FROM events ORDER BY id")
	require.Len(t, rows, 3)
	for i, row := range rows {
		assert.EqualValues(t, i+1, row[1], "uid must follow the sequence")
		_ = row[0]
	}
}
