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
	"context"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Statement-level atomicity inside a transaction: a statement that fails
// part way leaves none of its effects behind, whatever made it fail, while
// every earlier statement of the transaction is kept (InnoDB semantics).

func TestStatementAtomicity_DuplicateKeyUndoesTheWholeStatement(t *testing.T) {
	h := newLockHarness(t)
	c := h.conn(t)
	c.must("CREATE TABLE p (id BIGINT PRIMARY KEY)")
	c.must("INSERT INTO p VALUES (5)")

	c.must("BEGIN")
	c.must("INSERT INTO p VALUES (7)")
	_, err := c.exec("INSERT INTO p VALUES (1), (2), (5)")
	require.Error(t, err)
	assert.Equal(t, []any{[]any{int64(5)}, []any{int64(7)}}, rowsOf(c.must("SELECT id FROM p ORDER BY id")),
		"inside the transaction the failed statement left nothing; the earlier one is kept")
	c.must("COMMIT")

	assert.Equal(t, []any{[]any{int64(5)}, []any{int64(7)}}, rowsOf(c.must("SELECT id FROM p ORDER BY id")))
}

func TestStatementAtomicity_FailedUpdateRestoresEveryRow(t *testing.T) {
	h := newLockHarness(t)
	c := h.conn(t)
	c.must("CREATE TABLE u (id BIGINT PRIMARY KEY, code BIGINT, UNIQUE KEY uq_code (code))")
	c.must("INSERT INTO u VALUES (1, 10), (2, 20), (3, 30)")

	c.must("BEGIN")
	// The second UPDATE rewrites id 2 to 32, then collides on id 3.
	c.must("UPDATE u SET code = code + 1")
	_, err := c.exec("UPDATE u SET code = 32 WHERE id >= 2")
	require.Error(t, err)
	c.must("COMMIT")

	assert.Equal(t,
		[]any{[]any{int64(1), int64(11)}, []any{int64(2), int64(21)}, []any{int64(3), int64(31)}},
		rowsOf(c.must("SELECT id, code FROM u ORDER BY id")))
}

func TestStatementAtomicity_InsertIgnoreKeepsTheGoodRows(t *testing.T) {
	// INSERT IGNORE checkpoints each row on its own: only the ignored row is
	// discarded, the statement's other rows stay.
	h := newLockHarness(t)
	c := h.conn(t)
	c.must("CREATE TABLE p (id BIGINT PRIMARY KEY)")
	c.must("INSERT INTO p VALUES (5)")

	c.must("BEGIN")
	c.must("INSERT IGNORE INTO p VALUES (1), (5), (2)")
	c.must("COMMIT")

	assert.Equal(t, []any{[]any{int64(1)}, []any{int64(2)}, []any{int64(5)}},
		rowsOf(c.must("SELECT id FROM p ORDER BY id")))
}

func TestStatementAtomicity_UserSavepointsStillWork(t *testing.T) {
	h := newLockHarness(t)
	c := h.conn(t)
	c.must("CREATE TABLE p (id BIGINT PRIMARY KEY)")

	c.must("BEGIN")
	c.must("INSERT INTO p VALUES (1)")
	c.must("SAVEPOINT s1")
	c.must("INSERT INTO p VALUES (2)")
	_, err := c.exec("INSERT INTO p VALUES (3), (2)")
	require.Error(t, err)
	c.must("ROLLBACK TO SAVEPOINT s1")
	c.must("INSERT INTO p VALUES (4)")
	c.must("COMMIT")

	assert.Equal(t, []any{[]any{int64(1)}, []any{int64(4)}},
		rowsOf(c.must("SELECT id FROM p ORDER BY id")))
}

func TestStatementAtomicity_CascadeTimeoutLeavesTheParent(t *testing.T) {
	h := newLockHarness(t)
	admin := h.conn(t)
	admin.must("CREATE TABLE parents (id BIGINT PRIMARY KEY)")
	admin.must("CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT, " +
		"CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES parents (id) ON DELETE SET NULL)")
	admin.must("INSERT INTO parents VALUES (1)")
	admin.must("INSERT INTO children VALUES (10, 1)")

	holder, deleter := h.conn(t), h.conn(t)
	holder.must("BEGIN")
	holder.must("SELECT * FROM children WHERE id = 10 FOR UPDATE")

	deleter.must("SET qrdb_concurrency = 'pessimistic'")
	deleter.must("SET innodb_lock_wait_timeout = 1")
	deleter.must("BEGIN")
	_, err := deleter.exec("DELETE FROM parents WHERE id = 1")
	requireSQLError(t, err, mysql.ERLockWaitTimeout)
	assert.Len(t, deleter.must("SELECT * FROM parents"), 1,
		"the timed-out cascade undid the parent delete it had already made")

	holder.must("COMMIT")
	// The transaction is still open after a lock-wait timeout, and COMMIT
	// keeps the parent: the failed statement is gone, not deferred.
	deleter.must("COMMIT")
	assert.Len(t, admin.must("SELECT * FROM parents"), 1)
	rows := admin.must("SELECT parent_id FROM children WHERE id = 10")
	require.Len(t, rows, 1)
	assert.EqualValues(t, 1, rows[0][0])
}

// A statement killed part way -- its context cancelled by KILL QUERY, a
// client disconnect or a deadline -- can reach StatementComplete rather than
// DiscardChanges: go-mysql-server's table-editor iterator reports the
// cancellation from Next without recording it as the statement's error, so
// Close completes the statement. A completed-but-cancelled statement must
// still leave nothing behind.
func TestStatementAtomicity_CancelledStatementIsDiscardedAtComplete(t *testing.T) {
	h := newLockHarness(t)
	c := h.conn(t)
	c.must("CREATE TABLE p (id BIGINT PRIMARY KEY)")
	c.must("BEGIN")
	c.must("INSERT INTO p VALUES (1)")

	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := sqle.NewContext(base, sqle.WithSession(c.sess))
	ctx.SetCurrentDatabase("shop")
	ctx.SetIgnoreAutoCommit(true)
	db, err := h.prov.Database(ctx, "shop")
	require.NoError(t, err)
	tbl, ok, err := db.(*Database).GetTableInsensitive(ctx, "p")
	require.NoError(t, err)
	require.True(t, ok)

	ins := tbl.(*RelationalTable).Inserter(ctx)
	ins.StatementBegin(ctx)
	require.NoError(t, ins.Insert(ctx, sqle.Row{int64(2)}))
	require.NoError(t, ins.Insert(ctx, sqle.Row{int64(3)}))
	cancel()
	require.NoError(t, ins.StatementComplete(ctx))
	require.NoError(t, ins.Close(ctx))

	c.must("COMMIT")
	assert.Equal(t, []any{[]any{int64(1)}}, rowsOf(c.must("SELECT id FROM p ORDER BY id")),
		"the cancelled statement's rows are gone; the earlier statement's row is kept")
}

// rowsOf converts engine rows to plain slices for comparison.
func rowsOf(rows []sqle.Row) []any {
	out := make([]any, len(rows))
	for i, r := range rows {
		out[i] = []any(r)
	}
	return out
}
