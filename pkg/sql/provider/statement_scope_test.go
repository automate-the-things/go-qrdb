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
	"errors"
	"sync/atomic"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/internal/oneread"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestMemoizable(t *testing.T) {
	tests := []struct {
		query string
		want  bool
	}{
		{"SELECT 1", true},
		{"  select * from t", true},
		{"(SELECT 1) UNION (SELECT 2)", true},
		{"WITH c AS (SELECT 1) SELECT * FROM c", true},
		{"INSERT INTO t VALUES (1)", true},
		{"update t set v = 1", true},
		{"DELETE FROM t", true},
		{"REPLACE INTO t VALUES (1)", true},
		{"SHOW TABLES", true},
		{"DESCRIBE t", true},
		{"DESC t", true},
		{"EXPLAIN SELECT 1", true},
		{"TABLE t", true},
		{"VALUES ROW(1)", true},
		{"/* plain comment */ SELECT 1", true},
		{"-- note\nSELECT 1", true},
		{"# note\nSELECT 1", true},
		{"CREATE TABLE t (id INT)", false},
		{"ALTER TABLE t ADD COLUMN c INT", false},
		{"DROP TABLE t", false},
		{"TRUNCATE TABLE t", false},
		{"RENAME TABLE a TO b", false},
		{"CREATE INDEX i ON t (c)", false},
		{"CALL p()", false},
		{"EXECUTE s", false},
		{"/*!50000 CREATE TABLE t (id INT) */", false},
		{"/*+ hint */ SELECT 1", false},
		{"/* unterminated", false},
		{"-- unterminated", false},
		{"SELECTED", false},
		{"", false},
		{"   ", false},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			assert.Equal(t, tt.want, memoizable(tt.query))
		})
	}
}

// scopedContext returns a context on a session with a command open, running
// query.
func scopedContext(query string) (*sqle.Context, *QRDBSession) {
	sess := NewSession(sqle.NewBaseSessionWithVariables(engineVariables()), nil)
	_ = sess.CommandBegin()
	return sqle.NewContext(context.Background(), sqle.WithSession(sess), sqle.WithQuery(query)), sess
}

func TestActiveScope(t *testing.T) {
	t.Run("nil context", func(t *testing.T) {
		assert.Nil(t, activeScope(nil))
	})
	t.Run("not a QRDB session", func(t *testing.T) {
		assert.Nil(t, activeScope(sqle.NewContext(context.Background(), sqle.WithQuery("SELECT 1"))))
	})
	t.Run("statement text absent", func(t *testing.T) {
		ctx, _ := scopedContext("")
		assert.Nil(t, activeScope(ctx))
		assert.NotNil(t, activeScope(ctx.WithQuery("SELECT 1")), "an empty-text lookup does not bind the scope")
	})
	t.Run("no command open", func(t *testing.T) {
		sess := NewSession(sqle.NewBaseSessionWithVariables(engineVariables()), nil)
		ctx := sqle.NewContext(context.Background(), sqle.WithSession(sess), sqle.WithQuery("SELECT 1"))
		assert.Nil(t, activeScope(ctx))
	})
	t.Run("memoized statement", func(t *testing.T) {
		ctx, _ := scopedContext("SELECT 1")
		scope := activeScope(ctx)
		require.NotNil(t, scope)
		assert.Same(t, scope, activeScope(ctx), "one scope for the whole statement")
	})
	t.Run("DDL statement", func(t *testing.T) {
		ctx, _ := scopedContext("ALTER TABLE t ADD COLUMN c INT")
		assert.Nil(t, activeScope(ctx))
	})
	t.Run("another statement on the same command", func(t *testing.T) {
		ctx, sess := scopedContext("SELECT 1")
		require.NotNil(t, activeScope(ctx))
		other := sqle.NewContext(context.Background(), sqle.WithSession(sess), sqle.WithQuery("SELECT 2"))
		assert.Nil(t, activeScope(other), "a scope serves only the statement it was opened for")
	})
	t.Run("command ended", func(t *testing.T) {
		ctx, sess := scopedContext("SELECT 1")
		sess.CommandEnd()
		assert.Nil(t, activeScope(ctx))
	})
	t.Run("each command gets a fresh scope", func(t *testing.T) {
		ctx, sess := scopedContext("SELECT 1")
		first := activeScope(ctx)
		sess.CommandEnd()
		require.NoError(t, sess.CommandBegin())
		second := activeScope(ctx)
		require.NotNil(t, second)
		assert.NotSame(t, first, second)
	})
}

func TestMemoRegistry_ResolvesEachServicerOncePerStatement(t *testing.T) {
	reg := &fakeRelationalRegistry{kvSvc: newMemStore(), mvccSvc: newMemStore()}
	d := &Database{name: "shop", registry: reg}
	ctx, _ := scopedContext("SELECT 1")

	for range 3 {
		r := d.registryFor(ctx)
		_, err := r.KVService("acme", "shop")
		require.NoError(t, err)
		_, err = r.MVCCService("acme", "shop")
		require.NoError(t, err)
		_, err = r.TableService("acme", "shop")
		require.NoError(t, err)
		for _, resolve := range []func(string, string) (any, error){
			func(a, b string) (any, error) { return r.TransactionService(a, b) },
			func(a, b string) (any, error) { return r.SequenceService(a, b) },
			func(a, b string) (any, error) { return r.LeaseService(a, b) },
			func(a, b string) (any, error) { return r.WatchService(a, b) },
			func(a, b string) (any, error) { return r.CollectionService(a, b) },
		} {
			_, err := resolve("acme", "shop")
			require.NoError(t, err)
		}
	}
	perKind := map[string]int{}
	for _, call := range reg.calls {
		perKind[call.service]++
	}
	assert.Equal(t, map[string]int{"kv": 1, "mvcc": 1, "table": 1, "collection": 1}, perKind,
		"every servicer the double records is resolved once")

	before := len(reg.calls)
	_, err := d.registryFor(ctx).KVService("acme", "billing")
	require.NoError(t, err)
	assert.Len(t, reg.calls, before+1, "another database is resolved on its own")
}

func TestMemoRegistry_FailedResolutionIsNotMemoized(t *testing.T) {
	sealed := errors.New("barrier sealed")
	reg := &fakeRelationalRegistry{kvErr: sealed}
	d := &Database{name: "shop", registry: reg}
	ctx, _ := scopedContext("SELECT 1")

	_, err := d.registryFor(ctx).KVService("acme", "shop")
	require.ErrorIs(t, err, sealed)
	_, err = d.registryFor(ctx).KVService("acme", "shop")
	require.ErrorIs(t, err, sealed)
	assert.Len(t, reg.calls, 2)
}

func TestRegistryFor_WithoutScopeIsTheRegistry(t *testing.T) {
	reg := &fakeRelationalRegistry{}
	d := &Database{name: "shop", registry: reg}
	ctx, _ := scopedContext("DROP TABLE t")
	assert.Same(t, service.Registry(reg), d.registryFor(ctx))

	none := &Database{name: "shop"}
	sel, _ := scopedContext("SELECT 1")
	assert.Nil(t, none.registryFor(sel))
}

func TestTableDef_MemoizesFoundAndAbsentTables(t *testing.T) {
	ctx, _ := scopedContext("SELECT 1")
	var calls int
	def := &service.TableDef{Name: "t"}
	found := func() (*service.TableDef, error) { calls++; return def, nil }
	for range 3 {
		got, err := tableDef(ctx, "acme", "shop", "t", found)
		require.NoError(t, err)
		assert.Same(t, def, got)
	}
	assert.Equal(t, 1, calls)

	absent := func() (*service.TableDef, error) {
		calls++
		return nil, &service.TableNotFoundError{Database: "shop", Name: "gone"}
	}
	for range 2 {
		_, err := tableDef(ctx, "acme", "shop", "gone", absent)
		var nf *service.TableNotFoundError
		require.ErrorAs(t, err, &nf)
	}
	assert.Equal(t, 2, calls, "an absent table is remembered as absent")

	boom := errors.New("read failed")
	failing := func() (*service.TableDef, error) { calls++; return nil, boom }
	for range 2 {
		_, err := tableDef(ctx, "acme", "shop", "other", failing)
		require.ErrorIs(t, err, boom)
	}
	assert.Equal(t, 4, calls, "a failed read is not memoized")
}

func TestViewDef_MemoizesFoundAndAbsentViews(t *testing.T) {
	ctx, _ := scopedContext("SELECT * FROM v")
	var calls int
	view := &service.ViewDef{Name: "v"}
	for range 2 {
		got, err := viewDef(ctx, "acme", "shop", "v", func() (*service.ViewDef, error) { calls++; return view, nil })
		require.NoError(t, err)
		assert.Same(t, view, got)
	}
	for range 2 {
		_, err := viewDef(ctx, "acme", "shop", "t", func() (*service.ViewDef, error) {
			calls++
			return nil, &service.ViewNotFoundError{Database: "shop", Name: "t"}
		})
		var nf *service.ViewNotFoundError
		require.ErrorAs(t, err, &nf)
	}
	assert.Equal(t, 2, calls, "one lookup per name per statement, found or absent")
}

func TestStatementScope_ViewsResolveThroughTheScope(t *testing.T) {
	h := newDDLHarness()
	prov := h.newDDLProvider("shop")
	c := commandConn{newTxConn(t, prov, "shop")}
	c.run(t, "CREATE TABLE t (id BIGINT PRIMARY KEY)")
	c.run(t, "INSERT INTO t (id) VALUES (1), (2)")
	c.run(t, "CREATE VIEW v AS SELECT id FROM t WHERE id > 1")

	rows := c.run(t, "SELECT id FROM v")
	require.Len(t, rows, 1)
	rows = c.run(t, "SELECT id FROM t")
	assert.Len(t, rows, 2)

	c.run(t, "DROP VIEW v")
	require.Error(t, c.try("SELECT id FROM v"), "a dropped view is gone for the next statement")
}

func TestTableDef_WithoutScopeAlwaysResolves(t *testing.T) {
	ctx, _ := scopedContext("CREATE TABLE t (id INT)")
	var calls int
	resolve := func() (*service.TableDef, error) { calls++; return &service.TableDef{}, nil }
	for range 3 {
		_, err := tableDef(ctx, "acme", "shop", "t", resolve)
		require.NoError(t, err)
	}
	assert.Equal(t, 3, calls)
}

func TestReferencingForeignKeys_MemoizedPerStatement(t *testing.T) {
	ctx, _ := scopedContext("DELETE FROM parent")
	var calls int
	refs := []service.TableForeignKey{{Table: "child"}}
	resolve := func(context.Context) ([]service.TableForeignKey, error) { calls++; return refs, nil }
	for range 3 {
		got, err := referencingForeignKeys(ctx, "acme", "shop", "parent", resolve)
		require.NoError(t, err)
		assert.Equal(t, refs, got)
	}
	assert.Equal(t, 1, calls)

	boom := errors.New("scan failed")
	for range 2 {
		_, err := referencingForeignKeys(ctx, "acme", "shop", "other", func(context.Context) ([]service.TableForeignKey, error) {
			calls++
			return nil, boom
		})
		require.ErrorIs(t, err, boom)
	}
	assert.Equal(t, 3, calls)

	plain, _ := scopedContext("ALTER TABLE parent ADD COLUMN c INT")
	_, err := referencingForeignKeys(plain, "acme", "shop", "parent", resolve)
	require.NoError(t, err)
	assert.Equal(t, 4, calls)
}

// ---------------------------------------------------------------------------
// Through the engine
// ---------------------------------------------------------------------------

// countingTableService counts GetTable calls, delegating everything.
type countingTableService struct {
	service.TableServicer
	gets atomic.Int32
}

func (c *countingTableService) GetTable(ctx context.Context, database, name string) (*service.TableDef, error) {
	c.gets.Add(1)
	return c.TableServicer.GetTable(ctx, database, name)
}

// commandConn runs every statement as one command, the way the MySQL
// wire's handler does.
type commandConn struct{ *txConn }

func (c commandConn) run(t *testing.T, query string) []sqle.Row {
	t.Helper()
	rows, err := c.command(query)
	require.NoError(t, err, query)
	return rows
}

func (c commandConn) try(query string) error {
	_, err := c.command(query)
	return err
}

// command runs query between CommandBegin and CommandEnd on a context that
// carries the statement text, as the MySQL handler builds it.
func (c commandConn) command(query string) ([]sqle.Row, error) {
	if err := c.sess.CommandBegin(); err != nil {
		return nil, err
	}
	defer c.sess.CommandEnd()
	sqlCtx := sqle.NewContext(context.Background(), sqle.WithSession(c.sess), sqle.WithQuery(query))
	sqlCtx.SetCurrentDatabase(c.db)
	_, iter, _, err := c.eng.Query(sqlCtx, query)
	if err != nil {
		return nil, err
	}
	return sqle.RowIterToRows(sqlCtx, iter)
}

// countedHarness is a DDL harness whose registry counts table-catalog reads.
func countedHarness(t *testing.T) (*ddlHarness, *Provider, *countingTableService) {
	t.Helper()
	h := newDDLHarness()
	counting := &countingTableService{TableServicer: h.tableSvc}
	h.registry.(*fakeRelationalRegistry).tableSvcFn = func(string, string) (service.TableServicer, error) {
		return counting, nil
	}
	return h, h.newDDLProvider("shop"), counting
}

func TestStatementScope_OneResolutionPerStatement(t *testing.T) {
	h, prov, counting := countedHarness(t)
	c := commandConn{newTxConn(t, prov, "shop")}
	c.run(t, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(16))")
	c.run(t, "INSERT INTO t (id, v) VALUES (1, 'a'), (2, 'b')")
	reg := h.registry.(*fakeRelationalRegistry)

	for _, stmt := range []string{
		"SELECT v FROM t WHERE id = 1",
		"UPDATE t SET v = 'c' WHERE id = 1",
		"DELETE FROM t WHERE id = 2",
		"SELECT TABLE_ROWS FROM information_schema.tables WHERE TABLE_SCHEMA = 'shop'",
	} {
		counting.gets.Store(0)
		reg.mu.Lock()
		reg.calls = nil
		reg.mu.Unlock()

		c.run(t, stmt)

		assert.Equal(t, int32(1), counting.gets.Load(), "%s reads the definition once", stmt)
		reg.mu.Lock()
		perKind := map[string]int{}
		for _, call := range reg.calls {
			perKind[call.service]++
		}
		reg.mu.Unlock()
		for kind, n := range perKind {
			assert.Equal(t, 1, n, "%s resolves %s once", stmt, kind)
		}
	}
}

// scanCountingKV counts the prefix scans made through it.
type scanCountingKV struct {
	service.KVServicer
	scans atomic.Int32
}

func (c *scanCountingKV) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	c.scans.Add(1)
	return c.KVServicer.Scan(ctx, prefix)
}

// TestStatementScope_ForeignKeysScannedOncePerWrite proves a write to a
// parent reads the catalog's foreign keys once however many tables it can
// reach, that its referential actions still run, and that the next statement
// reads them again.
func TestStatementScope_ForeignKeysScannedOncePerWrite(t *testing.T) {
	h := newDDLHarness()
	kv := &scanCountingKV{KVServicer: h.store}
	tableSvc := service.NewTableService(kv, h.store, h.txnSvc, h.seqSvc,
		service.WithReclaimIndex(h.txnSvc, service.StorePlacementShared, "harness"))
	h.registry.(*fakeRelationalRegistry).tableSvcFn = func(string, string) (service.TableServicer, error) {
		return tableSvc, nil
	}
	prov := h.newDDLProvider("shop")
	a := commandConn{newTxConn(t, prov, "shop")}
	b := commandConn{newTxConn(t, prov, "shop")}

	a.run(t, "CREATE TABLE users (id BIGINT PRIMARY KEY, code BIGINT UNIQUE)")
	for _, child := range []string{"accounts", "pets", "toys"} {
		a.run(t, "CREATE TABLE "+child+" (id BIGINT PRIMARY KEY, code BIGINT UNIQUE, "+
			"CONSTRAINT fk_"+child+" FOREIGN KEY (code) REFERENCES users (code) ON UPDATE CASCADE)")
	}
	a.run(t, "INSERT INTO users (id, code) VALUES (1, 10)")
	a.run(t, "INSERT INTO pets (id, code) VALUES (1, 10)")

	kv.scans.Store(0)
	a.run(t, "UPDATE users SET code = 11 WHERE id = 1")
	assert.Equal(t, int32(1), kv.scans.Load(), "one scan answers for users and its three children")
	assert.Equal(t, []sqle.Row{{int64(11)}}, a.run(t, "SELECT code FROM pets"))

	b.run(t, "CREATE TABLE cards (id BIGINT PRIMARY KEY, code BIGINT, "+
		"CONSTRAINT fk_cards FOREIGN KEY (code) REFERENCES users (code))")
	b.run(t, "INSERT INTO cards (id, code) VALUES (1, 11)")
	require.Error(t, a.try("UPDATE users SET code = 12 WHERE id = 1"),
		"a constraint another session declared binds the next statement")
}

// afterScanKV runs then once, after the next prefix scan made through it.
type afterScanKV struct {
	service.KVServicer
	then func()
}

func (k *afterScanKV) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	entries, err := k.KVServicer.Scan(ctx, prefix)
	if then := k.then; then != nil {
		k.then = nil
		then()
	}
	return entries, err
}

// TestStatementScope_CascadeRefusedWhenConstraintsChange proves a write to a
// parent is refused with the retryable 1213 when a constraint it cascades
// through is dropped between the read of the parent's constraints and the
// read of the children's, and that it writes nothing.
func TestStatementScope_CascadeRefusedWhenConstraintsChange(t *testing.T) {
	h := newDDLHarness()
	kv := &afterScanKV{KVServicer: h.store}
	tableSvc := service.NewTableService(kv, h.store, h.txnSvc, h.seqSvc,
		service.WithReclaimIndex(h.txnSvc, service.StorePlacementShared, "harness"))
	h.registry.(*fakeRelationalRegistry).tableSvcFn = func(string, string) (service.TableServicer, error) {
		return tableSvc, nil
	}
	a := commandConn{newTxConn(t, h.newDDLProvider("shop"), "shop")}
	a.run(t, "CREATE TABLE users (id BIGINT PRIMARY KEY, code BIGINT UNIQUE)")
	a.run(t, "CREATE TABLE pets (id BIGINT PRIMARY KEY, code BIGINT UNIQUE, "+
		"CONSTRAINT fk_pets FOREIGN KEY (code) REFERENCES users (code) ON UPDATE CASCADE)")
	a.run(t, "INSERT INTO users (id, code) VALUES (1, 10)")
	a.run(t, "INSERT INTO pets (id, code) VALUES (1, 10)")

	kv.then = func() {
		require.NoError(t, tableSvc.DropForeignKey(context.Background(), "shop", "pets", "fk_pets"))
	}
	err := a.try("UPDATE users SET code = 11 WHERE id = 1")
	require.Error(t, err)
	assert.EqualValues(t, 1213, sqle.CastSQLError(err).Num, "err = %v", err)
	assert.Equal(t, []sqle.Row{{int64(10)}}, a.run(t, "SELECT code FROM users"))
	assert.Equal(t, []sqle.Row{{int64(10)}}, a.run(t, "SELECT code FROM pets"))

	a.run(t, "UPDATE users SET code = 11 WHERE id = 1")
	assert.Equal(t, []sqle.Row{{int64(10)}}, a.run(t, "SELECT code FROM pets"), "the dropped constraint cascades nothing")
}

func TestWithStatementReads_OnlyInAStatementThatCannotRunDDL(t *testing.T) {
	read := func(ctx context.Context, calls *int) {
		_, err := oneread.Do(ctx, "q", func() (int, error) { *calls++; return *calls, nil })
		require.NoError(t, err)
	}
	scoped, _ := scopedContext("DELETE FROM parent")
	var calls int
	read(withStatementReads(scoped, "acme", "shop"), &calls)
	read(withStatementReads(scoped, "acme", "shop"), &calls)
	assert.Equal(t, 1, calls)
	read(withStatementReads(scoped, "globex", "shop"), &calls)
	assert.Equal(t, 2, calls, "another tenant's answer is its own read")

	ddl, _ := scopedContext("ALTER TABLE parent ADD COLUMN c INT")
	read(withStatementReads(ddl, "acme", "shop"), &calls)
	read(withStatementReads(ddl, "acme", "shop"), &calls)
	assert.Equal(t, 4, calls)
}

func TestStatementScope_DDLFromAnotherSessionIsSeenByTheNextStatement(t *testing.T) {
	_, prov, _ := countedHarness(t)
	a := commandConn{newTxConn(t, prov, "shop")}
	b := commandConn{newTxConn(t, prov, "shop")}
	a.run(t, "CREATE TABLE t (id BIGINT PRIMARY KEY)")
	a.run(t, "INSERT INTO t (id) VALUES (1)")

	require.Error(t, a.try("SELECT c FROM t"))
	b.run(t, "ALTER TABLE t ADD COLUMN c VARCHAR(8)")
	rows := a.run(t, "SELECT id, c FROM t")
	require.Len(t, rows, 1)

	require.Error(t, a.try("SELECT * FROM u"), "no such table yet")
	b.run(t, "CREATE TABLE u (id BIGINT PRIMARY KEY)")
	a.run(t, "SELECT * FROM u")

	b.run(t, "DROP TABLE u")
	require.Error(t, a.try("SELECT * FROM u"), "a dropped table is gone for the next statement")
}

func TestStatementScope_DDLSeesItsOwnChanges(t *testing.T) {
	_, prov, counting := countedHarness(t)
	c := commandConn{newTxConn(t, prov, "shop")}
	c.run(t, "CREATE TABLE p (id BIGINT PRIMARY KEY)")
	counting.gets.Store(0)
	c.run(t, "CREATE TABLE ch (id BIGINT PRIMARY KEY, pid BIGINT, CONSTRAINT fk FOREIGN KEY (pid) REFERENCES p (id))")
	assert.Greater(t, counting.gets.Load(), int32(1), "DDL re-reads the catalog rather than serving a memoized definition")

	c.run(t, "INSERT INTO p (id) VALUES (1)")
	c.run(t, "INSERT INTO ch (id, pid) VALUES (1, 1)")
	require.Error(t, c.try("INSERT INTO ch (id, pid) VALUES (2, 9)"), "the foreign key created by DDL is enforced")
}
