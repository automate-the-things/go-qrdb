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

package moderncvfs

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
)

// registeredDriver returns the DriverName driver database/sql holds.
func registeredDriver(t *testing.T) driver.Driver {
	t.Helper()
	db, err := sql.Open(DriverName, "")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	return db.Driver()
}

// TestCtxConn_DriverMethodsForwardToModernc drives a DriverName connection
// through the driver interfaces database/sql does not reach on its own path
// (Open, Prepare, Begin, the prepared statement's legacy Exec and Query),
// against a qrdb-VFS database.
func TestCtxConn_DriverMethodsForwardToModernc(t *testing.T) {
	b := newBackend(t)
	setup(t, "wrap.db", plainOpener(b, "wrap.db"))
	raw, err := registeredDriver(t).Open("file:wrap.db?vfs=" + VFSName)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	c, ok := raw.(*ctxConn)
	if !ok {
		t.Fatalf("Open returned %T, want *ctxConn", raw)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	if c.Unwrap() == nil {
		t.Fatal("Unwrap returned nil")
	}
	if c.cc.tls == nil {
		t.Fatal("a URI open through DriverName left the connection unbound")
	}
	ctx := t.Context()
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if !c.IsValid() {
		t.Fatal("IsValid = false on an open connection")
	}
	if err := c.ResetSession(ctx); err != nil {
		t.Fatalf("ResetSession: %v", err)
	}
	if err := c.CheckNamedValue(&driver.NamedValue{Ordinal: 1, Value: int64(1)}); err != nil && !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("CheckNamedValue: %v", err)
	}

	create, err := c.Prepare("create table t(a integer primary key, b text)")
	if err != nil {
		t.Fatalf("Prepare create: %v", err)
	}
	// modernc reports -1: database/sql then skips its argument count check.
	if n := create.NumInput(); n != -1 && n != 0 {
		t.Fatalf("NumInput = %d, want -1 or 0", n)
	}
	if _, err := create.Exec(nil); err != nil { //nolint:staticcheck // the legacy path under test
		t.Fatalf("Exec create: %v", err)
	}
	if err := create.Close(); err != nil {
		t.Fatalf("Close create: %v", err)
	}

	tx, err := c.Begin() //nolint:staticcheck // the legacy path under test
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	ins, err := c.Prepare("insert into t(a, b) values(?, ?)")
	if err != nil {
		t.Fatalf("Prepare insert: %v", err)
	}
	if n := ins.NumInput(); n != -1 && n != 2 {
		t.Fatalf("NumInput = %d, want -1 or 2", n)
	}
	if _, err := ins.Exec([]driver.Value{int64(1), "one"}); err != nil { //nolint:staticcheck // the legacy path under test
		t.Fatalf("Exec insert: %v", err)
	}
	st := ins.(*ctxStmt)
	if err := st.CheckNamedValue(&driver.NamedValue{Ordinal: 1, Value: int64(2)}); err != nil && !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("stmt CheckNamedValue: %v", err)
	}
	if _, err := st.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(2)}, {Ordinal: 2, Value: "two"}}); err != nil {
		t.Fatalf("ExecContext insert: %v", err)
	}
	if err := ins.Close(); err != nil {
		t.Fatalf("Close insert: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	tx, err = c.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := c.ExecContext(ctx, "insert into t(a, b) values(3, 'three')", nil); err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	sel, err := c.Prepare("select count(*) from t")
	if err != nil {
		t.Fatalf("Prepare select: %v", err)
	}
	defer func() { _ = sel.Close() }()
	legacy := func() (driver.Rows, error) { return sel.Query(nil) } //nolint:staticcheck // the legacy path under test
	if got := countRows(t, legacy); got != 2 {
		t.Fatalf("Query count = %d, want 2", got)
	}
	if got := countRows(t, func() (driver.Rows, error) { return sel.(*ctxStmt).QueryContext(ctx, nil) }); got != 2 {
		t.Fatalf("QueryContext count = %d, want 2", got)
	}
	if got := countRows(t, func() (driver.Rows, error) { return c.QueryContext(ctx, "select count(*) from t", nil) }); got != 2 {
		t.Fatalf("conn QueryContext count = %d, want 2", got)
	}

	if _, err := c.Prepare("select from"); err == nil {
		t.Fatal("Prepare of bad SQL succeeded")
	}
	if _, err := c.ExecContext(ctx, "begin", nil); err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := c.BeginTx(ctx, driver.TxOptions{}); err == nil {
		t.Fatal("BeginTx inside an open transaction succeeded")
	}
	if _, err := c.ExecContext(ctx, "rollback", nil); err != nil {
		t.Fatalf("rollback: %v", err)
	}
}

// countRows reads the single integer row rows returns.
func countRows(t *testing.T, query func() (driver.Rows, error)) int64 {
	t.Helper()
	rows, err := query()
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer func() { _ = rows.Close() }()
	dest := make([]driver.Value, 1)
	if err := rows.Next(dest); err != nil {
		t.Fatalf("Next: %v", err)
	}
	n, ok := dest[0].(int64)
	if !ok {
		t.Fatalf("count is %T, want int64", dest[0])
	}
	if err := rows.Next(dest); !errors.Is(err, io.EOF) {
		t.Fatalf("second Next = %v, want io.EOF", err)
	}
	return n
}

// TestCtxConnector_ConnectsUnderItsDriver opens a connection through the
// driver's Connector, the path database/sql takes.
func TestCtxConnector_ConnectsUnderItsDriver(t *testing.T) {
	base := registeredDriver(t)
	d, ok := base.(driver.DriverContext)
	if !ok {
		t.Fatal("DriverName driver is no driver.DriverContext")
	}
	conn, err := d.OpenConnector(":memory:")
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	if conn.Driver() != base {
		t.Fatal("Connector.Driver is not the driver that made it")
	}
	c, err := conn.Connect(t.Context())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestCtxDriver_OpenErrorUnbinds covers a URI open the base driver refuses:
// the connection the open bound is removed again.
func TestCtxDriver_OpenErrorUnbinds(t *testing.T) {
	b := newBackend(t)
	setup(t, "missing.db", plainOpener(b, "missing.db"))
	if _, err := registeredDriver(t).Open("file:missing.db?vfs=" + VFSName + "&mode=ro"); err == nil {
		t.Fatal("mode=ro open of a missing database succeeded")
	}
	pending := 0
	pendingBinds.Range(func(_, _ any) bool { pending++; return true })
	if pending != 0 {
		t.Fatalf("%d pending binding tokens left after a refused open", pending)
	}
}

// TestVFS_TempFilesGoToTheOSVFS spills a temp table past its cache, so
// SQLite opens an anonymous temp file through VFS qrdb, which hands it to
// the default VFS.
func TestVFS_TempFilesGoToTheOSVFS(t *testing.T) {
	b := newBackend(t)
	setup(t, "temp.db", plainOpener(b, "temp.db"))
	db := openDB(t, "temp.db", "")
	mustExec(t, db, "pragma temp_store=file")
	mustExec(t, db, "create temp table tt(a integer primary key, b blob)")
	mustExec(t, db, "pragma temp.cache_size=2")
	payload := strings.Repeat("x", 4096)
	for i := 0; i < 64; i++ {
		mustExec(t, db, "insert into tt(a, b) values(?, ?)", i, payload)
	}
	var n int
	if err := db.QueryRow("select count(*) from tt where length(b) = 4096").Scan(&n); err != nil {
		t.Fatalf("select: %v", err)
	}
	if n != 64 {
		t.Fatalf("temp rows = %d, want 64", n)
	}
}

// legacyConn is a driver.Conn with none of the optional interfaces, so the
// wrapper takes each fallback.
type legacyConn struct {
	prepErr  error
	beginErr error
	closed   bool
}

func (c *legacyConn) Prepare(string) (driver.Stmt, error) {
	if c.prepErr != nil {
		return nil, c.prepErr
	}
	return &legacyStmt{}, nil
}
func (c *legacyConn) Close() error { c.closed = true; return nil }
func (c *legacyConn) Begin() (driver.Tx, error) {
	if c.beginErr != nil {
		return nil, c.beginErr
	}
	return legacyTx{}, nil
}

type legacyTx struct{}

func (legacyTx) Commit() error   { return nil }
func (legacyTx) Rollback() error { return nil }

// legacyStmt is a driver.Stmt with none of the optional interfaces.
type legacyStmt struct{ args []driver.Value }

func (s *legacyStmt) Close() error  { return nil }
func (s *legacyStmt) NumInput() int { return -1 }
func (s *legacyStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.args = args
	return driver.RowsAffected(len(args)), nil
}
func (s *legacyStmt) Query(args []driver.Value) (driver.Rows, error) {
	s.args = args
	return nil, nil
}

// TestCtxConn_LegacyInnerFallbacks covers the wrapper over a connection and
// statement that implement only the required driver interfaces.
func TestCtxConn_LegacyInnerFallbacks(t *testing.T) {
	ctx := t.Context()
	inner := &legacyConn{}
	c := &ctxConn{inner: inner, cc: &connCtx{}}

	if _, err := c.ExecContext(ctx, "x", nil); !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("ExecContext = %v, want driver.ErrSkip", err)
	}
	if _, err := c.QueryContext(ctx, "x", nil); !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("QueryContext = %v, want driver.ErrSkip", err)
	}
	if err := c.CheckNamedValue(&driver.NamedValue{}); !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("CheckNamedValue = %v, want driver.ErrSkip", err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping = %v, want nil", err)
	}
	if err := c.ResetSession(ctx); err != nil {
		t.Fatalf("ResetSession = %v, want nil", err)
	}
	if !c.IsValid() {
		t.Fatal("IsValid = false, want true")
	}
	c.probe() // no driver.ExecerContext: nothing to bind

	tx, err := c.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	inner.beginErr = errors.New("begin refused")
	if _, err := c.BeginTx(ctx, driver.TxOptions{}); !errors.Is(err, inner.beginErr) {
		t.Fatalf("BeginTx = %v, want %v", err, inner.beginErr)
	}

	s, err := c.PrepareContext(ctx, "x")
	if err != nil {
		t.Fatalf("PrepareContext: %v", err)
	}
	st := s.(*ctxStmt)
	ls := st.inner.(*legacyStmt)
	if err := st.CheckNamedValue(&driver.NamedValue{}); !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("stmt CheckNamedValue = %v, want driver.ErrSkip", err)
	}
	res, err := st.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: "v"}})
	if err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 || len(ls.args) != 1 || ls.args[0] != "v" {
		t.Fatalf("Exec got %v (%d affected), want [v]", ls.args, n)
	}
	if _, err := st.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: "q"}}); err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	if len(ls.args) != 1 || ls.args[0] != "q" {
		t.Fatalf("Query got %v, want [q]", ls.args)
	}
	named := []driver.NamedValue{{Name: "p", Ordinal: 1, Value: 1}}
	if _, err := st.ExecContext(ctx, named); !errors.Is(err, errNamedArgs) {
		t.Fatalf("ExecContext named = %v, want errNamedArgs", err)
	}
	if _, err := st.QueryContext(ctx, named); !errors.Is(err, errNamedArgs) {
		t.Fatalf("QueryContext named = %v, want errNamedArgs", err)
	}
	if !strings.Contains(errNamedArgs.Error(), "named arguments") {
		t.Fatalf("errNamedArgs text %q", errNamedArgs.Error())
	}

	inner.prepErr = errors.New("prepare refused")
	if _, err := c.PrepareContext(ctx, "x"); !errors.Is(err, inner.prepErr) {
		t.Fatalf("PrepareContext = %v, want %v", err, inner.prepErr)
	}
	if err := c.Close(); err != nil || !inner.closed {
		t.Fatalf("Close = %v, closed = %v", err, inner.closed)
	}
}

type ctxKey struct{}

// TestStatementContext_ReadsTheCurrentStatement covers the statement
// context's view of the connection's current context and the defaults.
func TestStatementContext_ReadsTheCurrentStatement(t *testing.T) {
	cc := &connCtx{}
	if cc.get() != context.Background() {
		t.Fatal("unset connCtx is not context.Background")
	}
	cc.set(nil) //nolint:staticcheck // the nil default under test
	if cc.get() != context.Background() {
		t.Fatal("connCtx set to nil is not context.Background")
	}
	deadline := time.Now().Add(time.Hour)
	ctx, cancel := context.WithDeadline(context.WithValue(t.Context(), ctxKey{}, "v"), deadline)
	defer cancel()
	cc.set(ctx)
	sc := statementContext{c: cc}
	if got, ok := sc.Deadline(); !ok || !got.Equal(deadline) {
		t.Fatalf("Deadline = %v, %v, want %v, true", got, ok, deadline)
	}
	if got := sc.Value(ctxKey{}); got != "v" {
		t.Fatalf("Value = %v, want v", got)
	}
	if sc.Err() != nil {
		t.Fatalf("Err = %v before cancel", sc.Err())
	}
	cancel()
	<-sc.Done()
	if !errors.Is(sc.Err(), context.Canceled) {
		t.Fatalf("Err = %v, want context.Canceled", sc.Err())
	}
	if contextFor(nil) != context.Background() {
		t.Fatal("contextFor(nil) is not context.Background")
	}
}

// TestBindTLS_IgnoresUnknownTokens covers a probe whose token is not
// pending, or whose pending entry is not a connection.
func TestBindTLS_IgnoresUnknownTokens(t *testing.T) {
	bindTLS(nil, "no-such-token")
	token := fmt.Sprintf("bogus-%d", time.Now().UnixNano())
	pendingBinds.Store(token, "not a connCtx")
	bindTLS(nil, token)
	if _, ok := pendingBinds.Load(token); ok {
		t.Fatal("bindTLS left the token pending")
	}
	if _, ok := bindings.Load(nil); ok {
		t.Fatal("bindTLS bound a nil TLS")
	}
}
