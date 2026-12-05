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

package moderncvfs

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"modernc.org/libc"
)

// The VFS callbacks of modernc.org/sqlite carry no context: a backend call
// made from one (a snapshot read, the writer reservation, a commit) cannot
// see the SQL statement that caused it. DriverName wraps the modernc driver
// so that each connection records the context of the statement it runs, and
// the VFS files of that connection pass it to the backend: cancelling the
// statement (or its deadline passing) stops a stalled backend call.
//
// The binding goes by the connection's libc.TLS, which modernc uses for
// every call on one connection (and only that one): when a connection
// opens, it attaches a probe URI naming a one-time token, the VFS's open
// sees the token on that TLS, records the binding and refuses the probe.

// moderncDriverName is the database/sql driver modernc.org/sqlite registers.
const moderncDriverName = "sqlite"

// bindParam is the URI parameter binding a connection at its main
// database's open; probeParam binds it through a probe ATTACH, which opens
// nothing.
const (
	bindParam  = "qrdb_bind"
	probeParam = "qrdb_bind_probe"
)

func init() {
	db, err := sql.Open(moderncDriverName, "")
	if err != nil {
		panic("moderncvfs: modernc.org/sqlite driver not registered: " + err.Error())
	}
	base := db.Driver()
	_ = db.Close()
	sql.Register(DriverName, &ctxDriver{base: base})
}

// connCtx is the statement context of one connection.
type connCtx struct {
	cur atomic.Pointer[context.Context]
	tls *libc.TLS
}

func (c *connCtx) set(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.cur.Store(&ctx)
}

func (c *connCtx) get() context.Context {
	if p := c.cur.Load(); p != nil {
		return *p
	}
	return context.Background()
}

var (
	// bindings maps a bound connection's *libc.TLS to its *connCtx.
	bindings sync.Map
	// pendingBinds maps a probe token to the *connCtx it binds.
	pendingBinds sync.Map
)

// bindTLS binds the connection whose probe carries token to tls.
func bindTLS(tls *libc.TLS, token string) {
	v, ok := pendingBinds.LoadAndDelete(token)
	if !ok {
		return
	}
	cc, ok := v.(*connCtx)
	if !ok {
		return
	}
	cc.tls = tls
	bindings.Store(tls, cc)
}

// statementContext is the context of the statement running on the
// connection: each method reads the connection's current statement
// context, so a snapshot begun by one statement and read by a later one
// honours the later one.
type statementContext struct{ c *connCtx }

func (s statementContext) Deadline() (time.Time, bool) { return s.c.get().Deadline() }
func (s statementContext) Done() <-chan struct{}       { return s.c.get().Done() }
func (s statementContext) Err() error                  { return s.c.get().Err() }
func (s statementContext) Value(key any) any           { return s.c.get().Value(key) }

// contextFor returns the statement context of the connection running on
// tls, or context.Background when it was not opened through DriverName.
func contextFor(tls *libc.TLS) context.Context {
	if tls != nil {
		if v, ok := bindings.Load(tls); ok {
			if cc, ok := v.(*connCtx); ok {
				return statementContext{c: cc}
			}
		}
	}
	return context.Background()
}

// ctxDriver is the database/sql driver registered as DriverName.
type ctxDriver struct{ base driver.Driver }

var _ driver.DriverContext = (*ctxDriver)(nil)

// Open opens a modernc connection and binds its statement context.
func (d *ctxDriver) Open(name string) (driver.Conn, error) {
	return d.open(context.Background(), name)
}

// OpenConnector returns a connector that opens under the caller's context.
func (d *ctxDriver) OpenConnector(name string) (driver.Connector, error) {
	return &ctxConnector{d: d, name: name}, nil
}

// open opens a connection under ctx and binds it. A URI file name carries
// the binding token to the main database file's open, so the connection is
// bound before SQLite reads anything; a connection whose main database is
// no qrdb file is bound by a probe ATTACH instead.
func (d *ctxDriver) open(ctx context.Context, name string) (driver.Conn, error) {
	cc := &connCtx{}
	cc.set(ctx)
	dsn := name
	if registered() && strings.HasPrefix(name, "file:") {
		if token, ok := newBindToken(); ok {
			pendingBinds.Store(token, cc)
			defer pendingBinds.Delete(token)
			dsn = withURIParam(name, bindParam, token)
		}
	}
	inner, err := d.base.Open(dsn)
	if err != nil {
		if cc.tls != nil {
			bindings.Delete(cc.tls)
		}
		return nil, err
	}
	c := &ctxConn{inner: inner, cc: cc}
	if cc.tls == nil {
		c.probe()
	}
	cc.set(context.Background())
	return c, nil
}

// ctxConnector opens DriverName connections under database/sql's context.
type ctxConnector struct {
	d    *ctxDriver
	name string
}

func (c *ctxConnector) Connect(ctx context.Context) (driver.Conn, error) {
	return c.d.open(ctx, c.name)
}

func (c *ctxConnector) Driver() driver.Driver { return c.d }

// newBindToken returns a fresh one-time binding token.
func newBindToken() (string, bool) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", false
	}
	return hex.EncodeToString(raw[:]), true
}

// withURIParam adds key=value to the query of URI file name name.
func withURIParam(name, key, value string) string {
	rest, fragment, hasFragment := strings.Cut(name, "#")
	sep := "?"
	if strings.Contains(rest, "?") {
		sep = "&"
	}
	out := rest + sep + key + "=" + value
	if hasFragment {
		out += "#" + fragment
	}
	return out
}

// probe binds the connection through an ATTACH of a probe URI. With VFS qrdb
// not registered no file of this connection can be a qrdb file, so there is
// nothing to bind.
func (c *ctxConn) probe() {
	execer, ok := c.inner.(driver.ExecerContext)
	if !ok || !registered() {
		return
	}
	token, ok := newBindToken()
	if !ok {
		return
	}
	pendingBinds.Store(token, c.cc)
	defer pendingBinds.Delete(token)
	// The VFS refuses the probe once it has seen the token, so the
	// ATTACH fails by design.
	_, _ = execer.ExecContext(c.cc.get(),
		"ATTACH DATABASE 'file:qrdb-bind?vfs="+VFSName+"&"+probeParam+"="+token+"' AS qrdb_bind", nil)
}

// ctxConn is a modernc connection that records each statement's context.
type ctxConn struct {
	inner driver.Conn
	cc    *connCtx
}

var (
	_ driver.ConnBeginTx        = (*ctxConn)(nil)
	_ driver.ConnPrepareContext = (*ctxConn)(nil)
	_ driver.ExecerContext      = (*ctxConn)(nil)
	_ driver.QueryerContext     = (*ctxConn)(nil)
	_ driver.Pinger             = (*ctxConn)(nil)
	_ driver.SessionResetter    = (*ctxConn)(nil)
	_ driver.Validator          = (*ctxConn)(nil)
	_ driver.NamedValueChecker  = (*ctxConn)(nil)
)

// Unwrap returns the modernc connection, for its driver-specific methods.
func (c *ctxConn) Unwrap() driver.Conn { return c.inner }

func (c *ctxConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *ctxConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	c.cc.set(ctx)
	var (
		s   driver.Stmt
		err error
	)
	if p, ok := c.inner.(driver.ConnPrepareContext); ok {
		s, err = p.PrepareContext(ctx, query)
	} else {
		s, err = c.inner.Prepare(query)
	}
	if err != nil {
		return nil, err
	}
	return &ctxStmt{inner: s, cc: c.cc}, nil
}

func (c *ctxConn) Close() error {
	err := c.inner.Close()
	if c.cc.tls != nil {
		bindings.Delete(c.cc.tls)
	}
	return err
}

//nolint:staticcheck // driver.Conn requires Begin.
func (c *ctxConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *ctxConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.cc.set(ctx)
	var (
		tx  driver.Tx
		err error
	)
	if b, ok := c.inner.(driver.ConnBeginTx); ok {
		tx, err = b.BeginTx(ctx, opts)
	} else {
		tx, err = c.inner.Begin() //nolint:staticcheck // fallback of a driver without BeginTx
	}
	if err != nil {
		return nil, err
	}
	return &ctxTx{inner: tx, cc: c.cc, ctx: ctx}, nil
}

func (c *ctxConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	e, ok := c.inner.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	c.cc.set(ctx)
	return e.ExecContext(ctx, query, args)
}

func (c *ctxConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q, ok := c.inner.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	c.cc.set(ctx)
	return wrapRows(q.QueryContext(ctx, query, args))(ctx, c.cc)
}

<<<<<<< fec644f6452a2ae8ee7b663d4534194e21d3e646
// wrapRows returns a constructor of the ctxRows over rows, reading under
// ctx on cc, or the error (or nil rows) as the inner query returned it.
func wrapRows(rows driver.Rows, err error) func(context.Context, *connCtx) (driver.Rows, error) {
	return func(ctx context.Context, cc *connCtx) (driver.Rows, error) {
		if err != nil || rows == nil {
			return rows, err
=======
// wrapRows returns a constructor of the ctxRows over rows, or the error.
func wrapRows(rows driver.Rows, err error) func(context.Context, *connCtx) (driver.Rows, error) {
	return func(ctx context.Context, cc *connCtx) (driver.Rows, error) {
		if err != nil {
			return nil, err
>>>>>>> 5df885a23fc3f2b5de4f49244f5d397e491b6dd1
		}
		return &ctxRows{inner: rows, cc: cc, ctx: ctx}, nil
	}
}

// ctxRows is a result set that reads pages under its own statement's
// context: rows read pages as they step, and a later statement on the
// connection (another open result set, interleaved) replaces the
// connection's context, so every step and the close reinstall this one's.
type ctxRows struct {
	inner driver.Rows
	cc    *connCtx
	ctx   context.Context
}

var (
	_ driver.RowsColumnTypeDatabaseTypeName = (*ctxRows)(nil)
	_ driver.RowsColumnTypeLength           = (*ctxRows)(nil)
	_ driver.RowsColumnTypeNullable         = (*ctxRows)(nil)
	_ driver.RowsColumnTypePrecisionScale   = (*ctxRows)(nil)
	_ driver.RowsColumnTypeScanType         = (*ctxRows)(nil)
)

func (r *ctxRows) Columns() []string { return r.inner.Columns() }

func (r *ctxRows) Close() error {
	r.cc.set(r.ctx)
	return r.inner.Close()
}

func (r *ctxRows) Next(dest []driver.Value) error {
	r.cc.set(r.ctx)
	return r.inner.Next(dest)
}

func (r *ctxRows) ColumnTypeDatabaseTypeName(index int) string {
	if t, ok := r.inner.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return t.ColumnTypeDatabaseTypeName(index)
	}
	return ""
}

func (r *ctxRows) ColumnTypeLength(index int) (int64, bool) {
	if t, ok := r.inner.(driver.RowsColumnTypeLength); ok {
		return t.ColumnTypeLength(index)
	}
	return 0, false
}

func (r *ctxRows) ColumnTypeNullable(index int) (bool, bool) {
	if t, ok := r.inner.(driver.RowsColumnTypeNullable); ok {
		return t.ColumnTypeNullable(index)
	}
	return false, false
}

func (r *ctxRows) ColumnTypePrecisionScale(index int) (int64, int64, bool) {
	if t, ok := r.inner.(driver.RowsColumnTypePrecisionScale); ok {
		return t.ColumnTypePrecisionScale(index)
	}
	return 0, 0, false
}

func (r *ctxRows) ColumnTypeScanType(index int) reflect.Type {
	if t, ok := r.inner.(driver.RowsColumnTypeScanType); ok {
		return t.ColumnTypeScanType(index)
	}
	return reflect.TypeFor[any]()
}

func (c *ctxConn) Ping(ctx context.Context) error {
	p, ok := c.inner.(driver.Pinger)
	if !ok {
		return nil
	}
	c.cc.set(ctx)
	return p.Ping(ctx)
}

func (c *ctxConn) ResetSession(ctx context.Context) error {
	c.cc.set(context.Background())
	if r, ok := c.inner.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (c *ctxConn) IsValid() bool {
	if v, ok := c.inner.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func (c *ctxConn) CheckNamedValue(nv *driver.NamedValue) error {
	if n, ok := c.inner.(driver.NamedValueChecker); ok {
		return n.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

// ctxTx ends a transaction under the context it began with.
type ctxTx struct {
	inner driver.Tx
	cc    *connCtx
	ctx   context.Context
}

func (t *ctxTx) Commit() error {
	t.cc.set(t.ctx)
	return t.inner.Commit()
}

func (t *ctxTx) Rollback() error {
	t.cc.set(t.ctx)
	return t.inner.Rollback()
}

// ctxStmt is a prepared statement that records its context when it runs.
type ctxStmt struct {
	inner driver.Stmt
	cc    *connCtx
}

var (
	_ driver.StmtExecContext   = (*ctxStmt)(nil)
	_ driver.StmtQueryContext  = (*ctxStmt)(nil)
	_ driver.NamedValueChecker = (*ctxStmt)(nil)
)

func (s *ctxStmt) Close() error  { return s.inner.Close() }
func (s *ctxStmt) NumInput() int { return s.inner.NumInput() }

//nolint:staticcheck // driver.Stmt requires Exec.
func (s *ctxStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.cc.set(context.Background())
	return s.inner.Exec(args) //nolint:staticcheck // forwarded
}

//nolint:staticcheck // driver.Stmt requires Query.
func (s *ctxStmt) Query(args []driver.Value) (driver.Rows, error) {
	s.cc.set(context.Background())
	return wrapRows(s.inner.Query(args))(context.Background(), s.cc) //nolint:staticcheck // forwarded
}

func (s *ctxStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	s.cc.set(ctx)
	if e, ok := s.inner.(driver.StmtExecContext); ok {
		return e.ExecContext(ctx, args)
	}
	values, err := namedValues(args)
	if err != nil {
		return nil, err
	}
	return s.inner.Exec(values) //nolint:staticcheck // fallback of a driver without StmtExecContext
}

func (s *ctxStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	s.cc.set(ctx)
	if q, ok := s.inner.(driver.StmtQueryContext); ok {
		return wrapRows(q.QueryContext(ctx, args))(ctx, s.cc)
	}
	values, err := namedValues(args)
	if err != nil {
		return nil, err
	}
	return wrapRows(s.inner.Query(values))(ctx, s.cc) //nolint:staticcheck // fallback of a driver without StmtQueryContext
}

func (s *ctxStmt) CheckNamedValue(nv *driver.NamedValue) error {
	if n, ok := s.inner.(driver.NamedValueChecker); ok {
		return n.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

// errNamedArgs refuses named arguments a statement without context
// support cannot take.
var errNamedArgs = driverError("moderncvfs: the driver does not support named arguments")

type driverError string

func (e driverError) Error() string { return string(e) }

func namedValues(args []driver.NamedValue) ([]driver.Value, error) {
	values := make([]driver.Value, len(args))
	for i, a := range args {
		if a.Name != "" {
			return nil, errNamedArgs
		}
		values[i] = a.Value
	}
	return values, nil
}
