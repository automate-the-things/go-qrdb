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

import (
	"context"
	"database/sql"
	sqld "database/sql/driver"
	"errors"
	"reflect"
	"sync/atomic"
	"time"

	sqle "github.com/dolthub/go-mysql-server"
	gmssql "github.com/dolthub/go-mysql-server/sql"

	"github.com/jeremyhahn/go-qrdb/pkg/sql/provider"
)

// Compile-time interface assertions.
var (
	_ sqld.Conn               = (*embeddedConn)(nil)
	_ sqld.ConnBeginTx        = (*embeddedConn)(nil)
	_ sqld.ConnPrepareContext = (*embeddedConn)(nil)
	_ sqld.ExecerContext      = (*embeddedConn)(nil)
	_ sqld.QueryerContext     = (*embeddedConn)(nil)
	_ sqld.NamedValueChecker  = (*embeddedConn)(nil)
	_ sqld.Pinger             = (*embeddedConn)(nil)
	_ sqld.SessionResetter    = (*embeddedConn)(nil)
	_ sqld.Validator          = (*embeddedConn)(nil)
)

// embeddedConn implements database/sql/driver.Conn by executing queries
// directly against a GMS (go-mysql-server) engine instance.
//
// It owns exactly one go-mysql-server session for its lifetime. See
// newEmbeddedSession for why that matters.
type embeddedConn struct {
	engine   *sqle.Engine
	database string
	session  *provider.QRDBSession
	loc      *time.Location
	closed   atomic.Bool
	inTx     atomic.Bool
	bad      atomic.Bool

	// baseline is every session system variable's value right after the
	// connector finished configuring the session -- the DSN's own
	// qrdb_concurrency override included -- and before any caller has run a
	// statement on it. resetSessionVariables restores a reused connection to
	// this, not to each variable's registry-wide default, so a connector
	// option does not get silently undone the first time the connection is
	// returned to the pool and checked out again.
	baseline map[string]interface{}
}

// Prepare returns a prepared statement for the given query.
func (c *embeddedConn) Prepare(query string) (sqld.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext prepares the query through the engine so that placeholder
// counting and syntax errors are reported at prepare time rather than at
// execution, matching what a client expects from a real prepared statement.
func (c *embeddedConn) PrepareContext(ctx context.Context, query string) (sqld.Stmt, error) {
	if c.closed.Load() {
		return nil, &ConnClosedError{}
	}

	sqlCtx := c.newSQLContext(ctx, query)
	end, err := c.beginCommand()
	if err != nil {
		return nil, err
	}
	_, err = c.engine.PrepareQuery(sqlCtx, query)
	end()
	if err != nil {
		return nil, engineError(err, func(err error) error { return &PrepareError{Query: query, Err: err} })
	}

	return &stmt{conn: c, query: query, numInput: countPlaceholders(query)}, nil
}

// Close marks the connection as closed and releases the engine-side session
// state, including any prepared statements cached under this session's id.
func (c *embeddedConn) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	if c.session != nil {
		// Ending the session releases any row lock an open transaction on
		// this connection still holds, rather than leaving it to expire.
		c.session.SessionEnd()
		c.engine.CloseSession(c.session.ID())
	}
	return nil
}

// IsValid reports whether the connection may be reused from the pool.
func (c *embeddedConn) IsValid() bool {
	return !c.closed.Load() && !c.bad.Load()
}

// ResetSession prepares a pooled connection for reuse by a new caller. A
// transaction left open by the previous user is rolled back rather than
// inherited, and a connection that cannot be returned to a clean state is
// reported bad so the pool discards it. That includes a connection with a
// statement still open on it, inside an explicit transaction or not: the
// open statement's write-set and row locks belong to the previous user, and
// database/sql acts only on ErrBadConn from ResetSession -- any other
// outcome would hand them to the next caller.
//
// Session-scoped state the previous caller changed with SET is restored too
// (resetSessionVariables), not only the transaction and the current
// database: without it, a session variable survives into the next caller's
// hands exactly like an uncommitted transaction would. SET FOREIGN_KEY_CHECKS
// = 0 is the motivating case -- the stock GORM migrator's DropTable sets it
// for the drop and only restores it once every drop succeeds, so a failed
// drop used to leave it off for whatever statement the pool handed that
// connection to next. resetSessionVariables failing closes the same way the
// transaction rollback above does: a session variable ResetSession could not
// restore is exactly as unsafe to hand to the next caller as a transaction it
// could not roll back, so the connection is marked bad and discarded rather
// than returned to the pool with the previous caller's value still in effect.
func (c *embeddedConn) ResetSession(ctx context.Context) error {
	if c.closed.Load() {
		return sqld.ErrBadConn
	}
	if c.session != nil && c.session.CommandOpen() {
		c.bad.Store(true)
		return sqld.ErrBadConn
	}

	if c.inTx.Load() {
		if _, err := c.execInternal(ctx, "ROLLBACK"); err != nil {
			c.bad.Store(true)
			return sqld.ErrBadConn
		}
		c.inTx.Store(false)
	}

	c.session.SetCurrentDatabase(c.database)
	if err := c.resetSessionVariables(ctx); err != nil {
		c.bad.Store(true)
		return sqld.ErrBadConn
	}
	return nil
}

// resetSessionVariables restores every session system variable the previous
// caller changed back to c.baseline -- this connection's own value from
// before that caller's first statement -- so none of them, FOREIGN_KEY_CHECKS
// included, survive into the next caller's hands.
//
// The target is c.baseline, not each variable's registry-wide default: a
// connector option can set a session variable away from its registered
// default for a connection's whole life (qrdb_concurrency, from a DSN's
// concurrency= parameter, is the one that does today), and resetting that
// back to the generic default on every checkout would silently undo the
// connector's own configuration the first time the pool reused the
// connection. baseline already holds every registered variable -- it is a
// copy of GetAllSessionVariables taken once, right after the connector
// finished configuring the session -- so walking it costs a handful of map
// lookups, not a query, and is cheap enough to do on every checkout rather
// than tracking which variables a caller actually touched. A variable still
// at its baseline value is left alone rather than rewritten with the same
// one. reflect.DeepEqual, not ==, compares the two: a system variable's
// value is an interface{} of whatever concrete type that variable uses, and
// Go's == panics across two interface values when that underlying type is
// not comparable (a slice, for instance), which DeepEqual never does.
//
// It stops and returns a *SessionVariableResetError at the first variable it
// cannot read or cannot restore, rather than skipping that one and
// continuing: this is the exact leak ResetSession exists to close, so a
// variable it cannot confirm is back at baseline must fail the whole reset,
// not be treated as if it were already clean.
func (c *embeddedConn) resetSessionVariables(ctx context.Context) error {
	sqlCtx := c.newSQLContext(ctx, "")
	for name, base := range c.baseline {
		current, err := c.session.GetSessionVariable(sqlCtx, name)
		if err != nil {
			return &SessionVariableResetError{Variable: name, Err: err}
		}
		if reflect.DeepEqual(current, base) {
			continue
		}
		if err := c.session.SetSessionVariable(sqlCtx, name, base); err != nil {
			return &SessionVariableResetError{Variable: name, Err: err}
		}
	}
	return nil
}

// Ping verifies the engine is reachable and able to execute a statement.
// While a statement is still open on the connection -- a query whose rows
// the caller has not closed -- Ping cannot run its own, and does not need
// to: the open statement is proof the session is alive, so Ping succeeds.
func (c *embeddedConn) Ping(ctx context.Context) error {
	if c.closed.Load() {
		return sqld.ErrBadConn
	}
	if _, err := c.execInternal(ctx, "SELECT 1"); err != nil {
		if commandInProgress(err) {
			return nil
		}
		c.bad.Store(true)
		return sqld.ErrBadConn
	}
	return nil
}

// commandInProgress reports whether err is the session's refusal to begin a
// statement while another is still open on it. To Ping that refusal says
// nothing about the connection's health, so Ping must not mark the
// connection bad: database/sql closes a bad connection, and the close waits
// on the caller's own open rows -- forever. ResetSession is different (see
// its doc comment).
func commandInProgress(err error) bool {
	var inProgress *provider.CommandInProgressError
	return errors.As(err, &inProgress)
}

// CheckNamedValue accepts the Go types bindArg can bind, widening the default
// database/sql conversion so that unsigned 64-bit values and the narrower
// integer and float widths reach the driver intact instead of being funnelled
// through int64 (which wraps large uint64 values negative).
func (c *embeddedConn) CheckNamedValue(nv *sqld.NamedValue) error {
	if nv.Name != "" {
		return &NamedParameterUnsupportedError{Name: nv.Name}
	}

	val, err := normalizeArgValue(nv.Ordinal, nv.Value)
	if err != nil {
		return err
	}
	nv.Value = val
	return nil
}

// Begin starts a new transaction with default options.
func (c *embeddedConn) Begin() (sqld.Tx, error) {
	return c.BeginTx(context.Background(), sqld.TxOptions{})
}

// BeginTx starts a new transaction with the given options.
//
// Isolation levels are mapped onto SET TRANSACTION ISOLATION LEVEL rather than
// rejected outright, so a caller asking for a level the engine treats as an
// alias of its default is served rather than refused.
func (c *embeddedConn) BeginTx(ctx context.Context, opts sqld.TxOptions) (sqld.Tx, error) {
	if c.closed.Load() {
		return nil, &ConnClosedError{}
	}

	level := sql.IsolationLevel(opts.Isolation)
	if stmt, ok := isolationLevelStatements[level]; ok && stmt != "" {
		if _, err := c.execInternal(ctx, stmt); err != nil {
			return nil, err
		}
	} else if !ok {
		return nil, &UnsupportedIsolationError{Level: level}
	}

	begin := "START TRANSACTION"
	if opts.ReadOnly {
		begin = "START TRANSACTION READ ONLY"
	}
	if _, err := c.execInternal(ctx, begin); err != nil {
		return nil, err
	}

	c.inTx.Store(true)
	return &embeddedTx{conn: c}, nil
}

// isolationLevelStatements maps a database/sql isolation level to the
// statement that selects it, or the empty string when the engine's default
// already provides it. A level absent from the map is unsupported.
var isolationLevelStatements = map[sql.IsolationLevel]string{
	sql.LevelDefault:         "",
	sql.LevelSerializable:    "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
	sql.LevelRepeatableRead:  "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
	sql.LevelReadCommitted:   "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
	sql.LevelReadUncommitted: "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
}

// QueryContext executes a query that returns rows.
func (c *embeddedConn) QueryContext(ctx context.Context, query string, args []sqld.NamedValue) (sqld.Rows, error) {
	if c.closed.Load() {
		return nil, &ConnClosedError{}
	}

	end, err := c.beginCommand()
	if err != nil {
		return nil, err
	}
	sqlCtx, schema, iter, err := c.run(ctx, query, args)
	if err != nil {
		end()
		return nil, err
	}

	// The command lasts until the caller closes the rows: that is when the
	// statement has finished running.
	return &embeddedRows{
		ctx:    sqlCtx,
		schema: schema,
		iter:   iter,
		end:    end,
	}, nil
}

// ExecContext executes a query that does not return rows.
func (c *embeddedConn) ExecContext(ctx context.Context, query string, args []sqld.NamedValue) (sqld.Result, error) {
	if c.closed.Load() {
		return nil, &ConnClosedError{}
	}

	end, err := c.beginCommand()
	if err != nil {
		return nil, err
	}
	defer end()
	sqlCtx, schema, iter, err := c.run(ctx, query, args)
	if err != nil {
		return nil, err
	}

	okRes, ok, err := drainOkResult(sqlCtx, schema, iter)
	if err != nil {
		return nil, engineError(err, queryExecError(query))
	}
	if !ok {
		// A statement with no OkResult (DDL, or a SELECT run through Exec)
		// affects no rows and generates no insert id.
		return &result{}, nil
	}

	return &result{
		lastInsertID: int64(okRes.InsertID),
		rowsAffected: int64(okRes.RowsAffected),
	}, nil
}

// run binds the arguments and executes the query, returning the engine
// context alongside the result so callers can iterate or drain it.
//
// The query text is passed to the engine verbatim; arguments travel as bind
// expressions and are never spliced into it.
func (c *embeddedConn) run(ctx context.Context, query string, args []sqld.NamedValue) (*gmssql.Context, gmssql.Schema, gmssql.RowIter, error) {
	bindings, err := namedValuesToBindings(args, c.loc)
	if err != nil {
		return nil, nil, nil, err
	}

	sqlCtx := c.newSQLContext(ctx, query)

	schema, iter, _, err := c.engine.QueryWithBindings(sqlCtx, query, nil, bindings, nil)
	if err != nil {
		return nil, nil, nil, engineError(err, queryExecError(query))
	}
	return sqlCtx, schema, iter, nil
}

// execInternal runs a driver-issued statement (transaction control, ping) that
// takes no arguments and returns no rows of interest.
func (c *embeddedConn) execInternal(ctx context.Context, query string) (sqld.Result, error) {
	end, err := c.beginCommand()
	if err != nil {
		return nil, err
	}
	defer end()
	sqlCtx, schema, iter, err := c.run(ctx, query, nil)
	if err != nil {
		return nil, err
	}
	if _, _, drainErr := drainOkResult(sqlCtx, schema, iter); drainErr != nil {
		return nil, engineError(drainErr, queryExecError(query))
	}
	return &result{}, nil
}

// beginCommand brackets one statement as a command on the connection's
// session, as go-mysql-server's MySQL handler brackets each of its own, and
// returns the call that ends it. The session resolves each table and
// servicer once for the statement in between (see the SQL provider's
// statement scope).
func (c *embeddedConn) beginCommand() (end func(), err error) {
	if c.session == nil {
		return func() {}, nil
	}
	if err := gmssql.SessionCommandBegin(c.session); err != nil {
		return nil, err
	}
	return func() { gmssql.SessionCommandEnd(c.session) }, nil
}

// queryExecError is engineError's wrap for a statement that failed to run:
// a failure the engine could not classify keeps its typed chain inside a
// *QueryExecError naming query.
func queryExecError(query string) func(error) error {
	return func(err error) error { return &QueryExecError{Query: query, Err: err} }
}
