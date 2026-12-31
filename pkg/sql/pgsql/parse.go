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

//go:build qrdb_pgsql

package pgsql

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/jackc/pgx/v5/pgtype"
	wire "github.com/jeroenrinzema/psql-wire"
	"github.com/jeroenrinzema/psql-wire/codes"
	psqlerr "github.com/jeroenrinzema/psql-wire/errors"

	"github.com/jeremyhahn/go-qrdb/pkg/clientlimit"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/catalog"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/provider"
)

// paramTimeLayout is the textual form a decoded time.Time bind parameter is
// re-encoded as. It mirrors timeBindLayout in sdk/go/driver/bindings.go: the
// MySQL DATETIME literal format at microsecond precision, the widest
// precision MySQL DATETIME supports, so no in-range timestamp loses
// fidelity on the way in. The two packages sit in different architectural
// layers (SDK vs. core) and deliberately do not import one another, so the
// constant is duplicated rather than shared.
const paramTimeLayout = "2006-01-02 15:04:05.999999"

// noopStatements are SQL statements that are handled as no-ops because they
// are PG session management commands that have no equivalent in GMS.
//
// BEGIN/COMMIT/ROLLBACK/END are deliberately NOT here: go-mysql-server's
// vitess-derived parser natively accepts BEGIN, COMMIT, and ROLLBACK; END
// (and END WORK / END TRANSACTION), the one PG spelling it does not accept,
// is rewritten to COMMIT before it ever reaches the parser -- see
// rewriteEndAsCommit below. QRDBSession now implements
// sql.TransactionSession (see pkg/sql/provider/session.go), so routing
// these statements through to the engine instead of swallowing them here is
// what makes interactive transactions actually take effect over the
// PostgreSQL wire protocol.
var noopStatements = map[string]bool{}

// endStatementRe matches PostgreSQL's END, END WORK, and END TRANSACTION --
// all aliases for COMMIT that MySQL's (and therefore go-mysql-server's)
// parser does not accept as a bare statement. rewriteEndAsCommit uses this
// to translate the statement text itself before it ever reaches the
// engine, rather than teaching the engine a new spelling of COMMIT.
var endStatementRe = regexp.MustCompile(`(?i)^END(\s+(WORK|TRANSACTION))?\s*;?\s*$`)

// rewriteEndAsCommit rewrites trimmed to "COMMIT" when it is exactly
// PostgreSQL's END/END WORK/END TRANSACTION alias for COMMIT, and returns
// trimmed unchanged otherwise.
func rewriteEndAsCommit(trimmed string) string {
	if endStatementRe.MatchString(trimmed) {
		return "COMMIT"
	}
	return trimmed
}

// truncateIdentityRe matches a trailing RESTART IDENTITY or CONTINUE
// IDENTITY clause on a TRUNCATE statement -- real PostgreSQL syntax the
// embedded grammar does not parse. stripTruncateIdentityClause removes it
// from the statement text; HandleParse records which one it was on the
// session (see QRDBSession.SetStatementRestartIdentity) so
// RelationalTable.Truncate (pkg/sql/provider) can decide whether this
// TRUNCATE resets the sequences the table owns.
var truncateIdentityRe = regexp.MustCompile(`(?is)^(\s*TRUNCATE\b.*?)\s+(RESTART|CONTINUE)\s+IDENTITY\b\s*(;?\s*)$`)

// stripTruncateIdentityClause removes a trailing RESTART IDENTITY / CONTINUE
// IDENTITY clause from a TRUNCATE statement, reporting whether one was
// present and, if so, whether it was RESTART (true) or CONTINUE (false,
// PostgreSQL's own default).
func stripTruncateIdentityClause(query string) (stripped string, restart bool, matched bool) {
	m := truncateIdentityRe.FindStringSubmatch(query)
	if m == nil {
		return query, false, false
	}
	return m[1] + m[3], strings.EqualFold(m[2], "RESTART"), true
}

// showTablesRe matches SHOW TABLES and SHOW FULL TABLES (any case, any
// whitespace, with an optional FROM/IN <db>, LIKE/WHERE filter and trailing
// semicolon). These list the database's tables and run on the engine, like
// on the MySQL wire; they are not PostgreSQL session parameter reads, so
// isNoopStatement does not swallow them under the "SHOW " no-op prefix.
var showTablesRe = regexp.MustCompile(`(?is)^\s*SHOW\s+(FULL\s+)?TABLES\b`)

// noopPrefixes are SQL statement prefixes that are handled as no-ops because
// they are PG session configuration commands. "SHOW " covers the session
// parameter reads drivers send (SHOW search_path, SHOW server_version, ...);
// SHOW TABLES and SHOW FULL TABLES are excepted (showTablesRe) and reach the
// engine.
var noopPrefixes = []string{
	"SET ",
	"SHOW ",
	"RESET ",
	"DISCARD ",
	"DEALLOCATE ",
	"LISTEN ",
	"UNLISTEN ",

	// PostgreSQL loads C extensions per database; every function qrdb
	// serves is compiled in, so installing or removing an extension is
	// meaningless here. Accepting the statements matters because
	// gorm.io/driver/postgres issues CREATE EXTENSION IF NOT EXISTS
	// "uuid-ossp" before creating any table with a uuid default -- the
	// functions the extension would provide (uuid_generate_v4 and
	// friends) are registered unconditionally for the PostgreSQL dialect
	// in pkg/sql/engine.
	"CREATE EXTENSION ",
	"DROP EXTENSION ",
}

// ParseHandler handles SQL query parsing and execution for the PG wire
// protocol. It receives raw SQL from the PG client, translates PG syntax
// to GMS-compatible SQL, executes through the shared engine, and returns
// results as psql-wire PreparedStatements.
type ParseHandler struct {
	sqlEngine  *sqle.Engine
	translator *engine.Translator
	dbName     string
	// sealedProbe gates query execution while the storage barrier is
	// sealed. Nil disables the gate.
	sealedProbe sealedWindowProbe
	// queryTimeout bounds every statement's execution (WithQueryTimeout);
	// zero is none.
	queryTimeout time.Duration
	// clientLimit charges every statement to its client address's bucket
	// (WithClientLimiter); nil limits nothing.
	clientLimit *clientlimit.Limiter
}

// NewParseHandler creates a new ParseHandler.
func NewParseHandler(sqlEngine *sqle.Engine, translator *engine.Translator, dbName string) *ParseHandler {
	return &ParseHandler{
		sqlEngine:  sqlEngine,
		translator: translator,
		dbName:     dbName,
	}
}

// statementContext derives the context one statement executes under: bounded
// by the query timeout when one is set.
func (h *ParseHandler) statementContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if h.queryTimeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, h.queryTimeout)
}

// statementTimeoutError answers a statement that failed because its
// statement context expired with SQLSTATE 57014 (query_canceled), the code
// PostgreSQL's own statement_timeout raises, and returns any other outcome
// unchanged. The expiry is read off ctx rather than err: an interrupted
// expression reports its own error (go-mysql-server's sleep reports
// context.Canceled), not the deadline.
func (h *ParseHandler) statementTimeoutError(ctx context.Context, err error) error {
	if err == nil || !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return err
	}
	return psqlerr.WithSeverity(psqlerr.WithCode(&QueryTimeoutError{Timeout: h.queryTimeout}, codes.QueryCanceled), psqlerr.LevelError)
}

// refuseWhileSealed returns the sealed-window refusal (SQLSTATE 57P03) while
// the probe reports the barrier sealed, and nil otherwise. Every point that
// runs or writes a query -- Parse, and each Execute of a prepared statement,
// which a session can issue long after the Parse that admitted it -- asks it.
func (h *ParseHandler) refuseWhileSealed() error {
	return probeWireError(h.sealedProbe, psqlerr.LevelError)
}

// HandleParse implements the psql-wire ParseFn signature. It receives raw
// SQL from the PG client, translates PG syntax to GMS, executes through
// the shared engine, and returns results as PreparedStatements.
//
// Parameterized queries (the original PG text contains $N placeholders) are
// deferred: the translated SQL is captured at PARSE time but execution is
// delayed until the BIND/EXECUTE phase when parameter values arrive.
// Non-parameterized queries are executed eagerly during PARSE for lower
// latency. Parameterization is detected from the original query text via
// wire.ParseParameters rather than by scanning the translated SQL for a
// literal "?": the latter also matches a "?" that appears inside a string
// literal with zero real parameters (e.g. "WHERE msg = 'what?'"), which
// would incorrectly defer a query that has no bind variables at all.
func (h *ParseHandler) HandleParse(ctx context.Context, query wire.Query) (wire.PreparedStatements, error) {
	// Fail closed while the storage barrier is sealed: every query is
	// rejected with SQLSTATE 57P03 until the operator drives the unseal
	// API, mirroring the 503 / Unavailable envelope on the other
	// protocol transports.
	if err := h.refuseWhileSealed(); err != nil {
		return nil, err
	}

	trimmed := strings.TrimSpace(query.Query)
	if trimmed == "" {
		return h.emptyResult()
	}

	// The connection was authenticated once, when it opened; its tenant may
	// have been suspended since. Re-admit it before anything below reads the
	// catalog: the catalog-aware rewrites read it before the statement's
	// command opens (and admits it again).
	if err := admitConnection(ctx); err != nil {
		return nil, wireQueryError(trimmed, err)
	}

	// PostgreSQL's simple query protocol accepts several statements in one
	// message. Each is executed in order and the LAST one's result is
	// returned, which matches what a client sees from PostgreSQL itself
	// (earlier results are superseded on the wire). The extended protocol
	// forbids the form entirely, as PostgreSQL does: a Parse prepares one
	// statement. The simple-query split only fires for parameterless text;
	// a placeholder spelling inside a string literal or comment
	// ('costs $1') is not a parameter, so it does not stop the split.
	statements := engine.SplitTopLevelStatements(trimmed)
	if len(statements) > 1 && !query.SimpleQuery {
		return nil, psqlerr.WithCode(&MultipleCommandsError{}, codes.Syntax)
	}
	if len(statements) > 1 && !engine.MatchesOutsideLiterals(trimmed, wire.QueryParameters) {
		for _, statement := range statements[:len(statements)-1] {
			if _, err := h.HandleParse(ctx, wire.Query{Query: statement, SimpleQuery: query.SimpleQuery}); err != nil {
				return nil, err
			}
		}
		return h.HandleParse(ctx, wire.Query{Query: statements[len(statements)-1], SimpleQuery: query.SimpleQuery})
	}

	// PostgreSQL's END/END WORK/END TRANSACTION are aliases for COMMIT that
	// go-mysql-server's parser does not itself accept; rewrite the
	// statement text before anything else touches it.
	trimmed = rewriteEndAsCommit(trimmed)

	// Handle session configuration commands (SET, SHOW, ...) as no-ops.
	// BEGIN/COMMIT/ROLLBACK are NOT no-ops -- see the noopStatements doc
	// comment -- so they fall through to translation/execution below like
	// any other statement.
	upper := strings.ToUpper(trimmed)
	if routed, ok, err := routeSessionSet(trimmed); ok {
		// A SET of a QRDB setting, or of lock_timeout, is not PostgreSQL
		// session decoration: it changes how this session's statements
		// run, so it reaches the engine instead of being swallowed.
		if err != nil {
			return nil, sessionSetWireError(err)
		}
		trimmed = routed
	} else if h.isNoopStatement(upper) {
		return h.emptyResult()
	}

	// The catalog-aware rewrites must resolve tables in the database THIS
	// CONNECTION selected, which lives on the session context -- h.dbName is
	// only the server-wide default a startup message may override. Passing
	// h.dbName here made every rewrite silently miss its table lookup (and
	// fall through to a parser error) for any connection whose dbname
	// differed from the default, which is every conformance connection.
	rewriteCtx := h.buildSQLContext(ctx)
	rewriteDB := rewriteCtx.GetCurrentDatabase()

	// Sequence DDL is served from the sequence catalog -- the engine's
	// grammar has no CREATE/ALTER/DROP SEQUENCE at all -- so it has no engine
	// statement, only an effect, which runs when the statement executes.
	if effect, ok := h.sequenceDDL(trimmed); ok {
		return h.execute(ctx, query.SimpleQuery, trimmed, "", nil, statementScope{effect: effect})
	}

	// DROP TABLE ... CASCADE acts by side effect at each execution:
	// PostgreSQL's CASCADE drops the foreign keys other tables aim at the
	// dropped table, which the engine's referenced-by validation would
	// otherwise refuse. The statement text itself passes through unchanged.
	scope := statementScope{effect: dropTableCascadeEffect(h.sqlEngine.Analyzer.Catalog, trimmed)}

	// An UPDATE or DELETE carrying a RETURNING clause is split here: the
	// embedded grammar cannot parse the clause on those statements, but
	// their AST nodes carry a Returning field the planner and executor
	// fully honor, so the head is translated normally and the clause is
	// parsed separately and reattached (see buildReturningStatement).
	toTranslate := trimmed
	head, returningList, isDMLReturning := engine.SplitUpdateDeleteReturning(trimmed)
	if isDMLReturning {
		toTranslate = head
	}

	// PostgreSQL's TRUNCATE accepts a RESTART IDENTITY / CONTINUE IDENTITY
	// clause the embedded grammar does not parse; strip it here and record
	// which one the client asked for in the statement's scope, which sets
	// it on the session for each execution so RelationalTable.Truncate can
	// apply the same epoch-fenced sequence reset the MySQL wire always
	// applies. The flag is cleared again once the execution finishes so a
	// later plain TRUNCATE on the same connection does not inherit it.
	if stripped, restart, ok := stripTruncateIdentityClause(toTranslate); ok {
		toTranslate = stripped
		scope.restartIdentity = restart
	}

	// A few PostgreSQL-only DDL forms must be rewritten BEFORE the
	// translator runs: it has no rule for them and mangles them instead
	// (see rewritePGOnlyDDL). When one fires, its output is already
	// complete MySQL and skips the translator entirely.
	translated, rewrote, err := rewritePGOnlyDDL(
		rewriteCtx, h.sqlEngine.Analyzer.Catalog, rewriteDB, toTranslate)
	if err != nil {
		return nil, wireQueryError(trimmed, err)
	}
	if !rewrote {
		// Translate PG-specific syntax to GMS-compatible SQL.
		translated, err = h.translator.Translate(toTranslate)
		if err != nil {
			return nil, &TranslationError{Query: trimmed, Err: err}
		}
	}

	// A few PostgreSQL DDL forms cannot be rewritten from the statement text
	// alone -- they need a column's type, or whether a name is an index --
	// so they are resolved against the catalog here rather than in
	// pkg/sql/engine's translator. Any other statement passes straight
	// through.
	translated, err = rewriteCatalogAwareDDL(
		rewriteCtx, h.sqlEngine.Analyzer.Catalog, rewriteDB, translated)
	if err != nil {
		return nil, wireQueryError(trimmed, err)
	}

	// Reattach the RETURNING clause to the translated head's AST; the AST
	// is then carried through execution in place of re-parsing the text.
	var preparsed sqlparser.Statement
	if isDMLReturning {
		preparsed, err = h.buildReturningStatement(translated, returningList)
		if err != nil {
			return nil, &TranslationError{Query: trimmed, Err: err}
		}
	}

	// A standalone CREATE INDEX carries PostgreSQL's index-vs-constraint
	// distinction only in its statement text -- the plan node it produces
	// is identical to ALTER TABLE ADD CONSTRAINT UNIQUE's -- so it is
	// recorded on the session for each execution of the statement, for the
	// provider to persist into the catalog (see
	// QRDBSession.SetStatementIndexOrigin), and cleared again when that
	// execution finishes (see statementScope).
	scope.indexOrigin = createIndexStatementRe.MatchString(trimmed)

	return h.execute(ctx, query.SimpleQuery, trimmed, translated, preparsed, scope)
}

// execute runs a statement HandleParse has prepared. A simple query is
// parsed and executed in one step, so a parameterless one runs here. A
// statement reached through the extended protocol's Parse only prepares: it
// runs at each Execute of a portal bound from it, and each run sees the data
// as of that run. An empty translated means the statement has no engine
// statement, only scope's effect.
func (h *ParseHandler) execute(ctx context.Context, simpleQuery bool, trimmed, translated string, preparsed sqlparser.Statement, scope statementScope) (wire.PreparedStatements, error) {
	paramOIDs := wire.ParseParameters(trimmed)
	if simpleQuery && len(paramOIDs) == 0 {
		return h.executeEager(ctx, trimmed, translated, preparsed, scope)
	}
	return h.executeDeferred(ctx, trimmed, translated, paramOIDs, preparsed, scope)
}

// createIndexStatementRe matches a standalone CREATE [UNIQUE] INDEX
// statement head.
var createIndexStatementRe = regexp.MustCompile(`(?i)^\s*CREATE\s+(?:UNIQUE\s+)?INDEX\b`)

// executeEager runs the translated query immediately, bounded by the query
// timeout and inside the statement's scope. This path serves the simple query
// protocol alone, which parses and executes a statement in one step: its
// rows are collected here, so the timeout bounds the whole execution and the
// statement's one execution only writes them. A statement reached through
// the extended protocol's Parse runs at each Execute instead (see
// executeDeferred).
func (h *ParseHandler) executeEager(ctx context.Context, trimmed, translated string, preparsed sqlparser.Statement, scope statementScope) (wire.PreparedStatements, error) {
	ctx, cancel := h.statementContext(ctx)
	defer cancel()
	defer scope.enter(ctx)()
	stmts, err := h.executeEagerUnbounded(ctx, trimmed, translated, preparsed, scope)
	return stmts, h.statementTimeoutError(ctx, err)
}

// executeEagerUnbounded is executeEager without the query timeout.
func (h *ParseHandler) executeEagerUnbounded(ctx context.Context, trimmed, translated string, preparsed sqlparser.Statement, scope statementScope) (wire.PreparedStatements, error) {
	// Build a GMS sql.Context with the QRDB session carrying identity, and
	// the statement text the engine runs: the SQL layer reads a
	// statement's row-lock intent from it (see docs/row-locking/).
	sqlCtx := h.buildSQLContext(ctx, sql.WithQuery(translated))
	end, err := beginCommand(sqlCtx)
	if err != nil {
		return nil, wireQueryError(trimmed, err)
	}
	defer end()

	if err := scope.apply(sqlCtx); err != nil {
		return nil, wireQueryError(trimmed, err)
	}
	if translated == "" {
		return h.emptyResult()
	}

	warningBaseline := len(sqlCtx.Warnings())

	// Execute the query through go-mysql-server. A pre-parsed AST (the
	// reattached UPDATE/DELETE ... RETURNING) executes as parsed; the text
	// path re-parses translated exactly as before.
	schema, rowIter, _, err := h.sqlEngine.QueryWithBindings(sqlCtx, translated, preparsed, nil, nil)
	if err != nil {
		return nil, wireQueryError(trimmed, err)
	}

	// Convert GMS schema to PG wire columns.
	columns := schemaToColumns(sqlCtx, schema)

	// Collect all rows from the iterator so we can serve them
	// from the PreparedStatementFn callback.
	result, err := collectRows(sqlCtx, schema, rowIter)
	if err != nil {
		return nil, wireQueryError(trimmed, err)
	}

	// An INSERT IGNORE (the translation of ON CONFLICT DO NOTHING) may
	// have suppressed a violation PostgreSQL would have raised; re-raise
	// it. See checkIgnoredViolations.
	if err := checkIgnoredViolations(sqlCtx, translated, warningBaseline); err != nil {
		return nil, wireQueryError(trimmed, err)
	}

	// Build the PreparedStatement with a callback that writes
	// the collected rows to the DataWriter.
	stmt := wire.NewStatement(
		func(execCtx context.Context, writer wire.DataWriter, _ []wire.Parameter) error {
			// A statement prepared before a seal, or before its tenant's
			// suspension, is executed after it only if these checks let
			// it: its rows were read while the barrier was open and the
			// tenant admitted.
			if err := h.refuseWhileSealed(); err != nil {
				return err
			}
			if err := admitConnection(execCtx); err != nil {
				return wireQueryError(trimmed, err)
			}
			return writeRows(writer, result, trimmed)
		},
		wire.WithColumns(columns),
	)

	return wire.Prepared(stmt), nil
}

// executeDeferred creates a PreparedStatement whose callback defers query
// execution until the BIND/EXECUTE phase, as the extended query protocol
// requires: Parse only prepares a statement, and the statement runs once per
// Execute of a portal bound from it -- with or without parameters, whose
// values the BIND message carries after PARSE has already completed. Each
// execution therefore sees the data as of that execution.
//
// paramOIDs holds the parameter OID for each $N position, as returned by
// wire.ParseParameters — every entry starts unspecified (0). A parameterized
// translated is parsed once here (rather than deferred to BIND/EXECUTE) so that its AST
// can be reused for two things: resolving real, non-zero OIDs for
// parameters that target a known column (see inferParamOIDs), and passing
// the already-parsed statement straight into QueryWithBindings at EXECUTE
// time instead of asking go-mysql-server to parse the same text again.
func (h *ParseHandler) executeDeferred(ctx context.Context, trimmed, translated string, paramOIDs []uint32, preparsed sqlparser.Statement, scope statementScope) (wire.PreparedStatements, error) {
	// Describing the statement -- resolving its parameter types and result
	// columns -- is a command of its own, carrying the statement's text, so
	// it resolves each table once (see beginCommand).
	sqlCtx := h.buildSQLContext(ctx, sql.WithQuery(translated))
	end, err := beginCommand(sqlCtx)
	if err != nil {
		return nil, wireQueryError(trimmed, err)
	}
	defer end()

	// Only a statement with parameters is parsed here: a parameterless one
	// has no parameter types to resolve, and executes from preparsed or its
	// text exactly as a simple query does.
	parsedStmt := preparsed
	if len(paramOIDs) > 0 {
		var parseErr error
		if parsedStmt == nil {
			parsedStmt, parseErr = sqlparser.Parse(translated)
		}
		if parseErr == nil {
			resolved := inferParamOIDs(sqlCtx, h.sqlEngine.Analyzer.Catalog, sqlCtx.GetCurrentDatabase(), parsedStmt)
			for ordinal, oid := range resolved {
				if ordinal >= 1 && ordinal <= len(paramOIDs) {
					paramOIDs[ordinal-1] = oid
				}
			}
		}
	}

	// declared is the RowDescription this statement is described with. The
	// client may reuse it across many BIND/EXECUTE rounds without ever
	// re-issuing PARSE, so it is also what every later execution must keep
	// producing -- see ensureStableResultType.
	// Only a HandleParse-supplied AST (the reattached UPDATE/DELETE ...
	// RETURNING) is described from its AST. The locally parsed statement
	// above must NOT be passed here: resultColumns caches whatever AST it
	// prepares in the session's prepared-statement cache, which execution
	// later prefers over re-parsing, and the local parse comes from the
	// plain vitess grammar rather than the engine's parser -- so passing it
	// would silently bypass every parser-level repair the engine installs
	// (the HAVING-subquery aliasing among them).
	// A statement without an engine statement (sequence DDL) returns no
	// rows.
	var declared wire.Columns
	if translated != "" {
		declared = h.resultColumns(sqlCtx, translated, preparsed)
	}

	stmt := wire.NewStatement(
		func(execCtx context.Context, writer wire.DataWriter, parameters []wire.Parameter) error {
			defer scope.enter(execCtx)()
			return h.executeDeferredCallback(execCtx, writer, parameters, trimmed, translated, parsedStmt, paramOIDs, declared, scope)
		},
		wire.WithColumns(declared),
		wire.WithParameters(paramOIDs),
	)

	return wire.Prepared(stmt), nil
}

// resultColumns returns the result columns a deferred statement will produce,
// resolved at PARSE time, or nil for a statement that produces no rows.
//
// The PostgreSQL extended query protocol settles a statement's result shape
// during Describe, which happens before BIND delivers any parameter value and
// long before a row exists. Whatever is declared here is what psql-wire sends
// as the RowDescription, and it is binding: the client negotiates its format
// codes from it, and psql-wire itself refuses to write a row whose width
// disagrees with it ("unexpected columns, N columns are defined inside the
// given table but M were given"). Declaring nothing for a statement that does
// produce a row is therefore not a conservative default but a hard failure at
// EXECUTE time.
//
// Two statement shapes produce rows (see statementReturnsRows). A query --
// SELECT, WITH, VALUES, a set operation, EXPLAIN -- is the obvious one. The
// other is INSERT … RETURNING, which is how gorm.io/driver/postgres reads back
// every generated primary key it issues — the single most common statement a
// PostgreSQL ORM sends. Both are resolved the same way, by asking
// go-mysql-server to analyze (not execute) the statement and taking the
// resulting plan node's schema; go-mysql-server's InsertInto node reports its
// RETURNING expressions as its schema, so no special case is needed beyond
// asking.
//
// The translated text is handed to PrepareQuery with its ? placeholders
// intact. Analyzing a statement that still has unbound parameters is exactly
// what PrepareQuery is for, and a result schema depends only on a
// statement's shape, never on parameter values. Substituting a stand-in
// literal for each placeholder first — ” was the obvious choice — instead
// makes the probe fail on every placeholder in a context that is not a
// string: LIMIT ? became LIMIT ”, which is not a valid row count, so the
// analysis errored and the statement was described as returning nothing.
// gorm issues LIMIT $N on every First/Take/Last, so that stand-in silently
// disabled the description for a large share of ordinary SELECT traffic.
//
// A probe that fails to analyze yields nil rather than an error: this is
// metadata resolution, and the authoritative diagnosis of a bad statement
// belongs to the execution path, which reports it against the caller's real
// parameters.
func (h *ParseHandler) resultColumns(sqlCtx *sql.Context, translated string, preparsed sqlparser.Statement) wire.Columns {
	if !statementReturnsRows(translated, preparsed) {
		return nil
	}

	var node sql.Node
	var err error
	if preparsed != nil {
		node, err = h.sqlEngine.PrepareParsedQuery(sqlCtx, translated, translated, preparsed)
	} else {
		node, err = h.sqlEngine.PrepareQuery(sqlCtx, translated)
	}
	if err != nil || node == nil {
		return nil
	}
	schema := node.Schema(sqlCtx)
	if len(schema) == 0 {
		return nil
	}
	return schemaToColumns(sqlCtx, schema)
}

// statementReturnsRows reports whether translated produces rows: a query
// (SELECT, WITH ... SELECT, VALUES, a set operation), an EXPLAIN, or a
// statement carrying RETURNING. The plain grammar only classifies the text
// here; its AST is not kept. Text it cannot parse is classified by its
// leading keyword, and execution reports the real error.
func statementReturnsRows(translated string, preparsed sqlparser.Statement) bool {
	if statementCarriesReturning(preparsed) || engine.HasReturning(translated) {
		return true
	}
	stmt, err := sqlparser.Parse(translated)
	if err != nil {
		return strings.HasPrefix(strings.ToUpper(strings.TrimSpace(translated)), "SELECT")
	}
	switch stmt.(type) {
	case sqlparser.SelectStatement, *sqlparser.Explain, *sqlparser.Show:
		// SHOW (SHOW TABLES, the only SHOW that reaches the engine on this
		// wire) returns rows: Describe must declare its columns, or the
		// extended protocol refuses the rows it sends.
		return true
	}
	return false
}

// statementScope is the session state a statement's text carries for the
// length of each of its executions: TRUNCATE's RESTART IDENTITY clause and
// a standalone CREATE INDEX's index origin. HandleParse records it once; the
// statement sets it on the connection's session when an execution starts
// and clears it when that execution finishes, so neither leaks into a later
// statement on the same connection. It also carries the statement's effect,
// if it has one, which each execution applies (see apply).
type statementScope struct {
	restartIdentity bool
	indexOrigin     bool
	effect          statementEffect
}

// statementEffect is the part of a statement qrdb applies to the catalog
// itself rather than through the engine: DROP SEQUENCE's reset of the
// sequence and DROP TABLE ... CASCADE's drop of the foreign keys aimed at
// the table. A statement whose only part it is -- sequence DDL -- has no
// engine statement at all.
type statementEffect func(sqlCtx *sql.Context) error

// apply runs the statement's effect, if it has one, in the execution's
// command: the command's opening re-admitted the connection, so the effect
// touches the catalog only for an admitted tenant, once per execution.
func (s statementScope) apply(sqlCtx *sql.Context) error {
	if s.effect == nil {
		return nil
	}
	return s.effect(sqlCtx)
}

// enter sets s on the session ctx carries and returns the function that
// clears it again. Without a session there is nothing to set.
func (s statementScope) enter(ctx context.Context) (exit func()) {
	session := connectionSessionFromContext(ctx)
	if session == nil {
		return func() {}
	}
	if s.restartIdentity {
		session.SetStatementRestartIdentity(true)
	}
	if s.indexOrigin {
		session.SetStatementIndexOrigin(true)
	}
	return func() {
		session.SetStatementRestartIdentity(false)
		session.SetStatementIndexOrigin(false)
	}
}

// executeDeferredCallback is the body of the deferred PreparedStatementFn
// callback. It converts wire parameters to GMS bindings, executes the query,
// and writes the result set. Extracted as a method to enable direct unit
// testing without needing to invoke the psql-wire callback machinery.
//
// parsedStmt is the AST produced by parsing translated at PARSE time (nil if
// that parse failed); passing it through to QueryWithBindings lets the
// engine execute directly against it instead of re-parsing translated from
// scratch. paramOIDs is the same slice executeDeferred declared in
// ParameterDescription, positionally aligned with parameters. declared is the
// RowDescription sent at Describe time, which this execution must still
// match.
func (h *ParseHandler) executeDeferredCallback(
	ctx context.Context,
	writer wire.DataWriter,
	parameters []wire.Parameter,
	trimmed, translated string,
	parsedStmt sqlparser.Statement,
	paramOIDs []uint32,
	declared wire.Columns,
	scope statementScope,
) error {
	// The query timeout bounds each Bind/Execute -- each portal's execution
	// -- of a statement, with or without parameters.
	ctx, cancel := h.statementContext(ctx)
	defer cancel()
	return h.statementTimeoutError(ctx, h.executeDeferredCallbackUnbounded(ctx, writer, parameters, trimmed, translated, parsedStmt, paramOIDs, declared, scope))
}

// executeDeferredCallbackUnbounded is executeDeferredCallback without the
// query timeout.
func (h *ParseHandler) executeDeferredCallbackUnbounded(
	ctx context.Context,
	writer wire.DataWriter,
	parameters []wire.Parameter,
	trimmed, translated string,
	parsedStmt sqlparser.Statement,
	paramOIDs []uint32,
	declared wire.Columns,
	scope statementScope,
) error {
	// Parse is gated, but this runs on every Bind/Execute of a statement
	// that may have been parsed before the barrier was sealed. Each such
	// execution is a statement of its own to the client-address limiter.
	if err := h.admitStatement(ctx); err != nil {
		return err
	}
	if err := h.refuseWhileSealed(); err != nil {
		return err
	}
	// Convert wire parameters to GMS binding expressions.
	bindings, err := parametersToBindings(parameters, paramOIDs)
	if err != nil {
		return err
	}

	// Build a fresh sql.Context for execution, carrying the statement text
	// (see executeEager).
	sqlCtx := h.buildSQLContext(ctx, sql.WithQuery(translated))
	end, err := beginCommand(sqlCtx)
	if err != nil {
		return wireQueryError(trimmed, err)
	}
	defer end()

	if err := scope.apply(sqlCtx); err != nil {
		return wireQueryError(trimmed, err)
	}
	if translated == "" {
		return emptyResultFn(ctx, writer, parameters)
	}

	warningBaseline := len(sqlCtx.Warnings())

	// Execute the query with parameter bindings. The schema is needed to
	// resolve ENUM/SET cells against their declared column types before
	// they are written to the wire; it is not sent as a RowDescription
	// here (see the note below).
	schema, rowIter, _, err := h.sqlEngine.QueryWithBindings(sqlCtx, translated, parsedStmt, bindings, nil)
	if err != nil {
		return wireQueryError(trimmed, err)
	}

	// The client is still decoding against the RowDescription this statement
	// was described with. If DDL has changed the result shape since, refuse
	// exactly as PostgreSQL does rather than writing rows the client will
	// mis-map.
	if err := ensureStableResultType(sqlCtx, declared, schema); err != nil {
		return err
	}

	// Column metadata was already provided at PARSE time via
	// PrepareQuery so psql-wire sent RowDescription during the
	// Describe phase. Sending it again here via Define() would
	// violate the extended query protocol and cause pgx to
	// misinterpret row data.

	// Collect and write result.
	result, err := collectRows(sqlCtx, schema, rowIter)
	if err != nil {
		return wireQueryError(trimmed, err)
	}

	// An INSERT IGNORE (the translation of ON CONFLICT DO NOTHING) may
	// have suppressed a violation PostgreSQL would have raised; re-raise
	// it. See checkIgnoredViolations.
	if err := checkIgnoredViolations(sqlCtx, translated, warningBaseline); err != nil {
		return wireQueryError(trimmed, err)
	}

	return writeRows(writer, result, trimmed)
}

// parametersToBindings converts PostgreSQL wire protocol parameters to
// go-mysql-server binding expressions. GMS names positional ? placeholders
// "v1", "v2", ... (1-indexed). NULL parameter values produce a
// sqlparser.NullVal regardless of OID.
//
// oids holds the PostgreSQL OID declared for each parameter position at
// PARSE time (see inferParamOIDs); a zero entry, or a shorter oids slice
// than parameters, means the position's target type could not be resolved
// statically. A resolved parameter is decoded through pgtype's own codec
// for that OID — which handles both the text and binary wire formats pgx
// may have chosen — and the resulting native Go value is dispatched to a
// bind expression by paramExpr, mirroring bindArg in
// sdk/go/driver/bindings.go. An unresolved parameter falls back to a plain
// string literal: safe for every scalar type, since GMS coerces a string
// literal to the target column's type during analysis, but not for binary
// columns, which is exactly the case inferParamOIDs exists to resolve.
func parametersToBindings(parameters []wire.Parameter, oids []uint32) (map[string]sqlparser.Expr, error) {
	bindings := make(map[string]sqlparser.Expr, len(parameters))
	for i, p := range parameters {
		// GMS uses 1-indexed names: v1, v2, v3, ...
		name := "v" + strconv.Itoa(i+1)

		if p.Value() == nil {
			bindings[name] = &sqlparser.NullVal{}
			continue
		}

		var oid uint32
		if i < len(oids) {
			oid = oids[i]
		}
		if oid == 0 {
			bindings[name] = sqlparser.NewStrVal(p.Value())
			continue
		}

		native, err := p.Scan(oid)
		if err != nil {
			return nil, &ParameterBindingError{Index: i, Err: err}
		}

		expr, err := paramExpr(native)
		if err != nil {
			return nil, &ParameterBindingError{Index: i, Err: err}
		}
		bindings[name] = expr
	}

	return bindings, nil
}

// paramExpr converts a pgtype-decoded native Go value into the matching
// sqlparser bind expression, mirroring bindArg in
// sdk/go/driver/bindings.go. []byte is bound as a hex literal rather than a
// string literal so the engine types it as binary rather than
// reinterpreting it under the connection charset — the corruption
// decodeBytea used to paper over after the fact by guessing at the wire
// text's shape instead of knowing the parameter's real type.
func paramExpr(v any) (sqlparser.Expr, error) {
	switch val := v.(type) {
	case bool:
		if val {
			return sqlparser.NewIntVal([]byte("1")), nil
		}
		return sqlparser.NewIntVal([]byte("0")), nil

	case int16:
		return sqlparser.NewIntVal(strconv.AppendInt(nil, int64(val), 10)), nil

	case int32:
		return sqlparser.NewIntVal(strconv.AppendInt(nil, int64(val), 10)), nil

	case int64:
		return sqlparser.NewIntVal(strconv.AppendInt(nil, val, 10)), nil

	case float32:
		return sqlparser.NewFloatVal(strconv.AppendFloat(nil, float64(val), 'g', -1, 32)), nil

	case float64:
		return sqlparser.NewFloatVal(strconv.AppendFloat(nil, val, 'g', -1, 64)), nil

	case string:
		return sqlparser.NewStrVal([]byte(val)), nil

	case []byte:
		return sqlparser.NewHexVal([]byte(hex.EncodeToString(val))), nil

	case time.Time:
		return sqlparser.NewStrVal([]byte(val.UTC().Format(paramTimeLayout))), nil

	default:
		return nil, &UnsupportedParameterTypeError{Value: v}
	}
}

// paramOIDForColumn returns the PostgreSQL OID to declare for a bind
// parameter targeting a column of type t, so pgx encodes — and this server
// decodes — the value through a real typed codec instead of a string
// literal. It returns 0 (unspecified) for any GMS type it does not
// recognize, which parametersToBindings treats as "fall back to the
// pre-existing string-literal binding".
//
// This intentionally diverges from LookupOID, which maps BLOB/VARBINARY
// output columns to TextOID so the read path can serialize arbitrary bytes
// as PG text without negotiating a binary codec pgx may not support. For a
// bind parameter the direction is reversed and the risk is opposite: a
// binary column bound as a string literal has its raw bytes reinterpreted
// under the connection charset, corrupting anything that is not valid
// UTF-8. Declaring ByteaOID here instead lets the value round-trip as true
// binary end to end — the actual fix for the corruption decodeBytea used
// to paper over.
//
// Integer and float columns are all mapped to the widest OID in their
// family (Int8OID, Float8OID) regardless of the column's declared width,
// so a single consistently-used OID drives both the encode (pgx) and
// decode (Scan) side without a width-mismatch risk from picking one OID to
// declare and assuming a narrower one to decode.
func paramOIDForColumn(t sql.Type) uint32 {
	switch {
	case types.IsJSON(t), types.IsGeometry(t):
		// Left unresolved (falls back to a string-literal bind). GMS's own
		// IsBinaryType classifies JSON and spatial columns as "binary"
		// because of how they're framed on the MySQL wire protocol, but
		// they are not PostgreSQL bytea; declaring ByteaOID for them would
		// be wrong. Both are text-representable and GMS coerces a string
		// literal to them without loss, so the safe fallback is correct
		// here, unlike for a genuine binary column.
		return 0
	case types.IsBinaryType(t):
		return pgtype.ByteaOID
	case types.IsBoolean(t):
		return pgtype.BoolOID
	case types.IsInteger(t):
		return pgtype.Int8OID
	case types.IsFloat(t), types.IsDecimal(t):
		return pgtype.Float8OID
	case types.IsDatetimeType(t), types.IsTimestampType(t):
		return pgtype.TimestamptzOID
	case types.IsTextOnly(t):
		return pgtype.TextOID
	default:
		return 0
	}
}

// inferParamOIDs performs a best-effort, single-table resolution of each
// bind parameter's target column type, returning the PostgreSQL OID to
// declare for it, keyed by 1-indexed parameter ordinal.
//
// Three assignment positions are resolved: an INSERT's VALUES tuples (with
// an explicit column list), the SET clause of an UPDATE, and the SET clause
// of an INSERT's ON DUPLICATE KEY UPDATE — the shapes GORM's Create, Save,
// Updates, and upsert paths generate. Every other parameter position —
// including WHERE-clause parameters, multi-table statements, and anything
// this walk cannot uniquely resolve — is left unmapped and falls back to the
// string-literal binding in parametersToBindings.
//
// That fallback is safe for a scalar, because go-mysql-server coerces a
// string literal to the target column's type during analysis, but it is NOT
// safe for every type: a binary column corrupts on write (see
// paramOIDForColumn), and a timestamp arrives in PostgreSQL's wire form,
// which carries a zone designator MySQL's DATETIME parser rejects outright
// ("'2026-08-14T15:19:59.250406Z' is not a valid value for 'datetime'").
// The ON DUPLICATE KEY UPDATE clause is resolved for exactly that reason:
// gorm.io/driver/postgres writes `ON CONFLICT ... DO UPDATE SET
// "updated_at" = $N` on every upsert, and that parameter is a timestamp.
//
// A refused lookup leaves the parameters unmapped too. The engine resolves
// the same table when the statement runs and reports the refusal itself, and
// only it can tell a table from a common table expression, or a table of
// another database, of the same name.
func inferParamOIDs(sqlCtx *sql.Context, catalog sql.Catalog, dbName string, stmt sqlparser.Statement) map[int]uint32 {
	oids := make(map[int]uint32)

	switch node := stmt.(type) {
	case *sqlparser.Insert:
		table, ok, err := lookupTable(sqlCtx, catalog, dbName, node.Table.Name.String())
		if err != nil || !ok {
			return oids
		}
		values, ok := insertValues(node.Rows)
		if !ok {
			return oids
		}
		schema := table.Schema(sqlCtx)
		for _, tuple := range values {
			for i, expr := range tuple {
				if i >= len(node.Columns) {
					continue
				}
				ordinal, ok := valArgOrdinal(expr)
				if !ok {
					continue
				}
				colType, ok := columnType(schema, node.Columns[i])
				if !ok {
					continue
				}
				oids[ordinal] = paramOIDForColumn(colType)
			}
		}
		// An upsert's SET clause assigns to the same table, so its
		// parameters resolve against the same schema.
		assignmentOIDs(schema, sqlparser.AssignmentExprs(node.OnDup), oids)

	case *sqlparser.Update:
		// Resolve every relation the statement names -- one for the plain
		// single-table UPDATE, several for the multi-table form the
		// UPDATE ... FROM translation produces (see pkg/sql/engine's
		// translateUpdateFrom, which qualifies every assignment with its
		// table). Each relation is keyed by both its name and its alias so
		// a qualified assignment resolves under whichever the statement
		// used.
		schemas, soleSchema := relationSchemas(sqlCtx, catalog, dbName, node.TableExprs)
		for _, assign := range node.Exprs {
			ordinal, ok := valArgOrdinal(assign.Expr)
			if !ok {
				continue
			}
			schema := soleSchema
			if qualifier := assign.Name.Qualifier.Name.String(); qualifier != "" {
				schema = schemas[strings.ToLower(qualifier)]
			}
			if schema == nil {
				continue
			}
			colType, ok := columnType(schema, assign.Name.Name)
			if !ok {
				continue
			}
			oids[ordinal] = paramOIDForColumn(colType)
		}
		if node.Where != nil {
			comparisonParamOIDs(schemas, soleSchema, node.Where.Expr, oids)
		}

	case *sqlparser.Select:
		schemas, soleSchema := relationSchemas(sqlCtx, catalog, dbName, node.From)
		if node.Where != nil {
			comparisonParamOIDs(schemas, soleSchema, node.Where.Expr, oids)
		}
		if node.Having != nil {
			comparisonParamOIDs(schemas, soleSchema, node.Having.Expr, oids)
		}

	case *sqlparser.Delete:
		schemas, soleSchema := relationSchemas(sqlCtx, catalog, dbName, node.TableExprs)
		if node.Where != nil {
			comparisonParamOIDs(schemas, soleSchema, node.Where.Expr, oids)
		}
	}

	return oids
}

// relationSchemas resolves each plain relation in tableExprs to its schema,
// keyed (lower-cased) by both table name and alias. soleSchema is the one
// schema when exactly one relation is named -- the only case an UNQUALIFIED
// column may be resolved against without risking a wrong guess.
func relationSchemas(sqlCtx *sql.Context, catalog sql.Catalog, dbName string, tableExprs sqlparser.TableExprs) (map[string]sql.Schema, sql.Schema) {
	schemas := make(map[string]sql.Schema, len(tableExprs))
	var soleSchema sql.Schema
	for _, tableExpr := range tableExprs {
		aliased, ok := tableExpr.(*sqlparser.AliasedTableExpr)
		if !ok {
			continue
		}
		name, ok := aliased.Expr.(sqlparser.TableName)
		if !ok {
			continue
		}
		table, ok, err := lookupTable(sqlCtx, catalog, dbName, name.Name.String())
		if err != nil || !ok {
			continue
		}
		schema := table.Schema(sqlCtx)
		schemas[strings.ToLower(name.Name.String())] = schema
		if alias := aliased.As.String(); alias != "" {
			schemas[strings.ToLower(alias)] = schema
		}
		if len(tableExprs) == 1 {
			soleSchema = schema
		}
	}
	return schemas, soleSchema
}

// comparisonParamOIDs walks a WHERE or HAVING expression resolving the
// parameter in each `column <op> $N` comparison, `column IN ($N, ...)`
// membership, and `column BETWEEN $N AND $M` range against the column's
// type. This is what keeps a bound boolean from arriving as the string
// 'true' -- which the engine coerces to 0, silently flipping the predicate
// -- and a bound timestamp from arriving in PostgreSQL's zone-suffixed
// text form its DATETIME parser rejects.
//
// Subqueries are deliberately not descended into: their columns resolve
// against their own FROM clause, and matching an inner column against the
// outer statement's relations could infer a wrong OID, which is worse than
// the string-literal fallback.
func comparisonParamOIDs(schemas map[string]sql.Schema, soleSchema sql.Schema, expr sqlparser.Expr, oids map[int]uint32) {
	resolve := func(col *sqlparser.ColName) (sql.Type, bool) {
		schema := soleSchema
		if qualifier := col.Qualifier.Name.String(); qualifier != "" {
			schema = schemas[strings.ToLower(qualifier)]
		}
		if schema == nil {
			return nil, false
		}
		return columnType(schema, col.Name)
	}
	record := func(col *sqlparser.ColName, value sqlparser.Expr) {
		ordinal, ok := valArgOrdinal(value)
		if !ok {
			return
		}
		colType, ok := resolve(col)
		if !ok {
			return
		}
		oids[ordinal] = paramOIDForColumn(colType)
	}

	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		switch n := node.(type) {
		case *sqlparser.Subquery:
			return false, nil
		case *sqlparser.ComparisonExpr:
			col, ok := n.Left.(*sqlparser.ColName)
			value := n.Right
			if !ok {
				if col, ok = n.Right.(*sqlparser.ColName); !ok {
					return true, nil
				}
				value = n.Left
			}
			if tuple, ok := value.(sqlparser.ValTuple); ok {
				for _, element := range tuple {
					record(col, element)
				}
				return true, nil
			}
			record(col, value)
		case *sqlparser.RangeCond:
			if col, ok := n.Left.(*sqlparser.ColName); ok {
				record(col, n.From)
				record(col, n.To)
			}
		}
		return true, nil
	}, expr)
}

// assignmentOIDs resolves the parameter in each `column = $N` assignment
// against schema, recording the OID to declare for it in oids. An assignment
// whose right-hand side is not a bare parameter, or whose column schema does
// not name, is skipped: the parameter then falls back to a string literal,
// which is the same answer it got before this walk existed.
func assignmentOIDs(schema sql.Schema, assignments sqlparser.AssignmentExprs, oids map[int]uint32) {
	for _, assign := range assignments {
		ordinal, ok := valArgOrdinal(assign.Expr)
		if !ok {
			continue
		}
		colType, ok := columnType(schema, assign.Name.Name)
		if !ok {
			continue
		}
		oids[ordinal] = paramOIDForColumn(colType)
	}
}

// lookupTable resolves tableName in dbName through catalog, reporting false
// if the table does not exist or the lookup errors — either way, the
// caller's safe response is to leave the affected parameters unmapped, or
// the statement as written.
//
// The one lookup error it returns is the refusal of a table the server knows
// but does not support (SQLSTATE 0A000: a withdrawn engine table). A rewrite
// that dropped it would send the engine a statement it cannot parse, and the
// client would get a syntax error in place of the reason.
func lookupTable(sqlCtx *sql.Context, catalog sql.Catalog, dbName, tableName string) (sql.Table, bool, error) {
	table, _, err := catalog.Table(sqlCtx, dbName, tableName)
	if err != nil {
		if code, ok := sqlStateFor(err); ok && code == codes.FeatureNotSupported {
			return nil, false, err
		}
		return nil, false, nil
	}
	return table, table != nil, nil
}

// insertValues extracts the row tuples from an INSERT statement's Rows
// field, or false if rows is anything other than a literal VALUES list
// (e.g. INSERT ... SELECT). Vitess represents a plain VALUES clause as
// sqlparser.Values, and a VALUES clause carrying an "AS alias(cols)" row
// alias (MySQL 8.0.19+ syntax) as *sqlparser.AliasedValues, which embeds
// Values; both are handled so a query using the alias form still resolves.
func insertValues(rows sqlparser.InsertRows) (sqlparser.Values, bool) {
	switch v := rows.(type) {
	case sqlparser.Values:
		return v, true
	case *sqlparser.AliasedValues:
		return v.Values, true
	default:
		return nil, false
	}
}

// columnType returns the GMS type of the column named col in schema,
// comparing case-insensitively as SQL identifiers are.
func columnType(schema sql.Schema, col sqlparser.ColIdent) (sql.Type, bool) {
	for _, c := range schema {
		if col.EqualString(c.Name) {
			return c.Type, true
		}
	}
	return nil, false
}

// valArgOrdinal reports the 1-indexed bind variable ordinal of expr, if
// expr is a positional placeholder produced by translating a PostgreSQL $N
// parameter. Vitess rewrites each "?" token in the query text to a
// *sqlparser.SQLVal of type ValArg whose Val is ":vN" (1-indexed); this
// recovers N.
func valArgOrdinal(expr sqlparser.Expr) (int, bool) {
	val, ok := expr.(*sqlparser.SQLVal)
	if !ok || val.Type != sqlparser.ValArg {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimPrefix(string(val.Val), ":v"))
	if err != nil {
		return 0, false
	}
	return n, true
}

// isNoopStatement returns true if the given upper-cased SQL statement
// should be handled as a no-op. SHOW TABLES and SHOW FULL TABLES are not
// no-ops: they reach the engine and list the database's tables.
func (h *ParseHandler) isNoopStatement(upper string) bool {
	// Check exact matches first (BEGIN, COMMIT, etc.).
	// Strip trailing semicolons for matching.
	cleaned := strings.TrimRight(upper, "; ")
	if noopStatements[cleaned] {
		return true
	}

	// SHOW TABLES / SHOW FULL TABLES list tables on the engine; only the
	// session parameter SHOW statements are no-ops.
	if showTablesRe.MatchString(upper) {
		return false
	}

	// Check prefix matches (SET, SHOW, RESET, etc.).
	for _, prefix := range noopPrefixes {
		if strings.HasPrefix(upper, prefix) {
			return true
		}
	}

	return false
}

// emptyResult returns a PreparedStatements with no columns and an empty
// data writer callback.
func (h *ParseHandler) emptyResult() (wire.PreparedStatements, error) {
	stmt := wire.NewStatement(emptyResultFn)
	return wire.Prepared(stmt), nil
}

// emptyResultFn is the PreparedStatementFn used by emptyResult. It sends
// a simple "OK" completion tag to the DataWriter. Extracted as a
// package-level function to enable direct unit testing.
func emptyResultFn(_ context.Context, writer wire.DataWriter, _ []wire.Parameter) error {
	return writer.Complete("OK")
}

// beginCommand brackets one executed statement as a command on its
// session, as go-mysql-server's MySQL handler brackets each of its own, and
// returns the call that ends it. The session resolves each table and
// servicer once for the statement in between (see provider's statement
// scope).
func beginCommand(sqlCtx *sql.Context) (end func(), err error) {
	if err := sql.SessionCommandBegin(sqlCtx.Session); err != nil {
		return nil, err
	}
	return func() { sql.SessionCommandEnd(sqlCtx.Session) }, nil
}

// admitConnection re-admits the identity of the connection session ctx
// carries (QRDBSession.Admit) -- the same admission each command's
// CommandBegin applies -- for the work a statement does outside its command:
// a side effect HandleParse applies before the command opens, or rows an
// eager statement read at Parse and serves at a later Execute. A context with
// no connection session (HandleParse driven directly, without the server's
// session middleware) has no admitter to ask.
func admitConnection(ctx context.Context) error {
	session := connectionSessionFromContext(ctx)
	if session == nil {
		return nil
	}
	return session.Admit(ctx)
}

// buildSQLContext creates a go-mysql-server sql.Context from the connection
// context. If an auth identity is present, it is carried through via a
// QRDBSession for tenant-scoped operations. opts are applied to the context
// as it is built -- an executing statement passes sql.WithQuery.
func (h *ParseHandler) buildSQLContext(ctx context.Context, opts ...sql.ContextOption) *sql.Context {
	session := connectionSessionFromContext(ctx)
	if session == nil {
		// Defensive fallback for a caller that bypasses the connection-level
		// SessionMiddleware registered in server.go (e.g. HandleParse
		// invoked directly, as this package's own unit tests do) -- see
		// newConnectionSessionHandler's doc comment. A session built this
		// way is a fresh, throwaway one exactly like every ParseFn call got
		// before interactive transactions were supported, so BEGIN/COMMIT/
		// ROLLBACK state cannot persist across statements through it; every
		// real connection accepted by Server always goes through
		// newConnectionSessionHandler instead.
		identity := IdentityFromContext(ctx)
		session = provider.NewSession(sql.NewBaseSession(), identity)
	}
	sqlCtx := sql.NewContext(ctx, append([]sql.ContextOption{sql.WithSession(session)}, opts...)...)
	sqlCtx.SetCurrentDatabase(sessionDatabase(wire.ClientParameters(ctx), h.dbName))
	return sqlCtx
}

// sessionDatabase returns the database a connection selected in its PostgreSQL
// startup message, falling back to the server-wide default when the client
// named none.
//
// Honouring the startup parameter is what makes `dbname=` mean anything: the
// server-wide default is only a default. Serving it regardless would silently
// route a client that asked for database A against database B for every
// statement -- succeeding against the wrong keyspace, or, when the default is
// not one the connection's tenant owns, failing every statement with
// "service: database not found: <default>". The MySQL wire server has always
// carried its own per-connection database; this is the PostgreSQL side of the
// same contract.
//
// It takes the parameter map rather than the context because psql-wire's
// context key for it is unexported, so a context carrying client parameters
// cannot be constructed outside that package -- and this decision is worth a
// unit test.
func sessionDatabase(params wire.Parameters, fallback string) string {
	if requested := params[wire.ParamDatabase]; requested != "" {
		return requested
	}
	return fallback
}

// ---------------------------------------------------------------------------
// Per-connection session (interactive transactions)
//
// go-mysql-server stores an interactive transaction's state (see
// provider.QRDBSession's sql.TransactionSession implementation) on the
// session, not the query context, so BEGIN/COMMIT/ROLLBACK/SAVEPOINT can
// only take effect across the statements of a PostgreSQL wire connection if
// every statement on that connection shares the SAME *provider.QRDBSession
// -- exactly as sdk/go/driver's embeddedConn holds one session for its
// whole lifetime (see that package's newEmbeddedSession doc comment).
// psql-wire's ParseFn (HandleParse) is called once per statement with no
// connection handle of its own, so the session is instead created once, by
// a wire.SessionHandler registered via wire.SessionMiddleware (see
// Server.Start), and threaded through every subsequent statement's context
// -- the same mechanism auth.go's identityContextKey already uses to carry
// the authenticated identity across a connection's statements.
// ---------------------------------------------------------------------------

// qrdbSessionContextKey is the context key newConnectionSessionHandler
// stores the connection's *provider.QRDBSession under.
type qrdbSessionContextKey struct{}

// newConnectionSessionHandler returns a wire.SessionHandler that creates
// exactly one *provider.QRDBSession for the lifetime of a PostgreSQL wire
// connection. It must be registered (see server.go) AFTER any auth
// wire.SessionMiddleware, so IdentityFromContext already reflects whatever
// identity authentication established by the time the session is built --
// the identity determines the session's tenant scoping for every statement
// issued on the connection. opts configure each session -- the server passes
// the admitter that re-admits the identity before every statement.
func newConnectionSessionHandler(opts ...provider.SessionOption) wire.SessionHandler {
	return func(ctx context.Context) (context.Context, error) {
		identity := IdentityFromContext(ctx)
		session := provider.NewSession(sql.NewBaseSession(), identity, opts...)
		return context.WithValue(ctx, qrdbSessionContextKey{}, session), nil
	}
}

// connectionSessionFromContext retrieves the connection's QRDBSession
// stored by newConnectionSessionHandler, or nil if none is present (see
// buildSQLContext's fallback).
func connectionSessionFromContext(ctx context.Context) *provider.QRDBSession {
	session, _ := ctx.Value(qrdbSessionContextKey{}).(*provider.QRDBSession)
	return session
}

// ensureStableResultType reports a CachedPlanResultTypeError when schema, the
// result an execution actually produced, no longer matches declared, the
// RowDescription the statement was described with at PARSE time.
//
// Both the column count and each column's name and type OID are compared,
// because both ways of diverging are harmful and only one of them is
// self-announcing. A differing count is caught by psql-wire's own row writer
// anyway, but as an internal error (SQLSTATE XXUUU) that no client
// recognises; routing it through here replaces that with PostgreSQL's own
// condition. A count that still agrees while names or OIDs have changed is
// the dangerous case: nothing downstream notices, the rows are written
// against the stale descriptor, and the client decodes each value into the
// wrong column -- so a client scanning by name lands a value in the wrong
// struct field with no error anywhere. Comparing here is what makes that
// impossible.
//
// A statement that was described as producing no rows (declared empty) is
// exempt: that is every DML statement without RETURNING, whose one-cell
// OkResult row is not a result set and is never described as one.
func ensureStableResultType(ctx *sql.Context, declared wire.Columns, schema sql.Schema) error {
	if len(declared) == 0 {
		return nil
	}

	actual := schemaToColumns(ctx, schema)
	if len(actual) == len(declared) && !columnsDiverge(declared, actual) {
		return nil
	}

	return psqlerr.WithCode(
		&CachedPlanResultTypeError{Declared: len(declared), Actual: len(actual)},
		codes.FeatureNotSupported,
	)
}

// columnsDiverge reports whether any column of a and b, which the caller has
// already established are the same length, differs in name or type OID.
// Width is deliberately not compared: it is a display hint pgx does not
// decode against, and for a variable-length type it legitimately varies with
// the data.
func columnsDiverge(a, b wire.Columns) bool {
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Oid != b[i].Oid {
			return true
		}
	}
	return false
}

// schemaToColumns converts a GMS sql.Schema to psql-wire Columns with
// the appropriate PostgreSQL OIDs.
//
// ctx is required: go-mysql-server resolves a TEXT column's declared width
// against the session's result character set, so StringType dereferences the
// context for every TEXT variant narrower than LONGTEXT. Passing nil there
// panics the connection goroutine. PostgreSQL's own `text` translates to
// LONGTEXT (see pkg/sql/engine/ddl.go), which takes the branch that needs no
// context -- but the engine is shared, so a table created over the MySQL wire
// with a plain TEXT column is read back over this one, and that is the case
// nil would crash on.
func schemaToColumns(ctx *sql.Context, schema sql.Schema) wire.Columns {
	columns := make(wire.Columns, len(schema))
	for i, col := range schema {
		columns[i] = wire.Column{
			Name:  col.Name,
			Oid:   ColumnOID(col.Type),
			Width: int16(col.Type.MaxTextResponseByteLength(ctx)),
		}
	}
	return columns
}

// queryResult holds the result of a GMS query execution. For DML
// statements (INSERT/UPDATE/DELETE), isDML is true and rowsAffected
// contains the affected count. For SELECT, rows contains the data.
type queryResult struct {
	isDML        bool
	rowsAffected uint64
	rows         [][]any
}

// collectRows materializes every row of iter. schema describes iter's
// columns and is what lets each cell be resolved against its declared type
// before it reaches the wire -- without it an ENUM cell would be written as
// its ordinal and a SET cell as its bitmask (see
// catalog.ResolveColumnValue). A nil or short schema leaves the
// corresponding cells unresolved, which is the correct behaviour for the
// single-cell OkResult rows DML produces.
func collectRows(ctx *sql.Context, schema sql.Schema, iter sql.RowIter) (*queryResult, error) {
	result := &queryResult{}

	// The OID each column was DESCRIBED with, computed once for the whole
	// result rather than per cell. Every value below is normalized to what
	// pgx can encode under its own column's declaration -- see ColumnOID.
	oids := make([]uint32, len(schema))
	for i, col := range schema {
		if col == nil {
			oids[i] = DefaultOID
			continue
		}
		oids[i] = ColumnOID(col.Type)
	}

	for {
		row, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = iter.Close(ctx)
			return nil, err
		}

		// DML statements return a single OkResult row.
		if len(row) == 1 {
			if ok, isOk := row[0].(types.OkResult); isOk {
				result.isDML = true
				result.rowsAffected = ok.RowsAffected
				continue
			}
		}

		// Convert sql.Row ([]interface{}) to []any for the wire writer.
		anyRow := make([]any, len(row))
		for j, v := range row {
			oid := uint32(DefaultOID)
			if j < len(schema) && schema[j] != nil {
				resolved, resolveErr := catalog.ResolveColumnValue(ctx, schema[j].Type, v)
				if resolveErr != nil {
					_ = iter.Close(ctx)
					return nil, resolveErr
				}
				v = resolved
				oid = oids[j]
			}
			anyRow[j] = formatValue(v, oid)
		}
		result.rows = append(result.rows, anyRow)
	}

	// Closing the result is when an autocommit statement commits, so its
	// error is the statement's: a commit that lost its compare-and-swap
	// must fail the statement, not vanish with the iterator.
	if err := iter.Close(ctx); err != nil {
		return nil, err
	}
	return result, nil
}

// writeRows writes the collected rows to the DataWriter and sends the
// command complete tag.
func writeRows(writer wire.DataWriter, result *queryResult, query string) error {
	if result.isDML {
		tag := buildCompleteTag(query, int(result.rowsAffected))
		return writer.Complete(tag)
	}

	for _, row := range result.rows {
		if err := writer.Row(row); err != nil {
			return err
		}
	}

	tag := buildCompleteTag(query, len(result.rows))
	return writer.Complete(tag)
}

// buildCompleteTag generates the PostgreSQL CommandComplete tag string
// for a given query and row count. For SELECT queries, it returns
// "SELECT N". For INSERT/UPDATE/DELETE, it returns the appropriate tag
// with affected row count.
func buildCompleteTag(query string, rowCount int) string {
	upper := strings.ToUpper(strings.TrimSpace(query))
	switch {
	case strings.HasPrefix(upper, "SELECT"):
		return fmt.Sprintf("SELECT %d", rowCount)
	case strings.HasPrefix(upper, "INSERT"):
		return fmt.Sprintf("INSERT 0 %d", rowCount)
	case strings.HasPrefix(upper, "UPDATE"):
		return fmt.Sprintf("UPDATE %d", rowCount)
	case strings.HasPrefix(upper, "DELETE"):
		return fmt.Sprintf("DELETE %d", rowCount)
	case strings.HasPrefix(upper, "SHOW"):
		// PostgreSQL answers SHOW with the bare "SHOW" command tag.
		return "SHOW"
	default:
		return "OK"
	}
}

// formatValue converts a GMS value to a format suitable for the PG wire
// protocol, under the OID its column was described with.
//
// A byte-slice cell under a bytea description stays []byte -- that is the
// one shape pgx's bytea codec encodes, and converting it to string here is
// exactly what used to corrupt every non-UTF-8 blob. Under any other
// description (a TEXT column's value arriving as []byte, JSON, and so on)
// the bytes are genuinely text and become string for the text-family
// codecs. Everything else is handed to NormalizeForOID, which coerces the
// cell to the Go type pgx has an encode plan for under that declaration --
// a value that does not match the description the client already received
// fails the statement rather than arriving wrong, so this is not a
// convenience.
func formatValue(v any, oid uint32) any {
	if v == nil {
		return nil
	}
	if b, isBytes := v.([]byte); isBytes && oid != pgtype.ByteaOID {
		return string(b)
	}
	return NormalizeForOID(v, oid)
}
