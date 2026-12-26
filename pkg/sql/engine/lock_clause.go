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

package engine

import (
	"context"

	"github.com/dolthub/go-mysql-server/sql"
	ast "github.com/dolthub/vitess/go/vt/sqlparser"

	"github.com/jeremyhahn/go-qrdb/pkg/sql/lockclause"
)

// lockClauseParser teaches the engine's parser MySQL 8's FOR SHARE.
//
// The vitess grammar go-mysql-server ships knows FOR UPDATE and the older
// LOCK IN SHARE MODE, but not FOR SHARE -- the spelling MySQL 8 documents
// and the only one PostgreSQL has. Every text is passed through
// lockclause.Normalize before the inner parser sees it, which rewrites the
// clause outside literals and comments. The row-lock intent itself is read by
// pkg/sql/provider from the statement text (lockclause.Analyze), which
// applies the same normalisation, so the two always agree on which clause a
// statement carries. See docs/row-locking/.
type lockClauseParser struct {
	inner sql.Parser
}

var _ sql.Parser = (*lockClauseParser)(nil)

// newLockClauseParser wraps inner.
func newLockClauseParser(inner sql.Parser) sql.Parser {
	return &lockClauseParser{inner: inner}
}

// ParseSimple implements sql.Parser.
func (p *lockClauseParser) ParseSimple(query string) (ast.Statement, error) {
	return p.inner.ParseSimple(lockclause.Normalize(query).Query)
}

// Parse implements sql.Parser. The returned statement text and remainder are
// slices of the normalised text, which is what the engine goes on to bind
// and, for a multi-statement text, parse next.
func (p *lockClauseParser) Parse(ctx *sql.Context, query string, multi bool) (ast.Statement, string, string, error) {
	return p.inner.Parse(ctx, lockclause.Normalize(query).Query, multi)
}

// ParseWithOptions implements sql.Parser; see Parse.
func (p *lockClauseParser) ParseWithOptions(ctx context.Context, query string, delimiter rune, multi bool, options ast.ParserOptions) (ast.Statement, string, string, error) {
	return p.inner.ParseWithOptions(ctx, lockclause.Normalize(query).Query, delimiter, multi, options)
}

// ParseOneWithOptions implements sql.Parser. The returned index is an offset
// the caller applies to the text IT passed in, so it is mapped back from
// the normalised text to the original.
func (p *lockClauseParser) ParseOneWithOptions(ctx context.Context, query string, options ast.ParserOptions) (ast.Statement, int, error) {
	norm := lockclause.Normalize(query)
	stmt, idx, err := p.inner.ParseOneWithOptions(ctx, norm.Query, options)
	return stmt, norm.OriginalOffset(idx), err
}
