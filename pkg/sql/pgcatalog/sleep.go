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

package pgcatalog

import (
	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression/function"
)

// NewPgSleep returns PostgreSQL's pg_sleep(seconds), served by
// go-mysql-server's SLEEP implementation rather than a duplicate: it waits
// the given (fractional) number of seconds and ends early when the
// statement's context is cancelled -- the statement timeout included. It
// returns 0 where PostgreSQL returns void; a client reading pg_sleep's result
// is reading nothing it can use either way.
func NewPgSleep() sqle.Function {
	return sqle.Function1{Name: "pg_sleep", Fn: function.NewSleep}
}
