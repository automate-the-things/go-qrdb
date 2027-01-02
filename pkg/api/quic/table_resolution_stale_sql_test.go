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

package quic

import (
	sqle "github.com/dolthub/go-mysql-server/sql"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// sqlEngineStaleResolutionErrors adds the SQL engine's own rendering of a
// stale table resolution -- its serialization failure wrapping the typed
// refusal, reachable only through Cause() -- to staleResolutionErrors'
// parity set. Built only under qrdb_sql, since go-mysql-server's sql
// package is otherwise not part of this binary.
func sqlEngineStaleResolutionErrors(generation, definition error) map[string]error {
	return map[string]error{
		"sql engine generation": &service.SQLExecutionError{Err: sqle.ErrLockDeadlock.Wrap(generation, generation.Error())},
		"sql engine definition": &service.SQLExecutionError{Err: sqle.ErrLockDeadlock.Wrap(definition, definition.Error())},
	}
}
