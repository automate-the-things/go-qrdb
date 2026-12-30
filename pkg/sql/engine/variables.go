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
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/variables"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// newEngineVariables returns the system and status variables of one engine:
// go-mysql-server's own, plus the session variables pkg/sql/provider reads.
//
// go-mysql-server gives every engine its own registry and refuses a session
// built from another one, so a session must be built from the Variables() of
// the engine that runs its statements. The definitions live here, not beside
// their readers in pkg/sql/provider, because the registry has to hold them
// before the first session copies it. The provider's tests check that both
// packages agree on every name, value and default.
//
// Every variable added here is SESSION-only. The registry is shared by all
// tenants and databases the engine serves, so a GLOBAL scope would let one
// tenant's SET GLOBAL change every other tenant's default. MySQL allows SET
// GLOBAL innodb_lock_wait_timeout; here it is refused.
func newEngineVariables() *sql.EngineVariables {
	vars := variables.NewEngineVariables()
	vars.System.AddSystemVariables([]sql.SystemVariable{
		sessionEnum("qrdb_isolation", "written", "none", "written", "written+reads"),
		sessionEnum("qrdb_concurrency", "database",
			"database", string(database.ConcurrencyOptimistic), string(database.ConcurrencyPessimistic)),
		// go-mysql-server declares innodb_lock_wait_timeout with the range
		// [1, 1] and default 1, which makes SET innodb_lock_wait_timeout = 50
		// -- the statement every MySQL client library knows -- an out-of-range
		// error. This is MySQL's own range and default.
		&sql.MysqlSystemVariable{
			Name:              "innodb_lock_wait_timeout",
			Scope:             sql.GetMysqlScope(sql.SystemVariableScope_Session),
			Dynamic:           true,
			SetVarHintApplies: true,
			Type:              types.NewSystemIntType("innodb_lock_wait_timeout", 1, 1073741824, false),
			Default:           int64(50),
		},
	})
	return vars
}

// sessionEnum defines a session-scoped, dynamic ENUM variable. The enum type
// refuses a misspelled value at the SET statement itself, rather than
// accepting it and quietly running with some other value.
func sessionEnum(name, def string, values ...string) sql.SystemVariable {
	return &sql.MysqlSystemVariable{
		Name:    name,
		Scope:   sql.GetMysqlScope(sql.SystemVariableScope_Session),
		Dynamic: true,
		Type:    types.NewSystemEnumType(name, values...),
		Default: def,
	}
}
