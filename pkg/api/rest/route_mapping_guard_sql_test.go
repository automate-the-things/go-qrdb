//go:build qrdb_sql && !integration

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

package rest

import (
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sqlquery "github.com/jeremyhahn/go-qrdb/pkg/sql/query"
)

// sqlGuardOptions wires the SQL service into newFullyWiredGuardServer so the
// route-mapping guard also covers /sql/query and /v1/sql/query. Built only
// under qrdb_sql: pkg/sql/query -- and the go-mysql-server/vitess
// dependency it pulls in -- is not part of a build without the tag. See
// route_mapping_guard_sql_stub_test.go for the !qrdb_sql counterpart.
func sqlGuardOptions(kvSvc service.KVServicer, dbSvc service.DatabaseServicer) []ServerOption {
	return []ServerOption{WithSQLService(sqlquery.NewService(kvSvc, dbSvc))}
}
