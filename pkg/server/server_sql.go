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

//go:build qrdb_sql

package server

import (
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sqlquery "github.com/jeremyhahn/go-qrdb/pkg/sql/query"
)

func init() {
	newSQLServiceFn = newSQLService
}

// newSQLService constructs the shared ad-hoc SQL query service used by every
// transport (REST, gRPC, QUIC, Unix, MCP). It is read-only by construction —
// the RPC/route name ("SQLQuery" / POST /sql/query) and its permission
// mapping (permission.KVRange, a read permission — see
// pkg/auth/middleware/mapping.go) both express a read-only contract, and the
// full-DML surface is served separately by the MySQL/PostgreSQL wire
// protocol listeners (pkg/sql/mysql, pkg/sql/pgsql), which authenticate a
// dedicated per-connection session. When a service.Registry is configured
// (buildServiceRegistry), every query is additionally resolved per-(tenant,
// db) through it — exactly like the KV/MVCC/Batch data-plane paths — so
// barrier/quota/isolation are enforced and IsolationRaft/IsolationVolume
// tenants route to their dedicated backend instead of the shared system
// store; the tenant is the one authenticated on the request context by the
// transport's auth middleware, never a fixed system default.
func newSQLService(s *Server) service.SQLServicer {
	opts := []sqlquery.Option{
		sqlquery.WithReadOnly(),
		sqlquery.WithRegistry(s.buildServiceRegistry()),
	}
	if s.config.SQL.DefaultDatabase != "" {
		opts = append(opts, sqlquery.WithSharedDefaultDatabase(s.config.SQL.DefaultDatabase))
	}
	return sqlquery.NewService(s.kvSvc, s.opts.databaseSvc, opts...)
}
