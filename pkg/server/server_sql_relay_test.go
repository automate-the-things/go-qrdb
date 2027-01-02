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

//go:build qrdb_pgsql && qrdb_mysql

package server

import (
	"context"
	"crypto/tls"
	"database/sql"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
)

type refuseAll struct{}

func (refuseAll) Decide(context.Context, string) l4relay.Decision { return l4relay.Decision{} }

// TestStartSQL_PassesRelayThrough proves both SQL listeners ask the server's
// relay about their clients: one that refuses everyone answers in their place.
func TestStartSQL_PassesRelayThrough(t *testing.T) {
	cfg := testConfig(t, false, false)
	cfg.Protocols.PostgreSQL, cfg.Protocols.MySQL = true, true
	cfg.Server.PgSQLPort, cfg.Server.MySQLPort = 0, 0
	cfg.SQL = config.SQLConfig{DefaultDatabase: "testdb", MaxConnections: 10, QueryTimeout: "5s"}
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithTLS(selfSignedTLSConfig(t)))
	srv.opts.l4Relay = &l4relay.Server{Decider: refuseAll{}}
	client := &tls.Config{ServerName: "db.example.com", MinVersion: tls.VersionTLS13}

	require.NoError(t, startPgSQL(srv))
	defer stopPgSQL(srv)
	pgCfg, err := pgx.ParseConfig("postgres://alice@" + srv.pgsqlSrv.Addr() + "/testdb?sslmode=require")
	require.NoError(t, err)
	pgCfg.TLSConfig = client
	_, err = pgx.ConnectConfig(t.Context(), pgCfg)
	require.ErrorContains(t, err, "unrecognized name")

	require.NoError(t, startMySQL(srv))
	defer stopMySQL(srv)
	myCfg := gomysql.NewConfig()
	myCfg.Net, myCfg.Addr, myCfg.User, myCfg.TLS = "tcp", srv.mysqlSrv.Addr(), "alice", client
	myCfg.Logger = &gomysql.NopLogger{}
	connector, err := gomysql.NewConnector(myCfg)
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	require.ErrorContains(t, db.PingContext(t.Context()), "unrecognized name")
}
