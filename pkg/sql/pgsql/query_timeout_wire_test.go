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
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// timeoutPGConn starts a PostgreSQL listener with the given statement timeout
// and returns a connection that speaks mode.
func timeoutPGConn(t *testing.T, timeout time.Duration, mode pgx.QueryExecMode) *pgx.Conn {
	t.Helper()
	return pgWireConn(t, &mockKVService{}, mode, WithQueryTimeout(timeout))
}

// pgWireConn starts a TLS PostgreSQL server over kvSvc, configured by opts,
// and returns a pgx connection to it as an admitted identity, issuing its
// queries in mode.
func pgWireConn(t *testing.T, kvSvc *mockKVService, mode pgx.QueryExecMode, opts ...ServerOption) *pgx.Conn {
	t.Helper()
	serverTLS, clientTLS := pgMTLS(t)
	mw := authmw.New(pgAllowAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(&pgFixedIdentity{
		identity: &auth.Identity{Subject: "alice", TenantID: "acme"},
	}))
	srv := NewServer(kvSvc, nil, "127.0.0.1:0", append([]ServerOption{
		WithDatabaseName("qrdb"),
		WithTLS(serverTLS),
		WithAuthMiddleware(mw),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}, opts...)...)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	cfg, err := pgx.ParseConfig("postgres://alice@" + srv.Addr() + "/qrdb?sslmode=require")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	cfg.TLSConfig = clientTLS
	cfg.DefaultQueryExecMode = mode
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("ConnectConfig: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// TestPostgresWire_QueryTimeoutBoundsEveryStatement: sql.query_timeout bounds
// every statement on the PostgreSQL wire, as on MySQL -- a simple query and
// an extended-protocol statement, which executes at Bind/Execute through its
// portal with or without parameters -- and a statement
// past it is answered SQLSTATE 57014 (query_canceled), the code PostgreSQL's
// own statement_timeout raises. A statement inside the timeout is unaffected.
func TestPostgresWire_QueryTimeoutBoundsEveryStatement(t *testing.T) {
	const timeout = 300 * time.Millisecond
	cases := map[string]struct {
		mode pgx.QueryExecMode
		sql  string
		args []any
	}{
		"simple query":            {pgx.QueryExecModeSimpleProtocol, "SELECT pg_sleep(5)", nil},
		"extended, no parameters": {pgx.QueryExecModeCacheStatement, "SELECT pg_sleep(5)", nil},
		"extended, parameters":    {pgx.QueryExecModeCacheStatement, "SELECT pg_sleep($1)", []any{5}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			conn := timeoutPGConn(t, timeout, tc.mode)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if _, err := conn.Exec(ctx, "SELECT 1"); err != nil {
				t.Fatalf("a statement inside the timeout: %v", err)
			}
			start := time.Now()
			_, err := conn.Exec(ctx, tc.sql, tc.args...)
			elapsed := time.Since(start)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "57014" {
				t.Fatalf("a statement past the timeout: err = %v after %s, want SQLSTATE 57014", err, elapsed)
			}
			if elapsed > 3*time.Second {
				t.Fatalf("the statement ran %s, far past the %s timeout", elapsed, timeout)
			}
		})
	}
}
