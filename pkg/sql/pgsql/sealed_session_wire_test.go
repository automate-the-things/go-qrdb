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
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
)

// guardedConn starts a PostgreSQL listener gated on probe and subscribed to
// streams, and returns a connection authenticated as a session of tenant acme.
func guardedConn(t *testing.T, probe *fakeSealedProbe, streams *clusterseal.Streams) *pgx.Conn {
	t.Helper()
	serverTLS, clientTLS := pgMTLS(t)
	mw := authmw.New(pgAllowAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(&pgFixedIdentity{
		identity: &auth.Identity{Subject: "alice", TenantID: "acme"},
	}))
	srv := NewServer(&mockKVService{}, nil, "127.0.0.1:0",
		WithDatabaseName("qrdb"),
		WithTLS(serverTLS),
		WithAuthMiddleware(mw),
		WithSealedWindowProbe(probe),
		WithSealStreams(streams),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	cfg, err := pgx.ParseConfig("postgres://alice@" + srv.Addr() + "/qrdb?sslmode=require")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	cfg.TLSConfig = clientTLS
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("ConnectConfig: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// TestPostgresWire_SealClosesAnOpenSession: a session open across a seal --
// one holding a transaction -- has its connection closed, so nothing it held
// survives the seal: the node probe closing (a node-local seal), and a
// cluster seal of the session's tenant. A seal of another tenant leaves it.
func TestPostgresWire_SealClosesAnOpenSession(t *testing.T) {
	cases := map[string]func(*fakeSealedProbe, *clusterseal.Streams){
		"node probe closes": func(p *fakeSealedProbe, _ *clusterseal.Streams) { p.sealed.Store(true) },
		"its tenant is sealed cluster-wide": func(_ *fakeSealedProbe, s *clusterseal.Streams) {
			s.EndTenant("acme", &clusterseal.SealedError{Barrier: clusterseal.TenantBarrier("acme")})
		},
	}
	for name, seal := range cases {
		t.Run(name, func(t *testing.T) {
			probe := &fakeSealedProbe{}
			streams := clusterseal.NewStreams()
			conn := guardedConn(t, probe, streams)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
				t.Fatalf("BEGIN: %v", err)
			}
			streams.EndTenant("globex", &clusterseal.SealedError{Barrier: clusterseal.TenantBarrier("globex")})
			if _, err := conn.Exec(ctx, "SELECT 1"); err != nil {
				t.Fatalf("another tenant's seal reached the session: %v", err)
			}
			seal(probe, streams)
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				_, _ = conn.Exec(ctx, "SELECT 1") // reads the close, or the refusal
				assert.True(c, conn.PgConn().IsClosed(), "the session's connection stayed open after the seal")
			}, 5*time.Second, 20*time.Millisecond, "the session's connection stayed open after the seal")
		})
	}
}
