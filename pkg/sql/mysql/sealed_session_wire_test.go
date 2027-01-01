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

//go:build qrdb_mysql

package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
)

// sealedSessionDB starts a MySQL listener over a locking harness, gated on
// probe and subscribed to streams, and returns one held connection.
func sealedSessionDB(t *testing.T, probe sealedWindowProbe, streams *clusterseal.Streams) (*sql.DB, *sql.Conn) {
	t.Helper()
	h, closeFn, err := sqltest.NewLockingHarness()
	require.NoError(t, err)
	t.Cleanup(closeFn)
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithDatabaseName("qrdb"),
		WithServiceRegistry(h.Registry),
		WithSealedWindowProbe(probe),
		WithSealStreams(streams),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)

	cfg := gomysql.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = srv.Addr()
	cfg.User = "qrdb"
	cfg.DBName = "qrdb"
	cfg.AllowNativePasswords = true
	cfg.Timeout = 30 * time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return db, conn
}

// TestOpenSession_SealClosesTheConnection: a session open across a seal has
// its connection closed by the server, not merely its next statement refused
// -- closing is the only thing that ends what the statement gate never sees:
// a server-side cursor (vitess answers COM_STMT_FETCH itself) or a
// transaction held across the seal. Both ways a seal reaches the listener are
// covered: the node probe (a node-local seal) and the cluster-seal stream
// registry (a cluster seal or cut-off).
func TestOpenSession_SealClosesTheConnection(t *testing.T) {
	cases := map[string]func(*fakeSealedProbe, *clusterseal.Streams){
		"node probe closes": func(p *fakeSealedProbe, _ *clusterseal.Streams) { p.sealed.Store(true) },
		"cluster cut-off ends the session": func(p *fakeSealedProbe, s *clusterseal.Streams) {
			p.sealed.Store(true) // the gate closes first, as the monitor closes it
			s.EndAll(&clusterseal.SealStateUnconfirmedError{})
		},
	}
	for name, seal := range cases {
		t.Run(name, func(t *testing.T) {
			probe := &fakeSealedProbe{}
			streams := clusterseal.NewStreams()
			_, conn := sealedSessionDB(t, probe, streams)
			ctx := context.Background()
			require.NoError(t, conn.PingContext(ctx))
			seal(probe, streams)
			require.EventuallyWithT(t, func(ct *assert.CollectT) {
				// A closed connection reads as driver.ErrBadConn; a refusal
				// on a connection still open does not.
				err := conn.Raw(func(dc any) error {
					return dc.(driver.Pinger).Ping(ctx) //nolint:errcheck // the go-sql-driver connection is a driver.Pinger
				})
				closed := errors.Is(err, driver.ErrBadConn) || errors.Is(err, gomysql.ErrInvalidConn)
				assert.Truef(ct, closed, "the session's connection stayed open after the seal (last: %v)", err)
			}, 5*time.Second, 20*time.Millisecond)
		})
	}
}

// TestOpenTransaction_ClusterSealClosesTheConnection: a transaction held
// across a cluster seal of its tenant ends with its connection -- the session
// is subscribed to the tenant's streams -- so its writes are never committed
// after the seal, and its connection is unusable.
func TestOpenTransaction_ClusterSealClosesTheConnection(t *testing.T) {
	h, closeFn, err := sqltest.NewLockingHarness()
	require.NoError(t, err)
	t.Cleanup(closeFn)
	streams := clusterseal.NewStreams()
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithDatabaseName("qrdb"),
		WithServiceRegistry(h.Registry),
		WithSealStreams(streams),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)

	cfg := gomysql.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = srv.Addr()
	cfg.User = "qrdb"
	cfg.DBName = "qrdb"
	cfg.AllowNativePasswords = true
	cfg.Timeout = 30 * time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.ExecContext(ctx, "CREATE TABLE t (id BIGINT PRIMARY KEY)")
	require.NoError(t, err)
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO t VALUES (1)")
	require.NoError(t, err)

	// The system tenant -- this unauthenticated session's -- is sealed.
	streams.EndTenant("system", &clusterseal.SealedError{Barrier: clusterseal.TenantBarrier("system")})

	refused := assert.Eventually(t, func() bool {
		_, err := tx.ExecContext(ctx, "SELECT 1")
		return err != nil
	}, 5*time.Second, 20*time.Millisecond, "the transaction kept serving after its tenant was sealed")
	if !refused {
		_ = tx.Rollback() // an open transaction would hold the cleanup's Close
		t.FailNow()
	}
	require.Error(t, tx.Commit(), "a transaction held across the seal committed")

	// Nothing of it was written.
	var n int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM t").Scan(&n))
	require.Zero(t, n, "the transaction's write survived the seal")
}
