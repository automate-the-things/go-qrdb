// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build qrdb_mysql

package mysql

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"net"
	"strconv"
	"testing"
	"time"

	vtmysql "github.com/dolthub/vitess/go/mysql"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/rowlock"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
)

// idleTimeoutFixture is one real in-memory store (row locks need one; see
// sqltest.NewLockingHarness) with an `accounts` table, behind two MySQL
// listeners.
type idleTimeoutFixture struct {
	bounded   *sql.DB // on the listener that closes idle connections
	unbounded *sql.DB // on the listener that never does
	addr      string  // of the bounded listener
}

func newIdleTimeoutFixture(t *testing.T, wait time.Duration) *idleTimeoutFixture {
	t.Helper()
	h, closeFn, err := sqltest.NewLockingHarness()
	require.NoError(t, err)
	t.Cleanup(closeFn)
	serve := func(opts ...ServerOption) string {
		srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", append(opts,
			WithDatabaseName("qrdb"),
			WithServiceRegistry(h.Registry),
			WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		)...)
		require.NoError(t, srv.Start())
		t.Cleanup(srv.Stop)
		return srv.Addr()
	}
	open := func(addr string) *sql.DB {
		cfg := gomysql.NewConfig()
		cfg.Net = "tcp"
		cfg.Addr = addr
		cfg.User = "qrdb"
		cfg.DBName = "qrdb"
		cfg.AllowNativePasswords = true
		cfg.Timeout = 30 * time.Second
		db, err := sql.Open("mysql", cfg.FormatDSN())
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	unboundedAddr := serve()
	addr := serve(WithWaitTimeout(wait))
	f := &idleTimeoutFixture{bounded: open(addr), unbounded: open(unboundedAddr), addr: addr}
	_, err = f.unbounded.Exec("CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)")
	require.NoError(t, err)
	_, err = f.unbounded.Exec("INSERT INTO accounts VALUES (1, 100)")
	require.NoError(t, err)
	return f
}

// lockWithCursor connects to the bounded listener, for the binary protocol a
// server-side cursor needs, and opens a cursor on a locking SELECT inside a
// transaction. It fails when the listener closes the connection first.
func (f *idleTimeoutFixture) lockWithCursor(t *testing.T) (*cursorClient, uint32, error) {
	t.Helper()
	host, portStr, err := net.SplitHostPort(f.addr)
	require.NoError(t, err)
	port, err := strconv.Atoi(portStr)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	vc, err := vtmysql.Connect(ctx, &vtmysql.ConnParams{Host: host, Port: port, Uname: "qrdb", DbName: "qrdb"})
	if err != nil {
		return nil, 0, err
	}
	t.Cleanup(vc.Close)
	c := &cursorClient{conn: vc.Conn}
	if err := c.write(append([]byte{0x03}, "BEGIN"...)); err != nil { // COM_QUERY
		return nil, 0, err
	}
	if _, err := c.readOK(); err != nil {
		return nil, 0, err
	}
	stmt, err := c.tryOpenCursor("SELECT id, balance FROM accounts WHERE id = 1 FOR UPDATE",
		vc.Capabilities&vtmysql.CapabilityClientDeprecateEOF != 0)
	return c, stmt, err
}

// requireClosed requires err, from a command on a raw connection, to be the
// connection's end: neither an answer of the server nor a hang.
func requireClosed(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err, "the connection is still open")
	var srvErr *cursorServerError
	require.False(t, errors.As(err, &srvErr), "the server answered: %v", err)
	var netErr net.Error
	if errors.As(err, &netErr) {
		require.False(t, netErr.Timeout(), "the command hung instead of failing: %v", err)
	}
}

// TestWaitTimeout_ActiveConnectionUnaffected: a connection that keeps issuing
// commands more often than sql.wait_timeout is never closed, even once the
// cumulative time since it was opened exceeds the bound.
func TestWaitTimeout_ActiveConnectionUnaffected(t *testing.T) {
	const wait = 300 * time.Millisecond
	conn, err := newIdleTimeoutFixture(t, wait).bounded.Conn(context.Background())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	deadline := time.Now().Add(3 * wait)
	for time.Now().Before(deadline) {
		var one int
		require.NoError(t, conn.QueryRowContext(context.Background(), "SELECT 1").Scan(&one))
		time.Sleep(wait / 4)
	}
}

// TestWaitTimeout_ClosesIdleCursorAndReleasesItsLock: a connection that opens
// a server-side cursor (COM_STMT_EXECUTE with the cursor flag) on a locking
// SELECT and then never issues COM_STMT_FETCH is idle exactly like any other
// connection with no pending command, so sql.wait_timeout closes it and
// releases what its statement held -- demonstrated here by the row lock the
// FOR UPDATE cursor took, which another connection cannot acquire (NOWAIT)
// until the idle cursor's connection is gone. sql.query_timeout does not
// reach this case: the cursor is served entirely inside vitess/go-mysql-server
// without ever reaching the statement gate query_timeout bounds.
func TestWaitTimeout_ClosesIdleCursorAndReleasesItsLock(t *testing.T) {
	const wait = 300 * time.Millisecond
	const nowait = "SELECT * FROM accounts WHERE id = 1 FOR UPDATE NOWAIT"
	f := newIdleTimeoutFixture(t, wait)
	// On the listener without a bound, so it is never the idle connection.
	other := pinned(t, f.unbounded)
	requireReleased := func() {
		t.Helper()
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			assert.NoError(ct, drain(other, nowait), "the idle cursor's lock was never released")
		}, wait+10*time.Second, 20*time.Millisecond)
	}

	// On a slow machine the bound can close the cursor's connection before
	// other has seen its lock. Such an attempt shows nothing about the lock,
	// so it is made again, once nothing of it is left. A lock not held while
	// the connection is open fails the test.
	const attempts = 50
	var c *cursorClient
	var stmt uint32
	for attempt := 1; ; attempt++ {
		require.LessOrEqual(t, attempt, attempts, "the cursor's connection never outlived its first check")
		var err error
		c, stmt, err = f.lockWithCursor(t)
		if err == nil {
			if err = drain(other, nowait); err != nil {
				requireMySQLError(t, err, rowlock.SQLCodeLockNowait)
				break
			}
			_, err = c.fetch(stmt)
		}
		requireClosed(t, err)
		t.Logf("attempt %d: the bound closed the connection too early: %v", attempt, err)
		requireReleased()
	}

	// Never fetch. Once the connection has been idle past wait_timeout, the
	// lock its open cursor held is released, exactly as it is for an
	// abruptly dropped connection (TestMySQLWire_ClosedConnection_ReleasesItsLocks).
	requireReleased()

	// The connection itself is gone, not just the lock it held.
	_, fetchErr := c.fetch(stmt)
	requireClosed(t, fetchErr)
}
