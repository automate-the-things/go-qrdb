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

package l4relay

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// acceptOne returns the next connection of ln.
func acceptOne(t *testing.T, ln net.Listener) net.Conn {
	t.Helper()
	type accepted struct {
		conn net.Conn
		err  error
	}
	next := make(chan accepted, 1)
	go func() {
		conn, err := ln.Accept()
		next <- accepted{conn, err}
	}()
	select {
	case got := <-next:
		require.NoError(t, got.err)
		return got.conn
	case <-time.After(testWait):
		t.Fatal("no connection was relayed")
		return nil
	}
}

// TestTunnel_TargetNobodyTookRefused pins that a tunnel goes to the listener
// its header names and, where no listener took that name, to none.
func TestTunnel_TargetNobodyTookRefused(t *testing.T) {
	ca := newTestCA(t)
	srv := takeNoTunnel(t, ca.server(t))
	addr, served := serveOne(t, t.Context(), ca.serverConfig(t, Protocols...), srv)
	other := testHeader()
	other.Target = "pgsql"
	conn, err := ca.server(t).Dial(t.Context(), addr, ca.dialConfig(ca.node(t)), other)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	var refused *headerError
	require.ErrorAs(t, waitServed(t, served), &refused)
	assert.Contains(t, refused.Error(), `"pgsql"`)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(testWait)))
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

// TestRelayed_ConnReportsClientAddress pins that the connection a listener is
// given names the client, and that closing it ends the tunnel.
func TestRelayed_ConnReportsClientAddress(t *testing.T) {
	ca := newTestCA(t)
	srv := ca.server(t)
	relayed := srv.Relayed("grpc")
	defer func() { _ = relayed.Close() }()
	assert.Equal(t, "l4relay", relayed.Addr().Network())
	assert.Equal(t, "grpc", relayed.Addr().String())

	addr, served := serveOne(t, t.Context(), ca.serverConfig(t, Protocols...), srv)
	tunnel, err := ca.server(t).Dial(t.Context(), addr, ca.dialConfig(ca.node(t)), testHeader())
	require.NoError(t, err)
	defer func() { _ = tunnel.Close() }()
	conn := acceptOne(t, relayed)
	assert.IsType(t, &net.TCPAddr{}, conn.RemoteAddr())
	assert.Equal(t, testHeader().ClientAddr.String(), conn.RemoteAddr().String())

	require.NoError(t, conn.Close())
	require.NoError(t, conn.Close(), "a second close does nothing")
	require.NoError(t, waitServed(t, served))
	require.NoError(t, tunnel.SetReadDeadline(time.Now().Add(testWait)))
	_, err = tunnel.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

// TestRelayed_TargetsAndClose pins which listener a connection is handed to as
// listeners take a target, replace each other and close, and that none is left
// waiting for one that no longer takes the target.
func TestRelayed_TargetsAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := &Server{}
		h := testHeader()
		conn, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		delivered := make(chan error, 1)
		deliver := func(ctx context.Context) {
			go func() { delivered <- srv.deliver(ctx, h, conn) }()
			synctest.Wait() // The delivery waits for an Accept, or has ended.
		}

		assert.False(t, srv.takesTunnels())
		var refused *headerError
		require.ErrorAs(t, srv.deliver(t.Context(), h, conn), &refused)
		assert.Contains(t, refused.Error(), `"grpc"`)

		first := srv.Relayed("grpc")
		assert.True(t, srv.takesTunnels())
		deliver(t.Context())
		second := srv.Relayed("grpc")
		_, err := first.Accept()
		require.ErrorIs(t, err, net.ErrClosed, "the later listener replaces the earlier one")
		require.NoError(t, first.Close())
		got, err := second.Accept()
		require.NoError(t, err, "and is handed the connection that waited for the earlier one")
		require.NoError(t, second.Close())
		synctest.Wait()
		assert.Empty(t, delivered, "a connection accepted before its listener closed goes on")
		require.NoError(t, got.Close())
		require.NoError(t, <-delivered)
		_, err = got.Read(make([]byte, 1))
		require.Error(t, err, "a closed connection reads nothing")
		assert.False(t, srv.takesTunnels())

		third := srv.Relayed("grpc")
		stopped := errors.New("stopped")
		ctx, cancel := context.WithCancelCause(t.Context())
		deliver(ctx)
		cancel(stopped)
		require.ErrorIs(t, <-delivered, stopped)

		deliver(t.Context())
		require.NoError(t, third.Close())
		require.ErrorAs(t, <-delivered, &refused, "a listener that closes leaves no connection waiting")
		_, err = third.Accept()
		require.ErrorIs(t, err, net.ErrClosed)

		// Accepted, and the server of the tunnels ends before the connection.
		fourth := srv.Relayed("grpc")
		defer func() { _ = fourth.Close() }()
		ctx, cancel = context.WithCancelCause(t.Context())
		deliver(ctx)
		_, err = fourth.Accept()
		require.NoError(t, err)
		cancel(stopped)
		require.NoError(t, <-delivered)
	})
}
