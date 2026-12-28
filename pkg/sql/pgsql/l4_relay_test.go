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
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
)

// certIdentity admits every client with a certificate, and passes on the
// certificate it authenticated.
type certIdentity struct{ certs chan []byte }

func (a *certIdentity) Authenticate(ctx context.Context) (*auth.Identity, error) {
	state := auth.TLSStateFromContext(ctx)
	if state == nil || len(state.PeerCertificates) == 0 {
		return nil, auth.ErrNoPeerCertificate
	}
	a.certs <- state.PeerCertificates[0].Raw
	return &auth.Identity{Subject: "alice", TenantID: "acme"}, nil
}

func (a *certIdentity) Name() string { return "test-cert" }

// startRelayNode starts the PostgreSQL server of a relay cluster's node and
// returns its address and the certificates it authenticates clients by.
func startRelayNode(t *testing.T, node *sqltest.RelayNode, opts ...ServerOption) (string, <-chan []byte) {
	t.Helper()
	id := &certIdentity{certs: make(chan []byte, 16)}
	mw := authmw.New(pgAllowAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(id))
	srv := NewServer(&mockKVService{}, nil, "127.0.0.1:0", append([]ServerOption{
		WithDatabaseName("qrdb"),
		WithTLS(node.TLS),
		WithL4Relay(node.Relay),
		WithAuthMiddleware(mw),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}, opts...)...)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)
	return srv.Addr(), id.certs
}

// dialRelay connects a pgx client to addr, over TLS unless clientTLS is nil.
func dialRelay(t *testing.T, addr string, clientTLS *tls.Config) (*pgx.Conn, error) {
	t.Helper()
	mode := "require"
	if clientTLS == nil {
		mode = "disable"
	}
	cfg, err := pgx.ParseConfig("postgres://alice@" + addr + "/qrdb?sslmode=" + mode)
	require.NoError(t, err)
	cfg.TLSConfig = clientTLS
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err == nil {
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
	}
	return conn, err
}

func requireSelectOne(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	var one int
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT 1").Scan(&one))
	require.Equal(t, 1, one)
}

func TestL4Relay_Pg_SSLRequestThenRelay(t *testing.T) {
	cluster := sqltest.NewRelayCluster(t, nil)
	relaying, relayingCerts := startRelayNode(t, cluster.Relaying)
	startRelayNode(t, cluster.Serving)

	conn, err := dialRelay(t, relaying, cluster.Client)
	require.NoError(t, err)
	requireSelectOne(t, conn)

	state := conn.PgConn().Conn().(*tls.Conn).ConnectionState()
	require.Equal(t, cluster.Serving.Leaf(), state.PeerCertificates[0].Raw)
	require.NotEqual(t, cluster.Relaying.Leaf(), state.PeerCertificates[0].Raw)
	require.Equal(t, int32(1), cluster.Serving.Handshakes.Load())
	require.Zero(t, cluster.Relaying.Handshakes.Load())
	require.Empty(t, relayingCerts)
}

func TestL4Relay_Pg_ServingNodeSeesClientCertificate(t *testing.T) {
	cluster := sqltest.NewRelayCluster(t, nil)
	relaying, _ := startRelayNode(t, cluster.Relaying)
	serving, certs := startRelayNode(t, cluster.Serving)

	conn, err := dialRelay(t, relaying, cluster.Client)
	require.NoError(t, err)
	client := <-cluster.Serving.Clients
	require.Equal(t, cluster.Client.Certificates[0].Certificate[0], client.Cert)
	require.Equal(t, conn.PgConn().Conn().LocalAddr().String(), client.RemoteAddr)
	require.Equal(t, client.Cert, <-certs, "the listener authenticates another certificate")

	// A client that comes to the serving node itself is under its own decision,
	// which refuses; the relayed one was not asked about again.
	_, err = dialRelay(t, serving, cluster.Client)
	require.ErrorContains(t, err, "unrecognized name")
	requireSelectOne(t, conn)
}

func TestL4Relay_Pg_PlainStartupHandledLocally(t *testing.T) {
	// The decision refuses every client it is asked about, with a TLS alert. A
	// client that starts no TLS is not one of them: the listener, which demands
	// a certificate, ends its connection without a byte, relay or no relay.
	cluster := sqltest.NewRelayCluster(t, &l4relay.Decision{})
	for name, opts := range map[string][]ServerOption{
		"relay":    nil,
		"no relay": {WithL4Relay(nil)},
	} {
		t.Run(name, func(t *testing.T) {
			addr, _ := startRelayNode(t, cluster.Relaying, opts...)
			_, err := dialRelay(t, addr, nil)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)

			conn, err := net.Dial("tcp", addr)
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetDeadline(time.Now().Add(30*time.Second)))
			_, err = conn.Write([]byte("\x00\x00\x00\x14\x00\x03\x00\x00user\x00alice\x00\x00"))
			require.NoError(t, err)
			answer, err := io.ReadAll(conn)
			require.NoError(t, err)
			require.Empty(t, answer)
		})
	}

	// A client that does start TLS here gets the relay's answer.
	addr, _ := startRelayNode(t, cluster.Relaying)
	_, err := dialRelay(t, addr, cluster.Client)
	require.ErrorContains(t, err, "unrecognized name")
	require.Zero(t, cluster.Relaying.Handshakes.Load())
}

// TestL4Relay_Pg_LocalTenant proves a client of a tenant this node serves
// reaches the node's own TLS.
func TestL4Relay_Pg_LocalTenant(t *testing.T) {
	cluster := sqltest.NewRelayCluster(t, &l4relay.Decision{Local: true})
	addr, certs := startRelayNode(t, cluster.Relaying)
	conn, err := dialRelay(t, addr, cluster.Client)
	require.NoError(t, err)
	requireSelectOne(t, conn)
	require.Equal(t, cluster.Client.Certificates[0].Certificate[0], <-certs)
	require.Equal(t, int32(1), cluster.Relaying.Handshakes.Load())
}

// sameAddrListener accepts connections that all report one remote address, as
// a relayed connection and a direct one can.
type sameAddrListener struct{ conns chan net.Conn }

type sameAddrConn struct{ net.Conn }

func (sameAddrConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 4000}
}

func (l *sameAddrListener) Accept() (net.Conn, error) { return sameAddrConn{<-l.conns}, nil }
func (l *sameAddrListener) Close() error              { return nil }
func (l *sameAddrListener) Addr() net.Addr            { return &net.TCPAddr{} }

func TestTrackingListener_ConnectionsOfOneAddress(t *testing.T) {
	inner := &sameAddrListener{conns: make(chan net.Conn, 2)}
	l := &trackingListener{Listener: inner}
	accept := func() (accepted, client net.Conn) {
		client, server := net.Pipe()
		t.Cleanup(func() { _ = client.Close() })
		inner.conns <- server
		accepted, err := l.Accept()
		require.NoError(t, err)
		return accepted, client
	}
	first, firstClient := accept()
	second, secondClient := accept()
	require.Equal(t, "192.0.2.1:4000", first.RemoteAddr().String())
	require.Equal(t, first.RemoteAddr().String(), second.RemoteAddr().String())

	a := NewAuthenticator(nil)
	firstState, secondState := &tls.ConnectionState{ServerName: "first"}, &tls.ConnectionState{ServerName: "second"}
	a.StoreTLSState(first.RemoteAddr(), firstState)
	a.StoreTLSState(second.RemoteAddr(), secondState)
	a.ClearTLSState(connKey(second.RemoteAddr()))
	got, ok := a.tlsState.Load(connKey(first.RemoteAddr()))
	require.True(t, ok)
	require.Same(t, firstState, got)
	_, ok = a.tlsState.Load(connKey(second.RemoteAddr()))
	require.False(t, ok)

	// Closing by address closes that connection alone.
	l.closeConn(second.RemoteAddr())
	_, err := secondClient.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	go func() { _, _ = first.Write([]byte("x")) }()
	_, err = firstClient.Read(make([]byte, 1))
	require.NoError(t, err)
}
