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
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/credentials"

	"github.com/jeremyhahn/go-qrdb/pkg/api/connlimit"
)

// testName is the server name of every client here: the test CA's leaves carry
// it.
const testName = "localhost"

type decideFunc func(ctx context.Context, name string) Decision

func (f decideFunc) Decide(ctx context.Context, name string) Decision { return f(ctx, name) }

// always decides d for testName and refuses every other name.
func always(d Decision) decideFunc {
	return func(_ context.Context, name string) Decision {
		if name != testName {
			return Decision{}
		}
		return d
	}
}

func neverAsked(t *testing.T) decideFunc {
	return func(_ context.Context, name string) Decision {
		t.Errorf("the decider was asked for %q", name)
		return Decision{}
	}
}

func listenTCP(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

// serveTunnels starts a node that accepts tunnels for srv and returns its
// address.
func serveTunnels(t *testing.T, ca *testCA, srv *Server) string {
	t.Helper()
	ln, cfg := listenTCP(t), ca.serverConfig(t, Protocols...)
	srv.ClusterCAs, srv.TrustDomain = ca.pool(), testTrustDomain
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _ = srv.ServeConn(t.Context(), tls.Server(conn, cfg)) }()
		}
	}()
	return ln.Addr().String()
}

// relayFrom starts a node whose "rest" listener relays as decider says.
func relayFrom(t *testing.T, ctx context.Context, ca *testCA, decider Decider) net.Listener {
	t.Helper()
	srv := &Server{ClusterCAs: ca.pool(), TrustDomain: testTrustDomain, Decider: decider}
	ln := srv.Listener(ctx, listenTCP(t), "rest", ca.serverConfig(t))
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

func acceptOne(t *testing.T, ln net.Listener) net.Conn {
	t.Helper()
	type accepted struct {
		conn net.Conn
		err  error
	}
	got := make(chan accepted, 1)
	go func() {
		conn, err := ln.Accept()
		got <- accepted{conn, err}
	}()
	select {
	case a := <-got:
		require.NoError(t, a.err)
		t.Cleanup(func() { _ = a.conn.Close() })
		require.NoError(t, a.conn.SetDeadline(time.Now().Add(testWait)))
		return a.conn
	case <-time.After(testWait):
		t.Fatal("no connection was accepted")
		return nil
	}
}

// dialClient starts a client's handshake with addr and delivers its outcome.
func dialClient(t *testing.T, ca *testCA, addr string) (*tls.Conn, <-chan error) {
	t.Helper()
	raw, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = raw.Close() })
	require.NoError(t, raw.SetDeadline(time.Now().Add(testWait)))
	cfg := ca.dialConfig()
	cfg.ServerName, cfg.NextProtos = testName, []string{"h2"}
	client := tls.Client(raw, cfg)
	done := make(chan error, 1)
	go func() { done <- client.HandshakeContext(t.Context()) }()
	return client, done
}

// echoOnce serves one client on conn and checks that bytes pass both ways.
func echoOnce(t *testing.T, conn net.Conn, client *tls.Conn, handshake <-chan error) {
	t.Helper()
	go func() { _, _ = io.Copy(conn, conn) }()
	require.NoError(t, <-handshake)
	_, err := client.Write([]byte("ping"))
	require.NoError(t, err)
	got := make([]byte, 4)
	_, err = io.ReadFull(client, got)
	require.NoError(t, err)
	assert.Equal(t, "ping", string(got))
}

// TestListener_RelayedConnReportsClientAddress pins that the serving node's
// listener reports the client's address for a relayed connection and not the
// relaying node's, and that its own certificate reaches the client.
func TestListener_RelayedConnReportsClientAddress(t *testing.T) {
	ca := newTestCA(t)
	serving := &Server{}
	relayed := serving.Relayed("rest")
	assert.Equal(t, "l4relay", relayed.Addr().Network())
	assert.Equal(t, "rest", relayed.Addr().String())
	node := serveTunnels(t, ca, serving)
	servingTLS := ca.serverConfig(t, "h2")

	ln := relayFrom(t, t.Context(), ca, always(Decision{Tenant: "acme", Nodes: []string{node}}))
	client, handshake := dialClient(t, ca, ln.Addr().String())
	conn := acceptOne(t, relayed)
	assert.Equal(t, client.LocalAddr().String(), conn.RemoteAddr().String())
	assert.IsType(t, &net.TCPAddr{}, conn.RemoteAddr())

	server := tls.Server(conn, servingTLS)
	echoOnce(t, server, client, handshake)
	assert.Equal(t, servingTLS.Certificates[0].Certificate[0], client.ConnectionState().PeerCertificates[0].Raw)

	require.NoError(t, conn.Close())
	require.NoError(t, conn.Close(), "a second close does nothing")
	_, err := client.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

// TestListener_ServingNodeNeverRelaysARelayedConn pins that a serving node
// whose own decider would send the tenant elsewhere still serves a connection
// that was relayed to it, on a REST and on a gRPC listener, and with the
// per-peer cap's wrapper around the connection.
func TestListener_ServingNodeNeverRelaysARelayedConn(t *testing.T) {
	ca := newTestCA(t)
	serving := &Server{Decider: neverAsked(t)}
	rest := serving.Relayed("rest")
	node := serveTunnels(t, ca, serving)
	ln := relayFrom(t, t.Context(), ca, always(Decision{Tenant: "acme", Nodes: []string{node}}))

	t.Run("accept path", func(t *testing.T) {
		client, handshake := dialClient(t, ca, ln.Addr().String())
		echoOnce(t, tls.Server(acceptOne(t, rest), ca.serverConfig(t, "h2")), client, handshake)
	})

	t.Run("gRPC credentials", func(t *testing.T) {
		cfg := ca.serverConfig(t, "h2")
		creds := serving.Credentials(t.Context(), credentials.NewTLS(cfg), "rest", cfg).Clone()
		client, handshake := dialClient(t, ca, ln.Addr().String())
		raw := acceptOne(t, connlimit.New(rest, 4))
		assert.True(t, isRelayed(raw))
		conn, _, err := creds.ServerHandshake(raw)
		require.NoError(t, err)
		echoOnce(t, conn, client, handshake)
	})
}

// TestListener_ServesHere pins the connections that stay on this node with
// every byte the client sent: a name the decider keeps, no name, and bytes that
// are no ClientHello. Only the first is the decider's to answer.
func TestListener_ServesHere(t *testing.T) {
	ca := newTestCA(t)

	t.Run("local name", func(t *testing.T) {
		ln := relayFrom(t, t.Context(), ca, always(Decision{Local: true}))
		client, handshake := dialClient(t, ca, ln.Addr().String())
		echoOnce(t, tls.Server(acceptOne(t, ln), ca.serverConfig(t, "h2")), client, handshake)
	})

	t.Run("no name", func(t *testing.T) {
		ln := relayFrom(t, t.Context(), ca, neverAsked(t))
		raw, err := net.Dial("tcp", ln.Addr().String())
		require.NoError(t, err)
		defer func() { _ = raw.Close() }()
		cfg := ca.dialConfig()
		cfg.ServerName = "127.0.0.1"
		client := tls.Client(raw, cfg)
		handshake := make(chan error, 1)
		go func() { handshake <- client.HandshakeContext(t.Context()) }()
		echoOnce(t, tls.Server(acceptOne(t, ln), ca.serverConfig(t)), client, handshake)
	})

	t.Run("not TLS", func(t *testing.T) {
		ln := relayFrom(t, t.Context(), ca, neverAsked(t))
		raw, err := net.Dial("tcp", ln.Addr().String())
		require.NoError(t, err)
		const request = "GET / HTTP/1.1\r\n\r\n"
		_, err = raw.Write([]byte(request))
		require.NoError(t, err)
		require.NoError(t, raw.Close())
		got, err := io.ReadAll(acceptOne(t, ln))
		require.NoError(t, err)
		assert.Equal(t, request, string(got))
	})
}

// TestListener_RefusalAlerts pins the alert a client gets for a connection no
// node serves, and that it never reaches Accept.
func TestListener_RefusalAlerts(t *testing.T) {
	ca := newTestCA(t)
	gone := listenTCP(t)
	require.NoError(t, gone.Close())
	noListener := serveTunnels(t, ca, &Server{})
	otherListener := &Server{}
	other := otherListener.Relayed("grpc")
	defer func() { _ = other.Close() }()
	wrongTarget := serveTunnels(t, ca, otherListener)
	foreign := serveTunnels(t, newTestCA(t), &Server{})

	tests := map[string]struct {
		decision Decision
		change   func(*Server) *tls.Config
		alert    string
	}{
		"name of no tenant":                 {alert: "unrecognized name"},
		"no serving node":                   {decision: Decision{Tenant: "acme"}, alert: "internal error"},
		"serving node gone":                 {decision: Decision{Tenant: "acme", Nodes: []string{gone.Addr().String()}}, alert: "internal error"},
		"serving node takes no tunnel":      {decision: Decision{Tenant: "acme", Nodes: []string{noListener}}, alert: "internal error"},
		"serving node without the listener": {decision: Decision{Tenant: "acme", Nodes: []string{wrongTarget}}, alert: "internal error"},
		"serving node of another cluster":   {decision: Decision{Tenant: "acme", Nodes: []string{foreign}}, alert: "internal error"},
		"no cluster CA": {
			decision: Decision{Tenant: "acme", Nodes: []string{wrongTarget}}, alert: "internal error",
			change: func(s *Server) *tls.Config { s.ClusterCAs = nil; return ca.serverConfig(t) },
		},
		"no TLS configuration": {
			decision: Decision{Tenant: "acme", Nodes: []string{wrongTarget}}, alert: "internal error",
			change: func(*Server) *tls.Config { return nil },
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			srv := &Server{ClusterCAs: ca.pool(), TrustDomain: testTrustDomain, Decider: always(tc.decision)}
			cfg := ca.serverConfig(t)
			if tc.change != nil {
				cfg = tc.change(srv)
			}
			ln := srv.Listener(t.Context(), listenTCP(t), "rest", cfg)
			go func() {
				if conn, err := ln.Accept(); err == nil {
					t.Error("a refused connection was accepted")
					_ = conn.Close()
				}
			}()
			_, handshake := dialClient(t, ca, ln.Addr().String())
			require.ErrorContains(t, <-handshake, tc.alert)
			require.NoError(t, ln.Close())
		})
	}
}

// TestListener_TriesTheNextServingNode pins that a node that is gone and one
// that accepts and never answers each lead to the next, with the client's bytes
// intact.
func TestListener_TriesTheNextServingNode(t *testing.T) {
	ca := newTestCA(t)
	gone := listenTCP(t)
	require.NoError(t, gone.Close())
	silent := listenTCP(t)
	serving := &Server{}
	relayed := serving.Relayed("rest")
	node := serveTunnels(t, ca, serving)

	ln := relayFrom(t, t.Context(), ca, always(Decision{
		Tenant: "acme", Nodes: []string{gone.Addr().String(), silent.Addr().String(), node},
	}))
	client, handshake := dialClient(t, ca, ln.Addr().String())
	echoOnce(t, tls.Server(acceptOne(t, relayed), ca.serverConfig(t, "h2")), client, handshake)
}

// TestListener_EndOfContext pins that the context ends a connection at every
// stage: the hello outstanding, the serving node's answer outstanding, and
// relayed.
func TestListener_EndOfContext(t *testing.T) {
	ca := newTestCA(t)
	serving := &Server{}
	relayed := serving.Relayed("rest")
	node := serveTunnels(t, ca, serving)
	decider := always(Decision{Tenant: "acme", Nodes: []string{node}})

	t.Run("before the hello", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		ln := relayFrom(t, ctx, ca, decider)
		raw, err := net.Dial("tcp", ln.Addr().String())
		require.NoError(t, err)
		defer func() { _ = raw.Close() }()
		require.NoError(t, raw.SetDeadline(time.Now().Add(testWait)))
		cancel()
		_, err = raw.Read(make([]byte, 1))
		require.Error(t, err)
		require.NotErrorIs(t, err, context.DeadlineExceeded)
		var timeout net.Error
		assert.False(t, errors.As(err, &timeout) && timeout.Timeout(), "the listener closes the connection")
	})

	t.Run("while deciding", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		ln := relayFrom(t, ctx, ca, decideFunc(func(context.Context, string) Decision {
			cancel()
			return Decision{Local: true}
		}))
		_, handshake := dialClient(t, ca, ln.Addr().String())
		require.Error(t, <-handshake)
	})

	t.Run("before the answer", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		ln := relayFrom(t, ctx, ca, decider)
		_, handshake := dialClient(t, ca, ln.Addr().String())
		_ = acceptOne(t, relayed) // Never answers.
		cancel()
		require.Error(t, <-handshake)
	})

	t.Run("relayed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		ln := relayFrom(t, ctx, ca, decider)
		client, handshake := dialClient(t, ca, ln.Addr().String())
		echoOnce(t, tls.Server(acceptOne(t, relayed), ca.serverConfig(t, "h2")), client, handshake)
		require.NoError(t, ln.Close())
		_, err := client.Write([]byte("x"))
		require.NoError(t, err, "closing the listener leaves a relayed connection")
		_, err = client.Read(make([]byte, 1))
		require.NoError(t, err)
		cancel()
		_, err = client.Read(make([]byte, 1))
		require.Error(t, err)
	})
}

// scriptedListener returns the errors it is given, then waits for its close.
type scriptedListener struct {
	net.Listener
	errs chan error
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	if err, ok := <-l.errs; ok {
		return nil, err
	}
	return nil, net.ErrClosed
}

// TestListener_AcceptErrors pins that an error of the inner listener reaches
// the server that accepts, and that the listener goes on after it.
func TestListener_AcceptErrors(t *testing.T) {
	errFull := errors.New("too many open files")
	inner := &scriptedListener{Listener: listenTCP(t), errs: make(chan error, 2)}
	inner.errs <- errFull
	inner.errs <- errFull
	ln := (&Server{Decider: neverAsked(t)}).Listener(t.Context(), inner, "rest", nil)
	for range 2 {
		_, err := ln.Accept()
		require.ErrorIs(t, err, errFull)
	}
	close(inner.errs)
	_, err := ln.Accept()
	require.ErrorIs(t, err, net.ErrClosed)
}

// TestListener_CloseReleasesWaiters pins that Close ends what waits for an
// Accept that will not come: an error, and a connection to serve here.
func TestListener_CloseReleasesWaiters(t *testing.T) {
	ca := newTestCA(t)
	inner := &scriptedListener{Listener: listenTCP(t), errs: make(chan error, 1)}
	l := &listener{Listener: inner, errs: make(chan error), done: make(chan struct{})}
	inner.errs <- errors.New("too many open files")
	ran := make(chan struct{})
	go func() { defer close(ran); l.run() }()
	require.NoError(t, l.Close())
	select {
	case <-ran:
	case <-time.After(testWait):
		t.Fatal("the accept loop did not end")
	}

	asked := make(chan struct{})
	ln := relayFrom(t, t.Context(), ca, decideFunc(func(context.Context, string) Decision {
		close(asked)
		return Decision{Local: true}
	}))
	_, handshake := dialClient(t, ca, ln.Addr().String())
	<-asked
	require.NoError(t, ln.Close())
	require.Error(t, <-handshake)
}

// TestListener_WithoutDecider pins that a server without a decider leaves the
// listener and the credentials as they are.
func TestListener_WithoutDecider(t *testing.T) {
	srv, inner := &Server{}, listenTCP(t)
	assert.Same(t, inner, srv.Listener(t.Context(), inner, "rest", nil))
	creds := credentials.NewTLS(nil)
	assert.Same(t, creds, srv.Credentials(t.Context(), creds, "grpc", nil))
}

// TestRelayed_TargetsAndClose pins which listener a tunnel goes to: the last
// one opened for its target, until that one is closed.
func TestRelayed_TargetsAndClose(t *testing.T) {
	srv := &Server{}
	h := testHeader()
	conn, peer := tcpPair(t)
	defer func() { _ = peer.Close() }()

	assert.False(t, srv.takesTunnels())
	var refused *headerError
	require.ErrorAs(t, srv.deliver(t.Context(), h, conn), &refused)
	assert.Contains(t, refused.Error(), `"grpc"`)

	first, second := srv.Relayed("grpc"), srv.Relayed("grpc")
	assert.True(t, srv.takesTunnels())
	require.NoError(t, first.Close())
	_, err := first.Accept()
	require.ErrorIs(t, err, net.ErrClosed)

	delivered := make(chan error, 1)
	go func() { delivered <- srv.deliver(t.Context(), h, conn) }()
	got := acceptOne(t, second)
	assert.Equal(t, h.ClientAddr.String(), got.RemoteAddr().String())
	require.NoError(t, got.Close())
	require.NoError(t, <-delivered)
	_, err = got.Read(make([]byte, 1))
	require.Error(t, err, "a closed connection reads nothing")

	stopped := errors.New("stopped")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(stopped)
	require.ErrorIs(t, srv.deliver(ctx, h, conn), stopped)

	go func() { delivered <- srv.deliver(t.Context(), h, conn) }()
	time.Sleep(20 * time.Millisecond) // The delivery waits for an Accept.
	require.NoError(t, second.Close())
	require.Error(t, <-delivered)
	assert.False(t, srv.takesTunnels())
}

// TestCredentials_ServerHandshake pins what a gRPC server is told: a
// connection served here is handshaken, a relayed one was dispatched, and a
// refused one is an error.
func TestCredentials_ServerHandshake(t *testing.T) {
	ca := newTestCA(t)
	serving := &Server{}
	relayed := serving.Relayed("grpc")
	node := serveTunnels(t, ca, serving)
	var asked atomic.Int32
	handshake := func(t *testing.T, d Decision) (net.Conn, error, *tls.Conn, <-chan error) {
		t.Helper()
		cfg := ca.serverConfig(t, "h2")
		srv := &Server{ClusterCAs: ca.pool(), TrustDomain: testTrustDomain, Decider: decideFunc(func(context.Context, string) Decision {
			asked.Add(1)
			return d
		})}
		ln := listenTCP(t)
		client, done := dialClient(t, ca, ln.Addr().String())
		conn, _, err := srv.Credentials(t.Context(), credentials.NewTLS(cfg), "grpc", cfg).ServerHandshake(acceptOne(t, ln))
		return conn, err, client, done
	}

	t.Run("local", func(t *testing.T) {
		conn, err, client, done := handshake(t, Decision{Local: true})
		require.NoError(t, err)
		echoOnce(t, conn, client, done)
	})
	t.Run("relayed", func(t *testing.T) {
		served := make(chan net.Conn, 1)
		go func() {
			if conn, err := relayed.Accept(); err == nil {
				server := tls.Server(conn, ca.serverConfig(t, "h2"))
				_ = server.HandshakeContext(t.Context())
				served <- server
			}
		}()
		conn, err, client, done := handshake(t, Decision{Tenant: "acme", Nodes: []string{node}})
		require.ErrorIs(t, err, credentials.ErrConnDispatched)
		assert.Nil(t, conn)
		echoOnce(t, <-served, client, done)
	})
	t.Run("refused", func(t *testing.T) {
		_, err, _, done := handshake(t, Decision{})
		require.ErrorIs(t, err, errNameRefused)
		require.ErrorContains(t, <-done, "unrecognized name")
	})
	assert.EqualValues(t, 3, asked.Load())
}

// TestAddrPort pins the address a header carries: an IPv4 client of a
// dual-stack listener is IPv4, and an address that is not TCP is none.
func TestAddrPort(t *testing.T) {
	assert.Equal(t, netip.MustParseAddrPort("192.0.2.7:1"), addrPort(&net.TCPAddr{IP: net.ParseIP("::ffff:192.0.2.7"), Port: 1}))
	assert.False(t, addrPort(&net.UnixAddr{Name: "x"}).IsValid())
}
