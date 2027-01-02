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
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

const l4RelayTestTrustDomain = "cluster.test"

// l4RelayTLS returns the TLS configurations of two nodes of one cluster, the
// listener's and the dialing peer's, and the cluster CA's pool.
func l4RelayTLS(t *testing.T) (listener, peer *tls.Config, pool *x509.CertPool) {
	t.Helper()
	_, _, caCert, caKey, err := clustertls.GenerateCA(clustertls.CAValidity)
	require.NoError(t, err)
	pool = x509.NewCertPool()
	pool.AddCert(caCert)
	node := func(id string) tls.Certificate {
		certPEM, keyPEM, err := clustertls.GenerateNodeCert(caCert, caKey, clustertls.NodeValidity,
			spiffe.NodeURI(l4RelayTestTrustDomain, id))
		require.NoError(t, err)
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		require.NoError(t, err)
		return cert
	}
	listener = &tls.Config{
		Certificates: []tls.Certificate{node("node-1")},
		ClientCAs:    pool,
		ClientAuth:   tls.VerifyClientCertIfGiven,
		NextProtos:   []string{"h2", "http/1.1"},
		MinVersion:   tls.VersionTLS13,
	}
	peer = &tls.Config{
		Certificates: []tls.Certificate{node("node-2")},
		RootCAs:      pool,
		ServerName:   "localhost",
		MinVersion:   tls.VersionTLS13,
	}
	return listener, peer, pool
}

func startL4RelayServer(t *testing.T, listener *tls.Config, relay *l4relay.Server, opts ...ServerOption) *Server {
	t.Helper()
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		append([]ServerOption{WithTLS(listener), func(s *Server) { s.l4Relay = relay }}, opts...)...)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)
	return srv
}

// l4RelayOf returns the relay of a node of the cluster pool is the CA of.
func l4RelayOf(t *testing.T, pool *x509.CertPool) *l4relay.Server {
	t.Helper()
	relay, err := l4relay.NewServer(pool, l4RelayTestTrustDomain, l4NoneRevoked{})
	require.NoError(t, err)
	return relay
}

// l4NoneRevoked answers that no certificate is revoked.
type l4NoneRevoked struct{}

func (l4NoneRevoked) IsCertRevoked(context.Context, *x509.Certificate) (bool, error) {
	return false, nil
}

// takeL4Tunnels runs handle on each connection relayed to the target of
// l4RelayHeader, one after the other, and closes it when handle returns. It
// returns relay.
func takeL4Tunnels(t *testing.T, relay *l4relay.Server, handle func(conn net.Conn)) *l4relay.Server {
	t.Helper()
	ln := relay.Relayed(l4RelayHeader().Target)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			handle(conn)
			_ = conn.Close()
		}
	}()
	return relay
}

// dialL4Tunnel opens a tunnel to srv as the node peer is the configuration of.
func dialL4Tunnel(t *testing.T, srv *Server, peer *tls.Config, h l4relay.Header) (net.Conn, error) {
	t.Helper()
	return l4RelayOf(t, peer.RootCAs).Dial(t.Context(), srv.Addr(), peer, h)
}

func echoL4Tunnel(conn net.Conn) { _, _ = io.Copy(conn, conn) }

func l4RelayHeader() l4relay.Header {
	return l4relay.Header{
		Tenant: "acme", ClientAddr: netip.MustParseAddrPort("192.0.2.7:40123"), Target: "rest",
	}
}

// TestServer_L4RelayProtocolReachesTheTunnel pins that the REST listener hands
// a connection that negotiated the relay tunnel's protocol to its relay, which
// gives it to the listener that took its target, past the server's request
// timeouts and beside the HTTP it goes on serving, and that a tunnel in use
// ends with the server.
func TestServer_L4RelayProtocolReachesTheTunnel(t *testing.T) {
	listener, peer, pool := l4RelayTLS(t)
	clients := make(chan string, 1)
	srv := startL4RelayServer(t, listener, takeL4Tunnels(t, l4RelayOf(t, pool), func(conn net.Conn) {
		clients <- conn.RemoteAddr().String()
		echoL4Tunnel(conn)
	}))

	want := l4RelayHeader()
	conn, err := dialL4Tunnel(t, srv, peer, want)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(20*time.Second)))
	_, err = conn.Write([]byte("client bytes"))
	require.NoError(t, err)
	echoed := make([]byte, len("client bytes"))
	_, err = io.ReadFull(conn, echoed)
	require.NoError(t, err)
	assert.Equal(t, "client bytes", string(echoed))
	assert.Equal(t, want.ClientAddr.String(), <-clients)

	transport := &http.Transport{TLSClientConfig: peer.Clone(), ForceAttemptHTTP2: true}
	defer transport.CloseIdleConnections()
	resp, err := (&http.Client{Transport: transport, Timeout: 20 * time.Second}).Get("https://" + srv.Addr() + "/healthz")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, 2, resp.ProtoMajor, "a listener with a relay still serves HTTP/2")

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		srv.Stop()
	}()
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	select {
	case <-stopped:
	case <-time.After(20 * time.Second):
		t.Fatal("Stop did not return")
	}
}

// TestServer_L4RelayTunnelOutlivesItsAdmission pins that the time the relay
// gives a peer to open a tunnel does not bound the tunnel: once it has passed,
// bytes still arrive in both directions.
func TestServer_L4RelayTunnelOutlivesItsAdmission(t *testing.T) {
	t.Parallel()
	// What l4relay gives a peer to open a tunnel, and a margin.
	const admission = 10*time.Second + 500*time.Millisecond

	listener, peer, pool := l4RelayTLS(t)
	srv := startL4RelayServer(t, listener, takeL4Tunnels(t, l4RelayOf(t, pool), echoL4Tunnel))
	conn, err := dialL4Tunnel(t, srv, peer, l4RelayHeader())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	requireL4TunnelEchoes(t, conn, "before")
	// The tunnel was admitted before its first echo, so its bound has passed
	// when this has.
	<-time.After(admission)
	requireL4TunnelEchoes(t, conn, "after")
}

// TestServer_L4RelayPeerThatIsNoNodeRefused pins that the listener's relay
// refuses a peer without a node's certificate, which its handshake accepts.
func TestServer_L4RelayPeerThatIsNoNodeRefused(t *testing.T) {
	listener, peer, pool := l4RelayTLS(t)
	srv := startL4RelayServer(t, listener, takeL4Tunnels(t, l4RelayOf(t, pool), func(net.Conn) {
		t.Error("a refused peer reached the listener")
	}))
	// This peer does not check the serving node as Dial does: it writes the
	// header itself.
	peer.Certificates = nil
	peer.NextProtos = l4relay.Protocols
	conn, err := tls.Dial("tcp", srv.Addr(), peer)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	var body []byte
	for _, field := range []string{"acme", "192.0.2.7:40123", "rest", ""} {
		body = append(binary.BigEndian.AppendUint16(body, uint16(len(field))), field...)
	}
	_, err = conn.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(body))), body...))
	requireL4TunnelClosed(t, conn, err)
}

// requireL4TunnelClosed fails unless the server has closed conn or closes it
// now. err is what the last use of conn returned.
func requireL4TunnelClosed(t *testing.T, conn net.Conn, err error) {
	t.Helper()
	if err == nil {
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(20*time.Second)))
		_, err = conn.Read(make([]byte, 1))
	}
	require.Error(t, err)
	assert.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the server closes the connection")
}

// requireL4TunnelEchoes sends payload through a tunnel whose handler returns
// every byte, and reads it back.
func requireL4TunnelEchoes(t *testing.T, conn net.Conn, payload string) {
	t.Helper()
	require.NoError(t, conn.SetDeadline(time.Now().Add(20*time.Second)))
	_, err := conn.Write([]byte(payload))
	require.NoError(t, err)
	echoed := make([]byte, len(payload))
	_, err = io.ReadFull(conn, echoed)
	require.NoError(t, err)
	assert.Equal(t, payload, string(echoed))
}

// TestServer_L4RelayPeerWithoutStandingRefused pins that a node whose last
// judgment was a refusal opens no tunnel, and that the same node opens one once
// a later judgment passed.
func TestServer_L4RelayPeerWithoutStandingRefused(t *testing.T) {
	listener, peer, pool := l4RelayTLS(t)
	reg := peerstanding.NewRegistry()
	handled := make(chan struct{}, 2)
	srv := startL4RelayServer(t, listener, takeL4Tunnels(t, l4RelayOf(t, pool), func(conn net.Conn) {
		handled <- struct{}{}
		_, _ = io.Copy(conn, io.LimitReader(conn, 4))
	}), WithPeerStanding(reg))
	thumbprint := user.ComputeSPKIThumbprint(peer.Certificates[0].Leaf)

	reg.SetStanding(thumbprint, &peerstanding.Refusal{Reason: peerstanding.ReasonStateRejected})
	conn, err := dialL4Tunnel(t, srv, peer, l4RelayHeader())
	if err == nil {
		defer func() { _ = conn.Close() }()
		_, err = conn.Write([]byte("ping"))
	}
	requireL4TunnelClosed(t, conn, err)
	assert.Empty(t, handled, "a peer without standing reached the listener")

	reg.SetStanding(thumbprint, nil)
	conn, err = dialL4Tunnel(t, srv, peer, l4RelayHeader())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	requireL4TunnelEchoes(t, conn, "ping")
}

// TestServer_L4RelayTunnelClosedWithItsPeer pins that closing a peer's
// connections, as is done when it loses its standing, closes its open tunnels.
func TestServer_L4RelayTunnelClosedWithItsPeer(t *testing.T) {
	listener, peer, pool := l4RelayTLS(t)
	reg := peerstanding.NewRegistry()
	srv := startL4RelayServer(t, listener, takeL4Tunnels(t, l4RelayOf(t, pool), echoL4Tunnel), WithPeerStanding(reg))
	conn, err := dialL4Tunnel(t, srv, peer, l4RelayHeader())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	requireL4TunnelEchoes(t, conn, "ping")

	thumbprint := user.ComputeSPKIThumbprint(peer.Certificates[0].Leaf)
	require.NoError(t, reg.Close(thumbprint, errors.New("peer lost its standing")))
	requireL4TunnelClosed(t, conn, nil)
}

// TestServer_L4RelayProtocolNotOfferedWithoutARelay pins that a server without
// a relay refuses the tunnel's protocol in the handshake.
func TestServer_L4RelayProtocolNotOfferedWithoutARelay(t *testing.T) {
	listener, peer, _ := l4RelayTLS(t)
	srv := startL4RelayServer(t, listener, nil)
	_, err := dialL4Tunnel(t, srv, peer, l4RelayHeader())
	require.ErrorContains(t, err, "no application protocol")
	assert.NotContains(t, srv.clusterProtocols(), l4relay.ProtocolV1)
}
