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
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
)

const l4RelayTestTrustDomain = "cluster.test"

// l4RelayCA returns a cluster CA's pool and a function that issues a node's
// certificate.
func l4RelayCA(t *testing.T) (node func(id string) tls.Certificate, pool *x509.CertPool) {
	t.Helper()
	_, _, caCert, caKey, err := clustertls.GenerateCA(clustertls.CAValidity)
	require.NoError(t, err)
	pool = x509.NewCertPool()
	pool.AddCert(caCert)
	return func(id string) tls.Certificate {
		certPEM, keyPEM, err := clustertls.GenerateNodeCert(caCert, caKey, clustertls.NodeValidity,
			spiffe.NodeURI(l4RelayTestTrustDomain, id))
		require.NoError(t, err)
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		require.NoError(t, err)
		return cert
	}, pool
}

func l4RelayListenerTLS(cert tls.Certificate, pool *x509.CertPool) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.VerifyClientCertIfGiven,
		NextProtos:   []string{"h2", "http/1.1"},
		MinVersion:   tls.VersionTLS13,
	}
}

func l4RelayClientTLS(cert tls.Certificate, pool *x509.CertPool) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		ServerName:   "localhost",
		MinVersion:   tls.VersionTLS13,
	}
}

// l4RelayTLS returns the TLS configurations of two nodes of one cluster, the
// listener's and the dialing peer's, and the cluster CA's pool.
func l4RelayTLS(t *testing.T) (listener, peer *tls.Config, pool *x509.CertPool) {
	t.Helper()
	node, pool := l4RelayCA(t)
	return l4RelayListenerTLS(node("node-1"), pool), l4RelayClientTLS(node("node-2"), pool), pool
}

func startL4RelayServer(t *testing.T, listener *tls.Config, relay *l4relay.Server) *Server {
	t.Helper()
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithTLS(listener), WithL4Relay(relay))
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)
	return srv
}

func l4RelayHeader() l4relay.Header {
	return l4relay.Header{
		Tenant: "acme", ClientAddr: netip.MustParseAddrPort("192.0.2.7:40123"), Target: "rest",
	}
}

// TestServer_L4RelayProtocolReachesTheTunnel pins that the REST listener hands
// a connection that negotiated the relay tunnel's protocol to its relay, past
// the server's request timeouts and beside the HTTP it goes on serving, and
// that a tunnel in use ends with the server.
func TestServer_L4RelayProtocolReachesTheTunnel(t *testing.T) {
	listener, peer, pool := l4RelayTLS(t)
	headers := make(chan l4relay.Header, 1)
	srv := startL4RelayServer(t, listener, &l4relay.Server{
		ClusterCAs: pool, TrustDomain: l4RelayTestTrustDomain,
		Handle: func(_ context.Context, h l4relay.Header, conn net.Conn) {
			headers <- h
			_, _ = io.Copy(conn, conn)
		},
	})

	want := l4RelayHeader()
	conn, err := l4relay.Dial(t.Context(), srv.Addr(), peer, want)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(20*time.Second)))
	_, err = conn.Write([]byte("client bytes"))
	require.NoError(t, err)
	echoed := make([]byte, len("client bytes"))
	_, err = io.ReadFull(conn, echoed)
	require.NoError(t, err)
	assert.Equal(t, "client bytes", string(echoed))
	assert.Equal(t, want, <-headers)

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

// TestServer_L4RelayPeerThatIsNoNodeRefused pins that the listener's relay
// refuses a peer without a node's certificate, which its handshake accepts.
func TestServer_L4RelayPeerThatIsNoNodeRefused(t *testing.T) {
	listener, peer, pool := l4RelayTLS(t)
	srv := startL4RelayServer(t, listener, &l4relay.Server{
		ClusterCAs: pool, TrustDomain: l4RelayTestTrustDomain,
		Handle: func(context.Context, l4relay.Header, net.Conn) { t.Error("a refused peer reached the handler") },
	})
	peer.Certificates = nil
	conn, err := l4relay.Dial(t.Context(), srv.Addr(), peer, l4RelayHeader())
	if err == nil {
		defer func() { _ = conn.Close() }()
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(20*time.Second)))
		_, err = conn.Read(make([]byte, 1))
	}
	require.Error(t, err)
	assert.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the server closes the connection")
}

// TestServer_L4RelayProtocolNotOfferedWithoutARelay pins that a server without
// a relay refuses the tunnel's protocol in the handshake.
func TestServer_L4RelayProtocolNotOfferedWithoutARelay(t *testing.T) {
	listener, peer, _ := l4RelayTLS(t)
	srv := startL4RelayServer(t, listener, nil)
	_, err := l4relay.Dial(t.Context(), srv.Addr(), peer, l4RelayHeader())
	require.ErrorContains(t, err, "no application protocol")
	assert.NotContains(t, srv.clusterProtocols(), l4relay.ProtocolV1)
}
