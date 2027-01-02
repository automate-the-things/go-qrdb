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
	"net/http/httptrace"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
)

const l4RelayTestWait = 20 * time.Second

// l4RelayNode is one node: a REST server with cluster TLS and a relay.
type l4RelayNode struct {
	*Server
	// leaf is the certificate the node's listener presents.
	leaf []byte
	// handshakes counts the connections the listener's own TLS was handed.
	handshakes atomic.Int32
	// requests carries what the node's handler saw of each request.
	requests chan l4RelayRequest
}

type l4RelayRequest struct {
	remoteAddr string
	clientCert []byte
}

// l4RelayDecision decides one way for every name.
type l4RelayDecision l4relay.Decision

func (d l4RelayDecision) Decide(context.Context, string) l4relay.Decision {
	return l4relay.Decision(d)
}

func startL4RelayNode(t *testing.T, cert tls.Certificate, pool *x509.CertPool, decider l4relay.Decider) *l4RelayNode {
	t.Helper()
	node := &l4RelayNode{leaf: cert.Certificate[0], requests: make(chan l4RelayRequest, 16)}
	cfg := l4RelayListenerTLS(cert, pool)
	cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		node.handshakes.Add(1)
		return nil, nil
	}
	node.Server = NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTLS(cfg),
		WithL4Relay(&l4relay.Server{ClusterCAs: pool, TrustDomain: l4RelayTestTrustDomain, Decider: decider}))
	next := node.server.Handler
	node.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen := l4RelayRequest{remoteAddr: r.RemoteAddr}
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			seen.clientCert = r.TLS.PeerCertificates[0].Raw
		}
		node.requests <- seen
		next.ServeHTTP(w, r)
	})
	require.NoError(t, node.Start())
	t.Cleanup(node.Stop)
	return node
}

// startL4RelayPair starts a serving node, whose own decider would refuse the
// client, and a node that relays every client to it.
func startL4RelayPair(t *testing.T) (relaying, serving *l4RelayNode, client *tls.Config) {
	t.Helper()
	issue, pool := l4RelayCA(t)
	serving = startL4RelayNode(t, issue("node-1"), pool, l4RelayDecision{})
	relaying = startL4RelayNode(t, issue("node-2"), pool, l4RelayDecision{
		Tenant: "acme", Nodes: []string{serving.Addr()},
	})
	return relaying, serving, l4RelayClientTLS(issue("client"), pool)
}

// startL4RelayAlone starts one node that decides d for every client.
func startL4RelayAlone(t *testing.T, d l4RelayDecision) (*l4RelayNode, *tls.Config) {
	t.Helper()
	issue, pool := l4RelayCA(t)
	return startL4RelayNode(t, issue("node-1"), pool, d), l4RelayClientTLS(issue("client"), pool)
}

// l4RelayGet requests addr's health over HTTP/2 and returns the certificate the
// client was shown and the client's own address.
func l4RelayGet(t *testing.T, addr string, client *tls.Config) (serverCert []byte, clientAddr string) {
	t.Helper()
	transport := &http.Transport{TLSClientConfig: client.Clone(), ForceAttemptHTTP2: true}
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), l4RelayTestWait)
	defer cancel()
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(c httptrace.GotConnInfo) { clientAddr = c.Conn.LocalAddr().String() },
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+"/health", nil)
	require.NoError(t, err)
	resp, err := (&http.Client{Transport: transport}).Do(req)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, 2, resp.ProtoMajor)
	return resp.TLS.PeerCertificates[0].Raw, clientAddr
}

// l4RelayHandshake returns the error of a client's handshake with addr.
func l4RelayHandshake(t *testing.T, addr string, client *tls.Config) error {
	t.Helper()
	dialer := &tls.Dialer{NetDialer: &net.Dialer{Timeout: l4RelayTestWait}, Config: client}
	ctx, cancel := context.WithTimeout(t.Context(), l4RelayTestWait)
	defer cancel()
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err == nil {
		_ = conn.Close()
	}
	return err
}

// TestL4Relay_REST_ServingNodeSeesClientCertificate pins that the serving
// node's REST handler sees a relayed client's own certificate and address.
func TestL4Relay_REST_ServingNodeSeesClientCertificate(t *testing.T) {
	relaying, serving, client := startL4RelayPair(t)
	_, clientAddr := l4RelayGet(t, relaying.Addr(), client)
	seen := <-serving.requests
	assert.Equal(t, client.Certificates[0].Certificate[0], seen.clientCert)
	assert.Equal(t, clientAddr, seen.remoteAddr)
	assert.Empty(t, relaying.requests, "the relaying node served nothing")
}

// TestL4Relay_REST_RelayTerminatesNoTLS pins that the client's TLS ends at the
// serving node: the client is shown that node's certificate, and the relaying
// node's own TLS is handed no connection.
func TestL4Relay_REST_RelayTerminatesNoTLS(t *testing.T) {
	relaying, serving, client := startL4RelayPair(t)
	serverCert, _ := l4RelayGet(t, relaying.Addr(), client)
	assert.Equal(t, serving.leaf, serverCert)
	assert.NotEqual(t, relaying.leaf, serverCert)
	assert.Zero(t, relaying.handshakes.Load())
	assert.EqualValues(t, 2, serving.handshakes.Load(), "the tunnel's and the client's")
}

// TestL4Relay_REST_LocalNameServedAsToday pins that a name the decider keeps
// here is served by this node's own TLS and handler.
func TestL4Relay_REST_LocalNameServedAsToday(t *testing.T) {
	node, client := startL4RelayAlone(t, l4RelayDecision{Local: true})
	serverCert, clientAddr := l4RelayGet(t, node.Addr(), client)
	assert.Equal(t, node.leaf, serverCert)
	assert.EqualValues(t, 1, node.handshakes.Load())
	seen := <-node.requests
	assert.Equal(t, client.Certificates[0].Certificate[0], seen.clientCert)
	assert.Equal(t, clientAddr, seen.remoteAddr)
}

// TestL4Relay_REST_RefusedNameGetsAlert pins that a client whose server name
// belongs to no tenant gets the alert unrecognized_name, with no TLS ended here.
func TestL4Relay_REST_RefusedNameGetsAlert(t *testing.T) {
	node, client := startL4RelayAlone(t, l4RelayDecision{})
	require.ErrorContains(t, l4RelayHandshake(t, node.Addr(), client), "unrecognized name")
	assert.Zero(t, node.handshakes.Load())
}

// TestL4Relay_REST_NoServingNodeGetsAlert pins that a client whose tenant's
// serving nodes are all gone gets the alert internal_error, with no TLS ended
// here.
func TestL4Relay_REST_NoServingNodeGetsAlert(t *testing.T) {
	relaying, serving, client := startL4RelayPair(t)
	serving.Stop()
	require.ErrorContains(t, l4RelayHandshake(t, relaying.Addr(), client), "internal error")
	assert.Zero(t, relaying.handshakes.Load())
}

// TestL4Relay_REST_SlowHelloDoesNotHoldAccept pins that clients that send no
// ClientHello, or stop within it, hold up no other client.
func TestL4Relay_REST_SlowHelloDoesNotHoldAccept(t *testing.T) {
	node, client := startL4RelayAlone(t, l4RelayDecision{Local: true})
	for _, sent := range []string{"", "", "\x16", "\x16\x03\x01\x02\x00\x01"} {
		conn, err := net.Dial("tcp", node.Addr())
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		_, err = io.WriteString(conn, sent)
		require.NoError(t, err)
	}
	start := time.Now()
	l4RelayGet(t, node.Addr(), client)
	assert.Less(t, time.Since(start), 3*time.Second)
	assert.EqualValues(t, 1, node.handshakes.Load())
}

// TestL4Relay_REST_StopEndsRelays pins that a relayed connection ends when
// either node's server stops.
func TestL4Relay_REST_StopEndsRelays(t *testing.T) {
	for name, stop := range map[string]func(relaying, serving *l4RelayNode){
		"relaying node": func(relaying, _ *l4RelayNode) { relaying.Stop() },
		"serving node":  func(_, serving *l4RelayNode) { serving.Stop() },
	} {
		t.Run(name, func(t *testing.T) {
			relaying, serving, client := startL4RelayPair(t)
			client.NextProtos = []string{"http/1.1"}
			conn, err := tls.Dial("tcp", relaying.Addr(), client)
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetDeadline(time.Now().Add(l4RelayTestWait)))
			_, err = io.WriteString(conn, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
			require.NoError(t, err)
			<-serving.requests
			stopped := make(chan struct{})
			go func() { defer close(stopped); stop(relaying, serving) }()
			_, err = io.Copy(io.Discard, conn)
			require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the connection was not ended")
			<-stopped
		})
	}
}
