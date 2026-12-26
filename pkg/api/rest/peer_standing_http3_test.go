// Copyright (c) 2026 Jeremy Hahn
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

package rest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// withPeerConns makes the server keep its HTTP/3 connections in r.
func withPeerConns(r *peerstanding.Registry) ServerOption {
	return func(s *Server) { s.peerConns = r }
}

// closePeer closes every connection the holder of cert has open.
func closePeer(t *testing.T, r *peerstanding.Registry, cert tls.Certificate) {
	t.Helper()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	if err := r.Close(user.ComputeSPKIThumbprint(leaf), errors.New("standing lost")); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// h3Peer is one client's HTTP/3 connection.
type h3Peer struct {
	conn *quic.Conn
	h3   *http3.ClientConn
}

func dialH3Peer(t *testing.T, srv *Server, f *wtMTLS, cert tls.Certificate) h3Peer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := quic.DialAddr(ctx, srv.Addr(), wtClientCertTLS(f.pool, &cert), &quic.Config{EnableDatagrams: true})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	p := h3Peer{conn: conn, h3: (&http3.Transport{}).NewClientConn(conn)}
	p.requireServed(t, srv)
	return p
}

// requireServed proves the connection is open: a request on it is answered.
func (p h3Peer) requireServed(t *testing.T, srv *Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+srv.Addr()+"/health", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := p.h3.RoundTrip(req)
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /health = %d, want 200", resp.StatusCode)
	}
}

// closedByServer waits for the server to close the connection and returns the
// close.
func (p h3Peer) closedByServer(t *testing.T) quic.ApplicationError {
	t.Helper()
	select {
	case <-p.conn.Context().Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the client never saw the connection close")
	}
	var appErr *quic.ApplicationError
	if cause := context.Cause(p.conn.Context()); !errors.As(cause, &appErr) {
		t.Fatalf("close cause = %v, want an application error", cause)
	}
	if !appErr.Remote {
		t.Fatalf("the client closed the connection itself: %v", appErr)
	}
	return *appErr
}

// TestServer_PeerConnectionTrackedAndClosed_HTTP3: closing a peer in the
// registry closes every connection it holds on the HTTP/3 listener and no
// other peer's, the way Stop closes one. Stop's code differs once a
// WebTransport handler is registered, so both listeners are driven.
func TestServer_PeerConnectionTrackedAndClosed_HTTP3(t *testing.T) {
	for name, opts := range map[string][]ServerOption{
		"HTTP/3 only":       nil,
		"with WebTransport": {WithWebTransportHandler(wtTestPath, newWTRecorder().handle)},
	} {
		t.Run(name, func(t *testing.T) {
			f := wtMTLSFixture(t)
			peers := peerstanding.NewRegistry()
			srv := startWTMTLSServer(t, f, wtMTLSMiddleware(t), append(opts, withPeerConns(peers))...)
			aliceCert, bobCert := issueWTClientCert(t, f, "t1", "alice"), issueWTClientCert(t, f, "t1", "bob")
			alice := []h3Peer{dialH3Peer(t, srv, f, aliceCert), dialH3Peer(t, srv, f, aliceCert)}
			bob := dialH3Peer(t, srv, f, bobCert)

			closePeer(t, peers, aliceCert)
			var closes []quic.ApplicationError
			for _, p := range alice {
				closes = append(closes, p.closedByServer(t))
			}
			bob.requireServed(t, srv)

			srv.Stop()
			want := bob.closedByServer(t)
			for i, got := range closes {
				if got != want {
					t.Errorf("connection %d closed with %+v, want what Stop closes with, %+v", i, got, want)
				}
			}
		})
	}
}

// TestServer_Stop_IsNotHeldByAnIdleHTTP3Client pins that Stop waits for
// HTTP/3 requests and not for HTTP/3 clients: one that keeps its connection
// open with nothing asked on it does not cost Stop its grace period.
func TestServer_Stop_IsNotHeldByAnIdleHTTP3Client(t *testing.T) {
	f := wtMTLSFixture(t)
	srv := startWTMTLSServer(t, f, wtMTLSMiddleware(t))
	idle := dialH3Peer(t, srv, f, issueWTClientCert(t, f, "t1", "alice"))

	began := time.Now()
	srv.Stop()
	if took := time.Since(began); took > restStopGracePeriod/2 {
		t.Errorf("Stop took %v with only an idle client, want under %v", took, restStopGracePeriod/2)
	}
	idle.closedByServer(t)
}

// TestWebTransport_SessionEndsWhenPeerClosed: closing a peer in the registry
// ends its open WebTransport session on both sides, and leaves another peer's
// session working.
func TestWebTransport_SessionEndsWhenPeerClosed(t *testing.T) {
	ended := make(chan string, 2)
	echo := func(sess *WebTransportSession, caller *auth.Identity, _ string) {
		defer func() { ended <- caller.Subject }()
		for {
			str, err := sess.AcceptStream(sess.Context())
			if err != nil {
				return
			}
			_, _ = io.Copy(str, str)
			_ = str.Close()
		}
	}
	f := wtMTLSFixture(t)
	peers := peerstanding.NewRegistry()
	srv := startWTMTLSServer(t, f, wtMTLSMiddleware(t), WithWebTransportHandler(wtTestPath, echo), withPeerConns(peers))

	dial := func(cert tls.Certificate) *WebTransportSession {
		t.Helper()
		status, sess, err := dialWTCert(t, srv, f.pool, wtTestPath, &cert, nil)
		if err != nil || status != http.StatusOK {
			t.Fatalf("dial = %d, %v; want 200", status, err)
		}
		return sess
	}
	requireEcho := func(sess *WebTransportSession) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		str, err := sess.OpenStreamSync(ctx)
		if err != nil {
			t.Fatalf("open stream: %v", err)
		}
		if err := str.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
			t.Fatalf("deadline: %v", err)
		}
		if _, err := str.Write([]byte("ping")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := str.Close(); err != nil {
			t.Fatalf("close stream: %v", err)
		}
		if got, err := io.ReadAll(str); err != nil || string(got) != "ping" {
			t.Fatalf("echo = %q, %v; want ping", got, err)
		}
	}
	aliceCert, bobCert := issueWTClientCert(t, f, "t1", "alice"), issueWTClientCert(t, f, "t1", "bob")
	alice, bob := dial(aliceCert), dial(bobCert)
	requireEcho(alice)
	requireEcho(bob)

	closePeer(t, peers, aliceCert)
	select {
	case <-alice.Context().Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the client never saw its session end")
	}
	select {
	case who := <-ended:
		if who != "alice" {
			t.Fatalf("the session of %q ended, want alice's", who)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the handler never saw the session end")
	}
	requireEcho(bob)
}
