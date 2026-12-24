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

package peerstanding

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// newPeer returns a self-signed "localhost" certificate and its thumbprint.
func newPeer(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, user.ComputeSPKIThumbprint(leaf)
}

// tlsConfigs returns the two sides of a mutual TLS connection. A nil client
// certificate is a client that presents none.
func tlsConfigs(t *testing.T, client *tls.Certificate) (serverCfg, clientCfg *tls.Config) {
	t.Helper()
	serverCert, _ := newPeer(t)
	roots := x509.NewCertPool()
	roots.AddCert(serverCert.Leaf)
	serverCfg = &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequestClientCert,
		NextProtos:   []string{"h2"},
		MinVersion:   tls.VersionTLS13,
		// A ticket is written at the end of the handshake, which would block
		// on the unbuffered pipe these tests use.
		SessionTicketsDisabled: true,
	}
	clientCfg = &tls.Config{RootCAs: roots, ServerName: "localhost", NextProtos: []string{"h2"}, MinVersion: tls.VersionTLS13}
	if client != nil {
		clientCfg.Certificates = []tls.Certificate{*client}
	}
	return serverCfg, clientCfg
}

// handshakePipe handshakes a client over a pipe while serve handshakes the
// other end. The client then reads nothing, so a server write blocks.
func handshakePipe(t *testing.T, clientCfg *tls.Config, serve func(raw net.Conn)) {
	t.Helper()
	server, client := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- tls.Client(client, clientCfg).Handshake() }()
	serve(server)
	if err := <-done; err != nil {
		t.Fatalf("client handshake: %v", err)
	}
	t.Cleanup(func() {
		if err := errors.Join(server.Close(), client.Close()); err != nil {
			t.Errorf("close pipe: %v", err)
		}
	})
}

// requireConns waits until the registry keeps n connections of a peer.
func requireConns(t *testing.T, r *Registry, thumbprint string, n int) {
	t.Helper()
	var got int
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		r.mu.RLock()
		got = len(r.conns[thumbprint])
		r.mu.RUnlock()
		if got == n {
			return
		}
	}
	t.Fatalf("the registry keeps %d connections of the peer, want %d", got, n)
}

// requireCloseDoesNotWait closes a peer that reads nothing. tls.Conn.Close
// waits five seconds for such a peer; the registry must not.
func requireCloseDoesNotWait(t *testing.T, r *Registry, thumbprint string) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- r.Close(thumbprint, errLost) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close waited on a peer that reads nothing")
	}
}

func TestConnState_TracksFromActiveUntilClosed(t *testing.T) {
	for _, end := range []http.ConnState{http.StateClosed, http.StateHijacked} {
		t.Run(end.String(), func(t *testing.T) {
			r := NewRegistry()
			hook := r.ConnState()
			peer, thumbprint := newPeer(t)
			serverCfg, clientCfg := tlsConfigs(t, &peer)
			var conn *tls.Conn
			handshakePipe(t, clientCfg, func(raw net.Conn) {
				conn = tls.Server(raw, serverCfg)
				hook(conn, http.StateNew)
				requireNoConns(t, r)
				if err := conn.Handshake(); err != nil {
					t.Errorf("server handshake: %v", err)
				}
			})
			// Every request makes the connection active again; it is one.
			for _, state := range []http.ConnState{http.StateActive, http.StateIdle, http.StateActive} {
				hook(conn, state)
				requireConns(t, r, thumbprint, 1)
			}
			requireCloseDoesNotWait(t, r, thumbprint)
			if _, err := conn.Write([]byte("x")); err == nil {
				t.Fatal("the connection still takes writes after Close")
			}
			hook(conn, end)
			requireNoConns(t, r)
		})
	}
}

func TestConnState_NoClientCertificateIsNotTracked(t *testing.T) {
	r := NewRegistry()
	hook := r.ConnState()
	serverCfg, clientCfg := tlsConfigs(t, nil)
	var conn *tls.Conn
	handshakePipe(t, clientCfg, func(raw net.Conn) {
		conn = tls.Server(raw, serverCfg)
		if err := conn.Handshake(); err != nil {
			t.Errorf("server handshake: %v", err)
		}
	})
	plain, _ := openConn(t)
	for _, c := range []net.Conn{conn, plain} {
		hook(c, http.StateActive)
		requireNoConns(t, r)
		hook(c, http.StateClosed)
	}
}

func TestCredentials_TracksUntilClosed(t *testing.T) {
	r := NewRegistry()
	peer, thumbprint := newPeer(t)
	serverCfg, clientCfg := tlsConfigs(t, &peer)
	// grpc-go clones the credentials it is given.
	creds := r.Credentials(credentials.NewTLS(serverCfg)).Clone()
	var conn net.Conn
	handshakePipe(t, clientCfg, func(raw net.Conn) {
		var err error
		if conn, _, err = creds.ServerHandshake(raw); err != nil {
			t.Errorf("server handshake: %v", err)
		}
	})
	requireConns(t, r, thumbprint, 1)
	requireCloseDoesNotWait(t, r, thumbprint)
	if _, err := conn.Write([]byte("x")); err == nil {
		t.Fatal("the connection still takes writes after Close")
	}
	// The server closes the connection it finds broken; the TLS alert that
	// close sends has nowhere to go.
	if err := conn.Close(); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("close: %v", err)
	}
	requireNoConns(t, r)
}

func TestCredentials_NoPeerIsNotTracked(t *testing.T) {
	r := NewRegistry()
	serverCfg, clientCfg := tlsConfigs(t, nil)
	handshakePipe(t, clientCfg, func(raw net.Conn) {
		if _, _, err := r.Credentials(credentials.NewTLS(serverCfg)).ServerHandshake(raw); err != nil {
			t.Errorf("server handshake: %v", err)
		}
	})
	requireNoConns(t, r)

	plain, _ := openConn(t)
	if _, _, err := r.Credentials(insecure.NewCredentials()).ServerHandshake(plain); err != nil {
		t.Fatalf("handshake without TLS: %v", err)
	}
	requireNoConns(t, r)

	broken, client := openConn(t)
	if err := client.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}
	if _, _, err := r.Credentials(credentials.NewTLS(serverCfg)).ServerHandshake(broken); err == nil {
		t.Fatal("a handshake with a closed client succeeded")
	}
	requireNoConns(t, r)
}

// TestCredentials_ServerForgetsPeerThatLeaves: a client that goes away right
// after the handshake, before it speaks HTTP/2, leaves nothing behind.
func TestCredentials_ServerForgetsPeerThatLeaves(t *testing.T) {
	r := NewRegistry()
	peer, thumbprint := newPeer(t)
	serverCfg, clientCfg := tlsConfigs(t, &peer)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer(grpc.Creds(r.Credentials(credentials.NewTLS(serverCfg))))
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := (&tls.Dialer{Config: clientCfg}).DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	requireConns(t, r, thumbprint, 1)
	if err := client.Close(); err != nil {
		t.Fatalf("close client: %v", err)
	}
	requireConns(t, r, thumbprint, 0)
}

func TestNilRegistry_ChangesNothing(t *testing.T) {
	var r *Registry
	if r.ConnState() != nil {
		t.Error("a nil registry returned an HTTP hook")
	}
	creds := insecure.NewCredentials()
	if r.Credentials(creds) != creds {
		t.Error("a nil registry wrapped the credentials")
	}
}
