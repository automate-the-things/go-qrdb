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
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

const quicTestProto = "peerstanding-test"

// quicTestCert returns a self-signed certificate for localhost.
func quicTestCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// openQUICConn returns both ends of a loopback QUIC connection on which the
// client presents clientCerts.
func openQUICConn(t *testing.T, clientCerts ...tls.Certificate) (server, client *quic.Conn) {
	t.Helper()
	serverCert := quicTestCert(t)
	roots := x509.NewCertPool()
	roots.AddCert(serverCert.Leaf)
	ln, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequestClientCert,
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{quicTestProto},
	}, nil)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, err = quic.DialAddr(ctx, ln.Addr().String(), &tls.Config{
		Certificates: clientCerts,
		RootCAs:      roots,
		ServerName:   "localhost",
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{quicTestProto},
	}, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	server, err = ln.Accept(ctx)
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	t.Cleanup(func() {
		for _, c := range []*quic.Conn{client, server} {
			if err := c.CloseWithError(0, ""); err != nil {
				t.Errorf("close: %v", err)
			}
		}
	})
	return server, client
}

func TestRegistry_TrackQUIC_CloseUsesTheGivenCode(t *testing.T) {
	cert, otherCert := quicTestCert(t), quicTestCert(t)
	server, client := openQUICConn(t, cert)
	otherServer, _ := openQUICConn(t, otherCert)
	r := NewRegistry()
	r.TrackQUIC(server, 7, "stopping")
	r.TrackQUIC(otherServer, 7, "stopping")

	if err := r.Close(user.ComputeSPKIThumbprint(cert.Leaf), errLost); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if server.Context().Err() == nil {
		t.Fatal("Close returned before the connection was closed")
	}
	select {
	case <-client.Context().Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the client never saw the close")
	}
	var appErr *quic.ApplicationError
	if cause := context.Cause(client.Context()); !errors.As(cause, &appErr) {
		t.Fatalf("close cause = %v, want an application error", cause)
	}
	if !appErr.Remote || appErr.ErrorCode != 7 || appErr.ErrorMessage != "stopping" {
		t.Fatalf("closed with %+v, want code 7 and reason \"stopping\" from the server", appErr)
	}
	if err := otherServer.Context().Err(); err != nil {
		t.Fatalf("another peer's connection was closed: %v", err)
	}
}

func TestRegistry_TrackQUIC_UntracksWhenTheConnectionEnds(t *testing.T) {
	server, client := openQUICConn(t, quicTestCert(t))
	r := NewRegistry()
	r.TrackQUIC(server, 0, "")
	tracked := func() int {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return len(r.conns)
	}
	if n := tracked(); n != 1 {
		t.Fatalf("the registry keeps %d peers, want 1", n)
	}
	if err := client.CloseWithError(0, ""); err != nil {
		t.Fatalf("close: %v", err)
	}
	for deadline := time.Now().Add(10 * time.Second); tracked() != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the connection is still tracked after it ended")
		}
	}
}

func TestRegistry_TrackQUIC_KeepsNothingWithoutAPeerOrARegistry(t *testing.T) {
	server, _ := openQUICConn(t)
	r := NewRegistry()
	r.TrackQUIC(server, 0, "")
	requireNoConns(t, r)

	var none *Registry
	none.TrackQUIC(server, 0, "")
	if err := server.Context().Err(); err != nil {
		t.Fatalf("the connection was closed: %v", err)
	}
}
