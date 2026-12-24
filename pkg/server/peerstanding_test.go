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

package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestServer_PeerStandingReachesEveryStreamListener: one Close of the registry
// given to WithPeerStanding ends the peer's connection on the REST, MCP, gRPC
// and Unix socket listeners.
func TestServer_PeerStandingReachesEveryStreamListener(t *testing.T) {
	reg := peerstanding.NewRegistry()
	socket := filepath.Join(t.TempDir(), "qrdb.sock")
	srv := New(testConfigFull(t, protocolFlags{rest: true, grpc: true, unix: true, mcp: true}, socket),
		newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA), WithPeerStanding(reg))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	issued, err := testServerCA.IssueCertificate(t.Context(), &ceremony.IssueCertRequest{
		PublicKey:    key.Public(),
		CommonName:   "peer",
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		ValidityDays: 1,
	})
	if err != nil {
		t.Fatalf("issue client certificate: %v", err)
	}
	peer := tls.Certificate{Certificate: [][]byte{issued.Certificate.Raw}, PrivateKey: key}

	const request = "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"
	listeners := []struct {
		name, network, addr, alpn, send string
	}{
		{"REST", "tcp", srv.restSrv.Addr(), "http/1.1", request},
		{"MCP", "tcp", srv.mcpSrv.Load().Addr(), "http/1.1", request},
		// A gRPC server speaks first, with its HTTP/2 settings.
		{"gRPC", "tcp", srv.grpcSrv.Addr(), "h2", ""},
		{"Unix", "unix", socket, "h2", ""},
	}
	conns := make([]*tls.Conn, len(listeners))
	for i, l := range listeners {
		cfg := &tls.Config{
			Certificates: []tls.Certificate{peer},
			RootCAs:      testServerCAPool(t),
			ServerName:   "localhost",
			NextProtos:   []string{l.alpn},
			MinVersion:   tls.VersionTLS13,
		}
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 10 * time.Second}, l.network, l.addr, cfg)
		if err != nil {
			t.Fatalf("%s: dial: %v", l.name, err)
		}
		conns[i] = conn
		t.Cleanup(func() {
			// Closing sends a TLS alert, which the server may have cut off.
			if err := conn.Close(); err != nil {
				t.Logf("%s: close client: %v", l.name, err)
			}
		})
		if err := conn.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
			t.Fatalf("%s: deadline: %v", l.name, err)
		}
		if _, err := io.WriteString(conn, l.send); err != nil {
			t.Fatalf("%s: write: %v", l.name, err)
		}
		// The server answers only on a connection it already tracks.
		if _, err := io.ReadFull(conn, make([]byte, 1)); err != nil {
			t.Fatalf("%s: read: %v", l.name, err)
		}
	}

	if err := reg.Close(user.ComputeSPKIThumbprint(issued.Certificate), errors.New("peer lost its standing")); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for i, l := range listeners {
		// Shorter than any idle timeout, which would end the connection too.
		if err := conns[i].SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatalf("%s: deadline: %v", l.name, err)
		}
		_, err := io.Copy(io.Discard, conns[i])
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			t.Errorf("%s: the peer's connection is still open", l.name)
		}
	}
}
