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

package mcp

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

func TestServer_PeerConnectionTrackedAndClosed(t *testing.T) {
	reg := peerstanding.NewRegistry()
	serverCfg := testTLSConfig(t)
	serverCfg.ClientAuth = tls.RequireAnyClientCert
	serverCfg = tlstest.Rebuild(t, serverCfg)
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0", WithTLS(serverCfg), WithPeerStanding(reg))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	dial := func() (net.Conn, *bufio.Reader, string) {
		t.Helper()
		cert := testTLSConfig(t).Certificates[0]
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			t.Fatalf("parse certificate: %v", err)
		}
		conn, err := (&tls.Dialer{Config: &tls.Config{
			Certificates: []tls.Certificate{cert},
			RootCAs:      serverCfg.RootCAs,
			ServerName:   "localhost",
			MinVersion:   tls.VersionTLS13,
		}}).DialContext(ctx, "tcp", srv.Addr())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() {
			// Closing sends a TLS alert, which the server may have cut off.
			if err := conn.Close(); err != nil {
				t.Logf("close client: %v", err)
			}
		})
		if err := conn.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
			t.Fatalf("deadline: %v", err)
		}
		return conn, bufio.NewReader(conn), user.ComputeSPKIThumbprint(leaf)
	}
	// Any answer will do: the test is about the connection, not the tool call.
	request := func(conn net.Conn, r *bufio.Reader) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+srv.Addr()+"/", http.NoBody)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		if err := req.Write(conn); err != nil {
			t.Fatalf("write request: %v", err)
		}
		resp, err := http.ReadResponse(r, req)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			t.Fatalf("read body: %v", err)
		}
		if err := resp.Body.Close(); err != nil {
			t.Fatalf("close body: %v", err)
		}
	}

	lost, lostReader, lostThumbprint := dial()
	kept, keptReader, _ := dial()
	request(lost, lostReader)
	request(kept, keptReader)

	if err := reg.Close(lostThumbprint, errors.New("peer lost its standing")); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var timeout net.Error
	if _, err := lostReader.ReadByte(); err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
		t.Fatalf("read on the closed peer's connection = %v, want it ended", err)
	}
	request(kept, keptReader)
}
