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

package keydelivery

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

// negotiatedServer starts a TLS server that serves the key-delivery
// protocols through ServeProtocols.
func negotiatedServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		NextProtos: append([]string{"h2", "http/1.1"}, Protocols...),
	}
	ServeProtocols(srv.Config)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// dialNegotiated opens a connection that negotiates ProtocolV1 and completes
// one keep-alive request on it, leaving it idle.
func dialNegotiated(t *testing.T, srv *httptest.Server) (*tls.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := tls.Dial("tcp", srv.Listener.Addr().String(), &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, //nolint:gosec // httptest's self-signed certificate; the test is about the connection's lifetime.
		NextProtos:         []string{ProtocolV1},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if got := conn.ConnectionState().NegotiatedProtocol; got != ProtocolV1 {
		t.Fatalf("negotiated %q, want %q", got, ProtocolV1)
	}
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: node\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Close {
		t.Fatalf("status %d close %v, want a kept-alive 200", resp.StatusCode, resp.Close)
	}
	return conn, br
}

// A connection that negotiated a key-delivery protocol and is kept alive must
// not outlive the server's Shutdown: Shutdown drains it and returns, and the
// connection is closed, so no request is served against a stopped node.
func TestServeProtocols_ShutdownClosesANegotiatedIdleConnection(t *testing.T) {
	srv := negotiatedServer(t)
	conn, br := dialNegotiated(t, srv)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := srv.Config.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown with a negotiated idle connection: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err := br.ReadByte()
	if errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("the negotiated connection is still open after Shutdown")
	}
	if err == nil {
		t.Fatal("the negotiated connection sent data after Shutdown")
	}
}
