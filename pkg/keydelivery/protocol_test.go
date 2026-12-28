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

package keydelivery

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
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

// dialNegotiated opens a connection that negotiates ProtocolV2 and completes
// one keep-alive request on it, leaving it idle.
func dialNegotiated(t *testing.T, srv *httptest.Server) (*tls.Conn, *bufio.Reader) {
	t.Helper()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	conn, err := tls.Dial("tcp", srv.Listener.Addr().String(), &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    roots,
		NextProtos: []string{ProtocolV2},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if got := conn.ConnectionState().NegotiatedProtocol; got != ProtocolV2 {
		t.Fatalf("negotiated %q, want %q", got, ProtocolV2)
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

// TestProtocols_OnlyTheCurrentVersion pins version 2 as the one identifier the
// channel offers and accepts. It is spelled out because it is sent.
func TestProtocols_OnlyTheCurrentVersion(t *testing.T) {
	if want := []string{"qrdb-keydelivery/2"}; !slices.Equal(Protocols, want) {
		t.Fatalf("Protocols = %q, want %q", Protocols, want)
	}
}

// TestNegotiated: version 2 is negotiated; version 1, whose envelope names no
// suite, is not, nor is a protocol of another channel.
func TestNegotiated(t *testing.T) {
	if !Negotiated(ProtocolV2) {
		t.Fatalf("Negotiated(%q) = false, want true", ProtocolV2)
	}
	for _, p := range []string{"", "h2", "http/1.1", "qrdb-keydelivery/1"} {
		if Negotiated(p) {
			t.Fatalf("Negotiated(%q) = true, want false", p)
		}
	}
}

// A connection that negotiated the key-delivery protocol after the outer
// server's shutdown began is not served: the tracker refuses the inner server.
func TestServeHTTP1_RefusedAfterShutdown(t *testing.T) {
	i := &innerServers{live: map[*http.Server]struct{}{}}
	i.shutdown()
	if i.add(&http.Server{ReadHeaderTimeout: time.Second}) {
		t.Fatal("add after shutdown = true, want false")
	}
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	defer func() { _ = server.Close() }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		i.serveHTTP1(&http.Server{}, tls.Server(server, &tls.Config{MinVersion: tls.VersionTLS13}), http.NotFoundHandler())
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("serveHTTP1 served a connection after shutdown")
	}
	if len(i.live) != 0 {
		t.Fatalf("live inner servers = %d, want 0", len(i.live))
	}
}

func TestOneConnListener_HandsTheConnectionOnce(t *testing.T) {
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	defer func() { _ = server.Close() }()
	l := &oneConnListener{conn: server}
	if l.Addr() != server.LocalAddr() {
		t.Fatalf("Addr = %v, want %v", l.Addr(), server.LocalAddr())
	}
	if l.handed.Load() {
		t.Fatal("handed before Accept")
	}
	c, err := l.Accept()
	if err != nil || c != server {
		t.Fatalf("first Accept = %v, %v; want the connection", c, err)
	}
	if !l.handed.Load() {
		t.Fatal("not handed after Accept")
	}
	if _, err := l.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("second Accept error = %v, want net.ErrClosed", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
}

// TestHeaderValue: a sender of this build names exactly Protocols, current
// first, and its own value passes the receiver's check.
func TestHeaderValue(t *testing.T) {
	if got, want := HeaderValue(), ProtocolV2; got != want {
		t.Fatalf("HeaderValue() = %q, want %q", got, want)
	}
	offered, ok := SpeaksHeader(HeaderValue())
	if !ok || !slices.Equal(offered, Protocols) {
		t.Fatalf("SpeaksHeader(HeaderValue()) = (%q, %v), want (%q, true)", offered, ok, Protocols)
	}
}

// TestSpeaksHeader: the header is a comma-separated list with optional
// whitespace; empty entries are dropped, every offered version is reported,
// and the receiver speaks it when any one of them is in Protocols.
func TestSpeaksHeader(t *testing.T) {
	for _, tc := range []struct {
		name    string
		value   string
		offered []string
		ok      bool
	}{
		{"absent", "", nil, false},
		{"only separators", " , ,, ", nil, false},
		{"current", ProtocolV2, []string{ProtocolV2}, true},
		{"padded", "  " + ProtocolV2 + "\t", []string{ProtocolV2}, true},
		{"previous only", "qrdb-keydelivery/1", []string{"qrdb-keydelivery/1"}, false},
		{"unknown only", "qrdb-keydelivery/9, h2", []string{"qrdb-keydelivery/9", "h2"}, false},
		{"newer first then current", "qrdb-keydelivery/9 ," + ProtocolV2 + ",", []string{"qrdb-keydelivery/9", ProtocolV2}, true},
		{"current then unknown", ProtocolV2 + ",http/1.1", []string{ProtocolV2, "http/1.1"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offered, ok := SpeaksHeader(tc.value)
			if ok != tc.ok || !slices.Equal(offered, tc.offered) {
				t.Fatalf("SpeaksHeader(%q) = (%q, %v), want (%q, %v)", tc.value, offered, ok, tc.offered, tc.ok)
			}
		})
	}
}

// TestServeHTTP1Protocols_KeepsAConfiguredServer: a server whose Protocols
// or TLSNextProto the caller already set keeps them; only a server with
// neither gets HTTP/1 and HTTP/2 back explicitly. Every proto is registered.
func TestServeHTTP1Protocols_KeepsAConfiguredServer(t *testing.T) {
	const enrol = "qrdb-enrol/1"

	t.Run("unconfigured", func(t *testing.T) {
		srv := &http.Server{}
		ServeHTTP1Protocols(srv, ProtocolV2, enrol)
		if srv.Protocols == nil || !srv.Protocols.HTTP1() || !srv.Protocols.HTTP2() {
			t.Fatalf("Protocols = %v, want HTTP1 and HTTP2", srv.Protocols)
		}
		for _, p := range []string{ProtocolV2, enrol} {
			if srv.TLSNextProto[p] == nil {
				t.Fatalf("TLSNextProto[%q] not registered", p)
			}
		}
	})

	t.Run("protocols set", func(t *testing.T) {
		var only http.Protocols
		only.SetHTTP1(true)
		srv := &http.Server{Protocols: &only}
		ServeHTTP1Protocols(srv, ProtocolV2)
		if srv.Protocols != &only || srv.Protocols.HTTP2() {
			t.Fatalf("Protocols replaced or widened: %v", srv.Protocols)
		}
		if srv.TLSNextProto[ProtocolV2] == nil {
			t.Fatalf("TLSNextProto[%q] not registered", ProtocolV2)
		}
	})

	t.Run("tlsnextproto set", func(t *testing.T) {
		existing := func(*http.Server, *tls.Conn, http.Handler) {}
		srv := &http.Server{TLSNextProto: map[string]func(*http.Server, *tls.Conn, http.Handler){"other/1": existing}}
		ServeHTTP1Protocols(srv, ProtocolV2)
		if srv.Protocols != nil {
			t.Fatalf("Protocols = %v, want left nil", srv.Protocols)
		}
		if srv.TLSNextProto["other/1"] == nil || srv.TLSNextProto[ProtocolV2] == nil {
			t.Fatalf("TLSNextProto = %v, want the existing entry kept and %q added", srv.TLSNextProto, ProtocolV2)
		}
	})
}

// TestOneConnListener_CloseAndAddr: Close is a no-op that leaves the
// connection to its own goroutine, and Addr is the connection's local address.
func TestOneConnListener_CloseAndAddr(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	l := &oneConnListener{conn: c1}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := l.Addr(); got != c1.LocalAddr() {
		t.Fatalf("Addr() = %v, want %v", got, c1.LocalAddr())
	}
	if c, err := l.Accept(); err != nil || c != c1 {
		t.Fatalf("Accept after Close = (%v, %v), want the connection", c, err)
	}
}
