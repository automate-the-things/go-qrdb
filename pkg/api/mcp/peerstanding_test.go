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
