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
	"crypto/tls"
	"io"
	"net/http"
	"testing"
)

// TestMCP_AnonymousBodyCappedSmall: an MCP listener with no authentication
// -- the boot-time sealed-window listener, or a node with authentication off
// -- serves anonymous callers, and nothing it serves to them takes more than
// a small JSON-RPC document. Its body cap is about 1 MiB, not the batch-import
// bound (about 134 MiB) an authenticated caller gets.
func TestMCP_AnonymousBodyCappedSmall(t *testing.T) {
	tlsCfg := testTLSConfig(t)
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0", WithTLS(tlsCfg))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: tlsCfg.RootCAs, ServerName: "localhost", MinVersion: tls.VersionTLS13,
	}}}
	t.Cleanup(client.CloseIdleConnections)

	const total = int64(16 << 20)
	body := newStreamingBody(total)
	req, err := http.NewRequest(http.MethodPost, "https://"+srv.Addr()+"/mcp", body)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if resp, err := client.Do(req); err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	// The client's socket buffers absorb some bytes past the cap before the
	// server's refusal stops it; well under the 16 MiB sent means the server
	// stopped reading near the anonymous cap.
	if sent := body.sent.Load(); sent >= total {
		t.Fatalf("an anonymous MCP request was read to %d bytes; want it refused near 1 MiB", sent)
	}
}

// TestRequestBodyLimit: authenticated listeners get defaultMaxRequestBodyBytes
// (or the WithMaxBodyBytes override); a listener without authentication, or
// the sealed-window listener, gets the anonymous bound.
func TestRequestBodyLimit(t *testing.T) {
	if got := (&Server{}).requestBodyLimit(); got != maxAnonymousRequestBodyBytes {
		t.Errorf("no authentication: %d, want %d", got, maxAnonymousRequestBodyBytes)
	}
	authed := newBearerTestServer(t, "")
	if got := authed.requestBodyLimit(); got != defaultMaxRequestBodyBytes {
		t.Errorf("authenticated: %d, want %d", got, defaultMaxRequestBodyBytes)
	}
	WithMaxBodyBytes(2 << 20)(authed)
	if got := authed.requestBodyLimit(); got != 2<<20 {
		t.Errorf("authenticated with WithMaxBodyBytes override: %d, want %d", got, 2<<20)
	}
	authed.maxBodyBytes = 0
	WithSealedWindowListener(&fakeMCPSealedProbe{sealed: true})(authed)
	if got := authed.requestBodyLimit(); got != maxAnonymousRequestBodyBytes {
		t.Errorf("sealed-window listener: %d, want %d", got, maxAnonymousRequestBodyBytes)
	}
}
