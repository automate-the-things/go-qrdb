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
	"testing"
	"time"
)

// goQRDBServerIdleTimeout is the go-qrdb MCP server's http.Server
// IdleTimeout (pkg/api/mcp serverIdleTimeout). The SDK is its own module
// and cannot import the server, so the value the client must stay below is
// pinned here.
const goQRDBServerIdleTimeout = 120 * time.Second

// TestIdleConnTimeout_ShorterThanServer confirms the client retires an idle
// keep-alive connection before the server closes it. Were the server first,
// a tool call (CompareAndSwap, CompareAndDelete, any other) written onto a
// connection the server is closing fails with "http: server closed idle
// connection", and net/http never resends a non-idempotent POST.
func TestIdleConnTimeout_ShorterThanServer(t *testing.T) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS13}
	base := newHTTPTransport(tlsCfg)
	got := base.IdleConnTimeout
	if got != idleConnTimeout {
		t.Fatalf("IdleConnTimeout = %v, want %v", got, idleConnTimeout)
	}
	if got <= 0 || got >= goQRDBServerIdleTimeout {
		t.Fatalf("IdleConnTimeout = %v, want a positive value below the server's idle timeout %v",
			got, goQRDBServerIdleTimeout)
	}
	if base.TLSClientConfig != tlsCfg {
		t.Fatal("newHTTPTransport dropped the TLS config it was given")
	}
}
