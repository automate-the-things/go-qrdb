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

package rest

import (
	"testing"
	"time"
)

// TestNewServer_IdleTimeoutOutlastsClients confirms the server sets its
// keep-alive idle timeout explicitly instead of inheriting ReadTimeout (5 s,
// net/http's fallback when IdleTimeout is zero), and that it outlasts the
// idle window clients keep connections for (net/http's DefaultTransport and
// the Go SDK: 90 s). A server that closes an idle connection first fails a
// client's non-idempotent POST written onto it at that moment: net/http
// never resends it ("http: server closed idle connection").
func TestNewServer_IdleTimeoutOutlastsClients(t *testing.T) {
	const clientIdleConnTimeout = 90 * time.Second

	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0")
	got := srv.server.IdleTimeout
	if got != serverIdleTimeout {
		t.Fatalf("http.Server IdleTimeout = %v, want %v", got, serverIdleTimeout)
	}
	if got <= srv.server.ReadTimeout {
		t.Fatalf("http.Server IdleTimeout = %v, want it above ReadTimeout %v", got, srv.server.ReadTimeout)
	}
	if got <= clientIdleConnTimeout {
		t.Fatalf("http.Server IdleTimeout = %v, want it above the clients' idle window %v",
			got, clientIdleConnTimeout)
	}
}
