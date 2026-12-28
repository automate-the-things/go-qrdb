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
	"context"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// TestWithHTTPRequestCredentials_CarriesDPoP verifies the MCP HTTP endpoint
// hands the DPoP proof, method and target URI to authenticators.
func TestWithHTTPRequestCredentials_CarriesDPoP(t *testing.T) {
	r := httptest.NewRequest("POST", "http://db.example.com/mcp", nil)
	r.Header.Set("DPoP", "proof-m")
	got, ok := auth.DPoPRequestFromContext(withHTTPRequestCredentials(context.Background(), r))
	want := auth.DPoPRequest{Proof: "proof-m", Method: "POST", URI: "http://db.example.com/mcp"}
	if !ok || got != want {
		t.Fatalf("got %+v, %v; want %+v", got, ok, want)
	}
}

// TestWithHTTPRequestCredentials_NoDPoP verifies absence and a nil request.
func TestWithHTTPRequestCredentials_NoDPoP(t *testing.T) {
	r := httptest.NewRequest("POST", "http://db.example.com/mcp", nil)
	if _, ok := auth.DPoPRequestFromContext(withHTTPRequestCredentials(context.Background(), r)); ok {
		t.Fatal("DPoP carried without a header")
	}
	if _, ok := auth.DPoPRequestFromContext(withHTTPRequestCredentials(context.Background(), nil)); ok {
		t.Fatal("DPoP carried for a nil request")
	}
}
