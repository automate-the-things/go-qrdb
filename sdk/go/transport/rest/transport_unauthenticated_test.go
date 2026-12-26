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
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestUnauthorizedNamesUnauthenticated: a 401 (here the server's refusal of a
// caller with no client certificate) reaches the caller reading
// "unauthenticated", the wording the gRPC, QUIC, MCP and Unix clients give
// the same refusal, inside a RequestError that keeps the status and the
// server's reason code.
func TestUnauthorizedNamesUnauthenticated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/health" {
			_ = json.NewEncoder(w).Encode(transport.HealthResponse{Status: "ok"})
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(transport.ErrorResponse{Error: "client certificate required", Code: "no_peer_cert"})
	}))
	defer srv.Close()

	rt := newTestTransport(t, srv.URL)
	defer rt.Close()

	_, err := rt.Status(context.Background())
	if err == nil {
		t.Fatal("a 401 reached the caller as success")
	}
	if !strings.Contains(err.Error(), "unauthenticated: client certificate required") {
		t.Errorf("error = %q, want it to name the refusal unauthenticated with the server's message", err)
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusUnauthorized || reqErr.Reason != "no_peer_cert" {
		t.Errorf("the RequestError around it must keep the status and reason; got %v", err)
	}
}

// TestOnlyUnauthorizedIsPrefixed: the wording is keyed on 401 alone; a 403
// is a refused permission, not a missing credential.
func TestOnlyUnauthorizedIsPrefixed(t *testing.T) {
	if msg := serverErrorFor(http.StatusForbidden, "boom").Error(); msg != "boom" {
		t.Errorf("a 403 reads %q, want the server's message unprefixed", msg)
	}
}
