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
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestEveryFiveOhOneIsTheTypedCapabilityRefusal: a 501 from ANY REST method —
// not only the guarded verbs — reaches the caller as
// transport.CapabilityUnsupportedError, inside a RequestError that keeps the
// method and status (go-qrdb#557 retired the go-qrdb#126 exclusion).
func TestEveryFiveOhOneIsTheTypedCapabilityRefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(transport.HealthResponse{Status: "ok"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotImplemented)
		_ = json.NewEncoder(w).Encode(transport.ErrorResponse{Error: "service: statemachine: mvcc not configured"})
	}))
	defer srv.Close()

	rt := newTestTransport(t, srv.URL)
	defer rt.Close()

	_, err := rt.Status(context.Background())
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("a 501 reached the caller as %T (%v), want CapabilityUnsupportedError", err, err)
	}
	if unsupported.Message != "service: statemachine: mvcc not configured" {
		t.Errorf("message = %q, want the server's account of what is missing", unsupported.Message)
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusNotImplemented {
		t.Errorf("the RequestError around it must keep the status; got %v", err)
	}
}

// TestOtherStatusesStayUntyped: the typing is keyed on 501 alone. A 500 is a
// fault, not a refusal, and must not be promoted.
func TestOtherStatusesStayUntyped(t *testing.T) {
	var unsupported *transport.CapabilityUnsupportedError
	if errors.As(serverErrorFor(http.StatusInternalServerError, "boom"), &unsupported) {
		t.Fatal("a 500 was typed as a capability refusal")
	}
}
