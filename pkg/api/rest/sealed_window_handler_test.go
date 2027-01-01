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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// fixedListenerProbe is a sealedwindow.ListenerProbe with a fixed state.
type fixedListenerProbe struct{ sealed, enrollment bool }

func (p fixedListenerProbe) IsSealed() bool                      { return p.sealed }
func (p fixedListenerProbe) EnrollmentOpen(context.Context) bool { return p.enrollment }
func (fixedListenerProbe) Admit(bool) func()                     { return func() {} }

// While sealed, the handler routes the allowlist to qrdb's handlers -- with no
// barrier service the officer route answers 501, not a router 404 -- and
// answers everything else, GET /health included, with the sealed envelope.
func TestNewSealedWindowHandler_RoutesTheAllowlistWhileSealed(t *testing.T) {
	h := NewSealedWindowHandler(nil, nil, nil, fixedListenerProbe{sealed: true, enrollment: true})
	for _, c := range []struct {
		method, path string
		code         int
		body         string
	}{
		{http.MethodPost, "/v1/barrier/officers", http.StatusNotImplemented, "barrier"},
		{http.MethodGet, "/health", http.StatusServiceUnavailable, `"code":"SEALED"`},
		{http.MethodGet, "/kv/key", http.StatusServiceUnavailable, `"code":"SEALED"`},
		{http.MethodGet, "/v1/cluster/formation", http.StatusNotFound, ""},
		{http.MethodPost, "/v1/cluster/introduction", http.StatusNotFound, ""},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, strings.NewReader("{}")))
		if rec.Code != c.code || !strings.Contains(rec.Body.String(), c.body) {
			t.Errorf("%s %s: %d %s, want %d containing %s", c.method, c.path, rec.Code, rec.Body.String(), c.code, c.body)
		}
	}
}

// A nil probe fails closed: every request is refused.
func TestNewSealedWindowHandler_NilProbeRefusesEverything(t *testing.T) {
	h := NewSealedWindowHandler(nil, nil, nil, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/barrier/status", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "SEALED_WINDOW_CLOSED") {
		t.Fatalf("nil probe: %d %s, want the closed refusal", rec.Code, rec.Body.String())
	}
}
