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

package middleware

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// bearerCarrierAuthenticator authenticates a request whose Authorization
// carrier equals token — the shape of an embedder-supplied OAuth 2.1 bearer
// validator (qrdb ships none itself; this stub only exercises the REST
// transport's header plumbing).
type bearerCarrierAuthenticator struct{ token string }

func (b *bearerCarrierAuthenticator) Authenticate(ctx context.Context) (*auth.Identity, error) {
	if auth.HTTPAuthorizationFromContext(ctx) != b.token {
		return nil, auth.ErrUnauthenticated
	}
	return &auth.Identity{Subject: "bearer-alice", TenantID: "t1"}, nil
}

func (b *bearerCarrierAuthenticator) Name() string { return "bearer-carrier-stub" }

// bearerCarrierRoutes registers a single permission-gated route.
func bearerCarrierRoutes() *RESTRouteRegistry {
	rr := NewRESTRouteRegistry()
	rr.Register(http.MethodGet, "/status", permission.AdminStatus)
	return rr
}

// TestRESTMiddleware_AuthorizationHeaderReachesAuthenticators verifies the
// REST middleware carries the raw Authorization header into the request
// context, where an embedder-registered credential authenticator resolves
// it and authenticates the caller.
func TestRESTMiddleware_AuthorizationHeaderReachesAuthenticators(t *testing.T) {
	authz := &mockAuthorizer{}
	m := newTestMiddleware(authz, WithAuthenticator(&bearerCarrierAuthenticator{token: "Bearer tok-1"}))

	called := false
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if id := auth.IdentityFromContext(r.Context()); id == nil || id.Subject != "bearer-alice" {
			t.Errorf("handler identity = %+v, want bearer-alice", id)
		}
		w.WriteHeader(http.StatusOK)
	})
	handler := m.RESTMiddleware(bearerCarrierRoutes(), next)

	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	req.Header.Set("Authorization", "Bearer tok-1")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	if !called {
		t.Fatalf("handler not reached: status=%d body=%s", w.Code, w.Body.String())
	}
}

// TestRESTMiddleware_WrongBearerDenied verifies fail-closed behavior: a
// non-matching Authorization value authenticates nothing and the request is
// refused before the handler.
func TestRESTMiddleware_WrongBearerDenied(t *testing.T) {
	authz := &mockAuthorizer{}
	m := newTestMiddleware(authz, WithAuthenticator(&bearerCarrierAuthenticator{token: "Bearer tok-1"}))

	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("handler must not be reached")
	})
	handler := m.RESTMiddleware(bearerCarrierRoutes(), next)

	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	req.Header.Set("Authorization", "Bearer WRONG")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}
