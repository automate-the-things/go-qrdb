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
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestRESTMiddleware_PublicPathSkipsAuthenticationForEveryMethod pins that
// every path on the built-in pre-authentication allowlist is exempt, and
// that it does not depend on the method: a CONNECT is exempt too.
func TestRESTMiddleware_PublicPathSkipsAuthenticationForEveryMethod(t *testing.T) {
	authn := &credentialAuthenticator{}
	m := newTestMiddleware(&mockAuthorizer{}, WithAuthenticator(authn))
	for _, method := range []string{http.MethodGet, http.MethodConnect} {
		served := false
		next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			served = true
			w.WriteHeader(http.StatusOK)
		})
		req := httptest.NewRequest(method, "/v1/ca/bootstrap", nil)
		req.Header.Set("Authorization", "Bearer good")
		w := httptest.NewRecorder()
		m.RESTMiddleware(NewRESTRouteRegistry(), next).ServeHTTP(w, req)
		if !served || w.Code != http.StatusOK {
			t.Fatalf("%s /v1/ca/bootstrap: served=%v code=%d, want served", method, served, w.Code)
		}
	}
	if n := authn.calls.Load(); n != 0 {
		t.Fatalf("authenticator consulted %d times on a public path", n)
	}
}
