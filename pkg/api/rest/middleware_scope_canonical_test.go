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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The header's database is bound as the canonical tenant.DatabaseFromContext
// scope too, so context-scoped services (the RAG store) see the same database
// on REST as on QUIC and MCP.
func TestScopeMiddleware_BindsCanonicalDatabaseScope(t *testing.T) {
	cases := map[string]string{"analytics": "analytics", "": tenant.DefaultDatabase}
	for header, want := range cases {
		var canonical string
		handler := scopeMiddleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			canonical = tenant.DatabaseFromContext(r.Context())
		}))
		req := httptest.NewRequest(http.MethodGet, "/kv/key", nil)
		if header != "" {
			req.Header.Set(HeaderDatabase, header)
		}
		handler.ServeHTTP(httptest.NewRecorder(), req)
		if canonical != want {
			t.Errorf("header %q: tenant.DatabaseFromContext = %q, want %q", header, canonical, want)
		}
	}
}
