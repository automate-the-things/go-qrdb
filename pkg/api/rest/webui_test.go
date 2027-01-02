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

//go:build webui

package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/fstest"
)

// consoleAPIPrefixes are root path segments the web console sends to the
// server for API requests. The console's own list (API_PREFIXES in
// api-routes.ts) moved to https://github.com/automate-the-things/qrdb-console
// with the front end (#2351); these include the roots review 6319760232 found
// the SPA answering with index.html (#2329).
var consoleAPIPrefixes = []string{
	"/admin", "/audit", "/authfactor", "/backup", "/barrier", "/ceremony",
	"/certs", "/cluster", "/collection", "/databases", "/groups", "/invitations",
	"/kv", "/permissions", "/rebalance", "/roles", "/seal", "/status",
	"/tenants", "/users",
}

// TestAPIRootSegments_CoverFrontendAPIPrefixes checks the pinned
// consoleAPIPrefixes copy of the console's API roots and every apiRootSegments
// entry: each must be in apiRootSegments, and an unmatched GET under each
// answers 404 from the embedded web UI handler, as it does from a headless
// daemon, never index.html with a 200. It does not read qrdb-console's
// api-routes.ts: the pinned list is kept in step with it by hand.
func TestAPIRootSegments_CoverFrontendAPIPrefixes(t *testing.T) {
	handler := NewSPAHandler(fstest.MapFS{
		"index.html": &fstest.MapFile{Data: []byte("<html/>")},
	})
	prefixes := append([]string(nil), consoleAPIPrefixes...)
	for segment := range apiRootSegments {
		prefixes = append(prefixes, "/"+segment)
	}
	for _, prefix := range prefixes {
		if _, ok := apiRootSegments[prefix[1:]]; !ok {
			t.Errorf("apiRootSegments lacks %s, a root the console reserves for API requests", prefix)
		}
		for _, path := range []string{prefix, prefix + "/", prefix + "/unregistered-path"} {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusNotFound {
				t.Errorf("GET %s = %d, want 404 (%s is reserved for API requests)", path, rec.Code, prefix)
			}
		}
	}
}
