// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
