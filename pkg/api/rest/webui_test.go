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

// frontendAPIPrefixes is the API_PREFIXES list of the console's
// api-routes.ts: the paths the web UI sends to the server (the Vite proxy
// forwards them). The console front end left this repository (ruling 2008,
// #2361) and lives in qrdb-console, so the list is held here: a prefix the
// console adds is added here and to apiRootSegments together.
var frontendAPIPrefixes = []string{
	"/admin", "/api", "/audit", "/authfactor", "/backup", "/barrier", "/batch",
	"/capabilities", "/ceremony", "/certs", "/cluster", "/collection",
	"/databases", "/debug", "/drain", "/groups", "/grpc-web", "/index",
	"/invitations", "/kv", "/lease", "/lock", "/mcp", "/membership", "/metrics",
	"/peers", "/permissions", "/rebalance", "/roles", "/seal", "/snapshot",
	"/sql", "/status", "/tenants", "/ts", "/tx", "/users", "/vector", "/vlog",
	"/watch",
}

// TestAPIRootSegments_CoverFrontendAPIPrefixes: every prefix the frontend
// reserves for API requests (the Vite proxy forwards it to the server) is an
// API root of the embedded web UI handler, so an unmatched GET under one of
// them is a 404 from the default binary, as it is from a headless daemon,
// never index.html with a 200.
func TestAPIRootSegments_CoverFrontendAPIPrefixes(t *testing.T) {
	handler := NewSPAHandler(fstest.MapFS{
		"index.html": &fstest.MapFile{Data: []byte("<html/>")},
	})
	for _, prefix := range frontendAPIPrefixes {
		for _, path := range []string{prefix, prefix + "/", prefix + "/unregistered-path"} {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusNotFound {
				t.Errorf("GET %s = %d, want 404 (the frontend reserves %s for API requests)", path, rec.Code, prefix)
			}
		}
	}
}
