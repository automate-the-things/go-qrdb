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
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"testing/fstest"
)

// frontendAPIRoutes is the frontend's list of the paths it sends to the
// server, relative to this package.
var frontendAPIRoutes = filepath.Join("..", "..", "..", "cmd", "qrdb", "frontend", "api-routes.ts")

// apiPrefixEntry matches one quoted entry of API_PREFIXES: `  "/tenants",`.
var apiPrefixEntry = regexp.MustCompile(`(?m)^\s*"(/[^"/]+)",\s*$`)

// frontendAPIPrefixes reads API_PREFIXES out of api-routes.ts.
func frontendAPIPrefixes(t *testing.T) []string {
	t.Helper()
	src, err := os.ReadFile(frontendAPIRoutes)
	if err != nil {
		t.Fatalf("read %s: %v", frontendAPIRoutes, err)
	}
	var prefixes []string
	for _, m := range apiPrefixEntry.FindAllStringSubmatch(string(src), -1) {
		prefixes = append(prefixes, m[1])
	}
	// The list holds dozens of prefixes; a handful means the parse broke.
	if len(prefixes) < 20 {
		t.Fatalf("parsed %d API prefixes from %s, want the whole API_PREFIXES list: %v", len(prefixes), frontendAPIRoutes, prefixes)
	}
	return prefixes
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
	for _, prefix := range frontendAPIPrefixes(t) {
		for _, path := range []string{prefix, prefix + "/", prefix + "/unregistered-path"} {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusNotFound {
				t.Errorf("GET %s = %d, want 404 (the frontend reserves %s for API requests)", path, rec.Code, prefix)
			}
		}
	}
}
