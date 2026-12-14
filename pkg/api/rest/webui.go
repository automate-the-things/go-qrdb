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
	"io/fs"
	"net/http"
	"strings"
)

// NewSPAHandler creates an http.Handler that serves static files from the
// given filesystem and falls back to index.html for SPA client-side routing.
// Asset paths (containing a dot in the last segment) that don't exist return
// 404; all other paths return index.html.
func NewSPAHandler(assets fs.FS) http.Handler {
	fileServer := http.FileServer(http.FS(assets))
	return &spaHandler{
		assets:     assets,
		fileServer: fileServer,
	}
}

type spaHandler struct {
	assets     fs.FS
	fileServer http.Handler
}

func (h *spaHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The web UI is read-only: only GET and HEAD load a file or the app.
	// Any other method on a path no route owns answers 404, as it does
	// with no web UI, never the SPA page.
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.NotFound(w, r)
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/")
	if path == "" {
		path = "index.html"
	}

	// Never intercept API paths: an API route that is not registered (its
	// feature off, or a typo) gets a 404, never the SPA page with a 200.
	if isAPIPath(path) {
		http.NotFound(w, r)
		return
	}

	// Try to serve the exact file.
	if _, err := fs.Stat(h.assets, path); err == nil {
		h.fileServer.ServeHTTP(w, r)
		return
	}

	// If the path looks like a static asset (has a file extension), return 404.
	lastSlash := strings.LastIndex(path, "/")
	lastSegment := path
	if lastSlash >= 0 {
		lastSegment = path[lastSlash+1:]
	}
	if strings.Contains(lastSegment, ".") {
		http.NotFound(w, r)
		return
	}

	// SPA fallback: serve index.html for client-side routing.
	r.URL.Path = "/"
	h.fileServer.ServeHTTP(w, r)
}

// apiRootSegments are the first path segments the REST server routes, every
// one of them conditionally registered somewhere, plus /api and /debug. It
// holds every API root the web console (https://github.com/automate-the-things/qrdb-console)
// sends to the server (TestAPIRootSegments_CoverFrontendAPIPrefixes pins them), so a path
// the UI sends to the server is never answered with the SPA page. A
// request under one of them is never answered by the SPA: the web UI routes
// with the URL hash, so it owns no path under these roots.
var apiRootSegments = map[string]struct{}{
	"admin": {}, "api": {}, "audit": {}, "authfactor": {}, "backup": {}, "barrier": {},
	"batch": {}, "capabilities": {}, "ceremony": {}, "certs": {}, "cluster": {},
	"collection": {}, "databases": {}, "debug": {}, "drain": {}, "groups": {},
	"grpc-web": {}, "index": {}, "invitations": {}, "kv": {}, "lease": {}, "lock": {},
	"mcp": {}, "membership": {}, "metrics": {}, "peers": {}, "permissions": {},
	"rebalance": {}, "roles": {}, "seal": {}, "snapshot": {}, "sql": {}, "status": {},
	"tenants": {}, "ts": {}, "tx": {}, "users": {}, "vector": {}, "vlog": {},
	"watch": {},
}

// isAPIPath reports whether path (without its leading slash) lies under an
// API root: a segment of apiRootSegments, a versioned root such as v1, or a
// health endpoint (health, healthz, ...).
func isAPIPath(path string) bool {
	seg, _, _ := strings.Cut(path, "/")
	if _, ok := apiRootSegments[seg]; ok {
		return true
	}
	if strings.HasPrefix(seg, "health") {
		return true
	}
	return isVersionSegment(seg)
}

// isVersionSegment reports whether seg is "v" followed by one or more digits.
func isVersionSegment(seg string) bool {
	if len(seg) < 2 || seg[0] != 'v' {
		return false
	}
	for _, c := range seg[1:] {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
