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
// one of them conditionally registered somewhere, plus /api and /debug, and
// the API roots of the web console (qrdb-console) as pinned in
// consoleAPIPrefixes in webui_test.go. Nothing reads the console's own list:
// when qrdb-console adds an API root, that root goes into this map and into
// consoleAPIPrefixes by hand. A request under one of them is never answered by the SPA: the web UI routes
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
