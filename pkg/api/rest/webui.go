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
	"io/fs"
	"net/http"
	"strings"

	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// The console's code: the handler that serves the bundle and the public routes
// that load it. Only a build with the tag webui compiles this file; without it
// webui_headless.go stands in and adds nothing.

// WithPublicWebUIBootstrap makes the web UI's page ("/", "/index.html"), icon
// and bundle assets ("/assets/*") public routes for GET and HEAD, so a browser
// without a credential loads the app and reaches invitation redemption from
// it. It is for the bundled web UI only (qrdbd), whose files are static and
// identical for every caller; a custom WithWebUI handler stays behind
// authentication. It has no effect without WithWebUI, and a later WithWebUI
// clears it.
func WithPublicWebUIBootstrap() ServerOption {
	return func(s *Server) { s.webUIPublic = true }
}

// registerWebUIBootstrap registers the GET and HEAD routes that load the
// embedded web UI -- its page and the bundle's hashed assets -- as public
// routes, when a web UI is configured with WithPublicWebUIBootstrap (the
// bundled UI). They are public so a browser without a client certificate or
// session can load the app and reach invitation redemption (the no-login
// verb) from it; every API route still authenticates. A public route skips
// authentication entirely, so a request that does present a credential is
// served anonymous here: the files are static and identical for every
// caller, and the app's API calls authenticate on their own routes. Each
// path is spelled as a literal so test/buildgates' public-surface gate sees
// and reviews it. Without the opt-in none of them is registered: a custom
// WithWebUI handler is reached only through the authenticated not-found
// fallback, and without a web UI "/" stays an authenticated 404. A route a
// capability module already registered stays the module's.
func (s *Server) registerWebUIBootstrap() {
	if s.webUI == nil || !s.webUIPublic {
		return
	}
	if s.webUIRouteFree(http.MethodGet, "/") {
		s.public(http.MethodGet, "/", s.webUI.ServeHTTP)
	}
	if s.webUIRouteFree(http.MethodHead, "/") {
		s.public(http.MethodHead, "/", s.webUI.ServeHTTP)
	}
	if s.webUIRouteFree(http.MethodGet, "/index.html") {
		s.public(http.MethodGet, "/index.html", s.webUI.ServeHTTP)
	}
	if s.webUIRouteFree(http.MethodHead, "/index.html") {
		s.public(http.MethodHead, "/index.html", s.webUI.ServeHTTP)
	}
	if s.webUIRouteFree(http.MethodGet, "/favicon.ico") {
		s.public(http.MethodGet, "/favicon.ico", s.webUI.ServeHTTP)
	}
	if s.webUIRouteFree(http.MethodHead, "/favicon.ico") {
		s.public(http.MethodHead, "/favicon.ico", s.webUI.ServeHTTP)
	}
	if s.webUIRouteFree(http.MethodGet, "/assets/*") {
		s.public(http.MethodGet, "/assets/*", s.webUI.ServeHTTP)
	}
	if s.webUIRouteFree(http.MethodHead, "/assets/*") {
		s.public(http.MethodHead, "/assets/*", s.webUI.ServeHTTP)
	}
}

// webUIRouteFree reports whether no route is registered yet for method and
// pattern.
func (s *Server) webUIRouteFree(method, pattern string) bool {
	_, taken := s.routeOwners[authmw.RESTRouteKey(method, pattern)]
	return !taken
}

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
