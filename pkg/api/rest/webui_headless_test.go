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

//go:build !webui

package rest

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// consolePaths are the paths a webui build answers without a credential.
var consolePaths = []string{"/", "/index.html", "/favicon.ico", "/assets/index.js"}

// undefinedPath is a path no build ever defined.
const undefinedPath = "/never-defined-by-anyone"

// headlessServers returns a server that authenticates nobody and one that
// authenticates every caller as a tenant's user, both built with opts.
func headlessServers(t *testing.T, opts ...ServerOption) map[string]http.Handler {
	t.Helper()
	resolver := authmw.WithRoleResolver(authtest.BuiltInRoles(t))
	caller := &certScopeAuthenticator{}
	caller.as("acme", "bob")
	build := func(mw *authmw.AuthMiddleware) http.Handler {
		return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
			append([]ServerOption{WithAuthMiddleware(mw)}, opts...)...).Handler()
	}
	return map[string]http.Handler{
		"without a credential": build(authmw.New(&allowAllAuthorizer{}, resolver)),
		"with a credential":    build(authmw.New(&allowAllAuthorizer{}, resolver, authmw.WithAuthenticator(caller))),
	}
}

// TestHeadless_ConsolePathsAnswerAsAnUnknownPath: a build without the console
// cannot be told from its answer. For the page, the icon and an asset, the
// status, the headers and the body equal those of a path nobody defined, for a
// caller with a credential and for one without.
func TestHeadless_ConsolePathsAnswerAsAnUnknownPath(t *testing.T) {
	want := map[string]int{
		"without a credential": http.StatusUnauthorized,
		"with a credential":    http.StatusNotFound,
	}
	for name, h := range headlessServers(t) {
		t.Run(name, func(t *testing.T) {
			for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost} {
				serve := func(path string) *httptest.ResponseRecorder {
					rec := httptest.NewRecorder()
					h.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
					return rec
				}
				unknown := serve(undefinedPath)
				if unknown.Code != want[name] {
					t.Fatalf("%s %s = %d, want %d", method, undefinedPath, unknown.Code, want[name])
				}
				for _, path := range consolePaths {
					got := serve(path)
					if got.Code != unknown.Code {
						t.Errorf("%s %s = %d, an undefined path = %d", method, path, got.Code, unknown.Code)
					}
					if !maps.EqualFunc(got.Header(), unknown.Header(), slices.Equal[[]string]) {
						t.Errorf("%s %s headers = %v, an undefined path's = %v", method, path, got.Header(), unknown.Header())
					}
					if got.Body.String() != unknown.Body.String() {
						t.Errorf("%s %s body = %q, an undefined path's = %q", method, path, got.Body, unknown.Body)
					}
				}
			}
		})
	}
}

// TestHeadless_NoPublicBootstrapRoute: a headless server registers none of the
// console's public routes, not even with a handler set and the field a webui
// build reads set by hand.
func TestHeadless_NoPublicBootstrapRoute(t *testing.T) {
	page := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	forced := func(s *Server) { s.webUIPublic = true }
	for _, tc := range []struct {
		name string
		opts []ServerOption
	}{
		{"no handler", nil},
		{"a handler", []ServerOption{WithWebUI(page)}},
		{"a handler and the public field", []ServerOption{WithWebUI(page), forced}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := append([]ServerOption{WithAuthMiddleware(authmw.New(&allowAllAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t))))}, tc.opts...)
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", opts...)
			for _, pattern := range []string{"/", "/index.html", "/favicon.ico", "/assets/*"} {
				for _, method := range []string{http.MethodGet, http.MethodHead} {
					if _, ok := srv.routeOwners[authmw.RESTRouteKey(method, pattern)]; ok {
						t.Errorf("%s %s is a route of the headless build", method, pattern)
					}
				}
			}
			for _, path := range consolePaths {
				rec := httptest.NewRecorder()
				srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
				if rec.Code != http.StatusUnauthorized {
					t.Errorf("GET %s without a credential = %d, want 401", path, rec.Code)
				}
			}
		})
	}
}
