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
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// webUIBundle is a stand-in for the embedded bundle: a page and one hashed
// asset, as vite emits them.
func webUIBundle() http.Handler {
	return NewSPAHandler(fstest.MapFS{
		"index.html":           &fstest.MapFile{Data: []byte("<html><script src=\"/assets/index-abc.js\"></script></html>")},
		"assets/index-abc.js":  &fstest.MapFile{Data: []byte("console.log(1)")},
		"assets/index-abc.css": &fstest.MapFile{Data: []byte("body{}")},
	})
}

// TestWebUIBootstrap_PublicWithAuthOn (#1790): with authentication on, a
// browser that presents no credential loads the web UI's page and assets (so
// it can reach invitation redemption), while every API route still refuses it.
func TestWebUIBootstrap_PublicWithAuthOn(t *testing.T) {
	mw := authmw.New(&allowAllAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithAuthMiddleware(mw),
		WithWebUI(webUIBundle()),
		WithPublicWebUIBootstrap(),
	)
	serve := func(method, path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(method, path, nil))
		return rec
	}

	for _, path := range []string{"/", "/assets/index-abc.js", "/assets/index-abc.css"} {
		rec := serve(http.MethodGet, path)
		if rec.Code != http.StatusOK {
			t.Errorf("unauthenticated GET %s = %d, want 200", path, rec.Code)
		}
	}
	// The file server canonicalises /index.html to /, itself public.
	if rec := serve(http.MethodGet, "/index.html"); rec.Code != http.StatusMovedPermanently || rec.Header().Get("Location") != "./" {
		t.Errorf("unauthenticated GET /index.html = %d to %q, want a 301 to the public page", rec.Code, rec.Header().Get("Location"))
	}
	if rec := serve(http.MethodGet, "/"); !strings.Contains(rec.Body.String(), "<html") {
		t.Errorf("unauthenticated GET / did not serve the page: %q", rec.Body.String())
	}
	if rec := serve(http.MethodGet, "/assets/missing.js"); rec.Code != http.StatusNotFound {
		t.Errorf("unauthenticated GET of a missing asset = %d, want 404", rec.Code)
	}

	for _, req := range [][2]string{
		{http.MethodGet, "/kv/foo"},
		{http.MethodPut, "/kv/foo"},
		{http.MethodGet, "/users"},
		{http.MethodGet, "/v1/config/settings"},
	} {
		rec := serve(req[0], req[1])
		if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusForbidden {
			t.Errorf("unauthenticated %s %s = %d, want 401 or 403", req[0], req[1], rec.Code)
		}
	}
	// A path outside the bootstrap routes is no public page either.
	if rec := serve(http.MethodGet, "/dashboard"); rec.Code != http.StatusUnauthorized && rec.Code != http.StatusForbidden {
		t.Errorf("unauthenticated GET /dashboard = %d, want 401 or 403", rec.Code)
	}
}

// TestWebUIBootstrap_CustomWebUIStaysBehindAuth (#1790): WithWebUI alone keeps
// its contract -- the handler is the authenticated not-found fallback -- so a
// caller without a credential is refused "/" and an asset, and only
// WithPublicWebUIBootstrap (the bundled UI) makes them public.
func TestWebUIBootstrap_CustomWebUIStaysBehindAuth(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []ServerOption
		want int
	}{
		{"WithWebUI only", []ServerOption{WithWebUI(webUIBundle())}, http.StatusUnauthorized},
		{"bundled opt-in", []ServerOption{WithWebUI(webUIBundle()), WithPublicWebUIBootstrap()}, http.StatusOK},
		{"opt-in without a web UI", []ServerOption{WithPublicWebUIBootstrap()}, http.StatusUnauthorized},
		// Options apply in order: a custom handler that replaces the bundled
		// one after the opt-in stays behind authentication.
		{"custom WithWebUI after the bundled opt-in", []ServerOption{WithWebUI(webUIBundle()), WithPublicWebUIBootstrap(), WithWebUI(webUIBundle())}, http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mw := authmw.New(&allowAllAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
			opts := append([]ServerOption{WithAuthMiddleware(mw)}, tc.opts...)
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", opts...)
			for _, path := range []string{"/", "/assets/index-abc.js"} {
				for _, method := range []string{http.MethodGet, http.MethodHead} {
					rec := httptest.NewRecorder()
					srv.Handler().ServeHTTP(rec, httptest.NewRequest(method, path, nil))
					if rec.Code != tc.want {
						t.Errorf("unauthenticated %s %s = %d, want %d", method, path, rec.Code, tc.want)
					}
				}
			}
		})
	}
}

// TestWebUIBootstrap_CredentialedRequests (#1790): a custom WithWebUI handler
// is reached behind authentication, so it sees the caller's identity. Under
// the bundled opt-in the bootstrap routes are public, and a public route skips
// authentication entirely (RESTMiddleware short-circuits before it), so a
// credentialed request is served there too, anonymous: the bundle's files are
// static and identical for every caller, and nothing about them depends on
// who asked. The app's API calls authenticate on their own routes.
func TestWebUIBootstrap_CredentialedRequests(t *testing.T) {
	var seen *auth.Identity
	custom := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = auth.IdentityFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
	})
	caller := &certScopeAuthenticator{}
	caller.as("acme", "bob")
	newMW := func() *authmw.AuthMiddleware {
		return authmw.New(&allowAllAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(caller))
	}

	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithAuthMiddleware(newMW()), WithWebUI(custom))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("credentialed GET / on a custom web UI = %d, want 200", rec.Code)
	}
	if seen == nil || seen.Subject != "bob" {
		t.Fatalf("custom web UI saw identity %+v, want subject bob", seen)
	}

	bundled := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithAuthMiddleware(newMW()), WithWebUI(webUIBundle()), WithPublicWebUIBootstrap())
	for _, path := range []string{"/", "/assets/index-abc.js"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer some-token")
		bundled.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("credentialed GET %s on the bundled web UI = %d, want 200", path, rec.Code)
		}
	}
}

// TestWebUIBootstrap_Head (#1790): HEAD of the page and of an asset answers
// 200 with GET's Content-Type and Content-Length and no body, never 405.
func TestWebUIBootstrap_Head(t *testing.T) {
	mw := authmw.New(&allowAllAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithAuthMiddleware(mw), WithWebUI(webUIBundle()), WithPublicWebUIBootstrap())
	for _, path := range []string{"/", "/assets/index-abc.js", "/assets/index-abc.css"} {
		get := httptest.NewRecorder()
		srv.Handler().ServeHTTP(get, httptest.NewRequest(http.MethodGet, path, nil))
		head := httptest.NewRecorder()
		srv.Handler().ServeHTTP(head, httptest.NewRequest(http.MethodHead, path, nil))
		if head.Code != http.StatusOK {
			t.Errorf("HEAD %s = %d, want 200", path, head.Code)
			continue
		}
		for _, h := range []string{"Content-Type", "Content-Length"} {
			if head.Header().Get(h) == "" || head.Header().Get(h) != get.Header().Get(h) {
				t.Errorf("HEAD %s %s = %q, GET's = %q", path, h, head.Header().Get(h), get.Header().Get(h))
			}
		}
		if head.Body.Len() != 0 {
			t.Errorf("HEAD %s wrote a %d-byte body", path, head.Body.Len())
		}
	}
}

// TestWebUI_SPAAnswersOnlyGetAndHead (#1790): the SPA serves files and its
// fallback page only for GET and HEAD. An authenticated write to a path no
// route owns, outside every API root, is a 404 as with no web UI, not HTML.
func TestWebUI_SPAAnswersOnlyGetAndHead(t *testing.T) {
	caller := &certScopeAuthenticator{}
	caller.as("acme", "bob")
	mw := authmw.New(&allowAllAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(caller))
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithAuthMiddleware(mw), WithWebUI(webUIBundle()), WithPublicWebUIBootstrap())
	for _, req := range [][2]string{
		{http.MethodPost, "/sqli/query"},
		{http.MethodPut, "/dashboard"},
		{http.MethodDelete, "/sqli/query"},
		{http.MethodPost, "/index.html"},
	} {
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(req[0], req[1], strings.NewReader("{}")))
		if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("authenticated %s %s = %d, want 404 (or 405 on a GET/HEAD-only route)", req[0], req[1], rec.Code)
		}
		if strings.Contains(rec.Body.String(), "<html") {
			t.Errorf("authenticated %s %s served the SPA page", req[0], req[1])
		}
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/sqli/query", strings.NewReader("{}")))
	if rec.Code != http.StatusNotFound {
		t.Errorf("authenticated POST /sqli/query = %d, want 404", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sqli/query", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<html") {
		t.Errorf("authenticated GET /sqli/query = %d, want the SPA page", rec.Code)
	}
}

// TestWebUIBootstrap_NotRegisteredWithoutWebUI: without a web UI the
// bootstrap routes do not exist, so "/" is no public route.
func TestWebUIBootstrap_NotRegisteredWithoutWebUI(t *testing.T) {
	mw := authmw.New(&allowAllAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithAuthMiddleware(mw))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code == http.StatusOK {
		t.Fatalf("GET / without a web UI = 200, want a refusal")
	}
}

// TestWebUI_UnregisteredInvitationAndGRPCWebAreNotTheSPA (#1790): with no
// invitation service, POST /invitations/redeem is a 404, and with gRPC-Web
// off a gRPC-Web call is a 404; neither gets the SPA page.
func TestWebUI_UnregisteredInvitationAndGRPCWebAreNotTheSPA(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWebUI(webUIBundle()))
	for _, path := range []string{"/invitations/redeem", "/grpc-web/qrdb.v1.QRDBService/Get"} {
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}")))
		if rec.Code != http.StatusNotFound {
			t.Errorf("POST %s = %d, want 404", path, rec.Code)
		}
		if strings.Contains(rec.Body.String(), "<html") {
			t.Errorf("POST %s served the SPA page", path)
		}
	}
}
