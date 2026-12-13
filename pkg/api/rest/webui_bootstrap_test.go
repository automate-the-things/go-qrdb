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
