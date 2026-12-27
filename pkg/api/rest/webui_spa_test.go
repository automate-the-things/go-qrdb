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

func TestSPAHandler_APIPathReturns404(t *testing.T) {
	fsys := fstest.MapFS{
		"index.html": &fstest.MapFile{Data: []byte("<html/>")},
	}
	handler := NewSPAHandler(fsys)

	req := httptest.NewRequest(http.MethodGet, "/v1/kv/key", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Errorf("expected 404 for API path, got %d", rec.Code)
	}
}

// TestSPAHandler_APIRootsNeverFallBack: a path under any API root the REST
// server routes (registered or not on this node) is a 404, never index.html
// with a 200; client-side paths outside them still fall back.
func TestSPAHandler_APIRootsNeverFallBack(t *testing.T) {
	fsys := fstest.MapFS{
		"index.html": &fstest.MapFile{Data: []byte("<html/>")},
	}
	handler := NewSPAHandler(fsys)
	serve := func(path string) int {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}
	for _, path := range []string{
		"/sql", "/sql/query", "/api", "/api/unknown", "/admin/topology",
		"/v2/anything", "/healthz", "/tx", "/vector/search", "/watch/x",
		"/lease/1", "/membership", "/invitations/redeem", "/invitations",
		"/grpc-web/qrdb.v1.QRDBService/Get", "/grpc-web",
	} {
		if code := serve(path); code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404 (not the SPA page)", path, code)
		}
	}
	for _, path := range []string{"/", "/dashboard", "/sqlite-notes", "/version", "/v1x"} {
		if code := serve(path); code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200 (the SPA page)", path, code)
		}
	}
}

func TestSPAHandler_StaticAssetNotFound(t *testing.T) {
	fsys := fstest.MapFS{
		"index.html": &fstest.MapFile{Data: []byte("<html/>")},
	}
	handler := NewSPAHandler(fsys)

	// Path with extension that doesn't exist in FS — should return 404.
	req := httptest.NewRequest(http.MethodGet, "/missing.js", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Errorf("expected 404 for missing asset, got %d", rec.Code)
	}
}

func TestSPAHandler_ServesExistingAsset(t *testing.T) {
	cssContent := []byte("body{color:red}")
	fsys := fstest.MapFS{
		"index.html": &fstest.MapFile{Data: []byte("<html/>")},
		"app.css":    &fstest.MapFile{Data: cssContent},
	}
	handler := NewSPAHandler(fsys)

	req := httptest.NewRequest(http.MethodGet, "/app.css", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for existing asset, got %d", rec.Code)
	}
}
