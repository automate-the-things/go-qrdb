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

//go:build !integration && webui

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWebUIHandler_ServesEmbeddedIndex checks the webui build (make
// build-server-webui, #1790) serves the staged bundle's index.html at the root.
func TestWebUIHandler_ServesEmbeddedIndex(t *testing.T) {
	h := webUIHandler()
	require.NotNil(t, h, "webUIHandler must serve the embedded web UI under the webui tag")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "<html")
}

// TestConsoleServerOptions_WebUIAddsTheBundle: the webui daemon passes the one
// option that serves the embedded console.
func TestConsoleServerOptions_WebUIAddsTheBundle(t *testing.T) {
	assert.Len(t, consoleServerOptions(), 1)
}

// TestWebUIHandler_APIPathsAreNotTheSPA: the embedded handler is the REST
// server's fallback for unmatched routes, so an API path (an unregistered
// /sql, an unknown /api/... path) must get a 404, never index.html with 200.
func TestWebUIHandler_APIPathsAreNotTheSPA(t *testing.T) {
	h := webUIHandler()
	require.NotNil(t, h)

	for _, path := range []string{"/sql", "/sql/query", "/api/unknown", "/v1/nope"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		assert.Equal(t, http.StatusNotFound, rec.Code, "GET %s", path)
		assert.NotContains(t, rec.Body.String(), "<html", "GET %s served the SPA page", path)
	}
}
