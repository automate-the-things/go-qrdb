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

//go:build !integration && qrdbd_webui && qrdb_console

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWebUIHandler_ServesEmbeddedIndex checks the qrdbd_webui build (make
// build, #1790) serves the staged bundle's index.html at the root.
func TestWebUIHandler_ServesEmbeddedIndex(t *testing.T) {
	h := webUIHandler()
	require.NotNil(t, h, "webUIHandler must serve the embedded web UI under qrdbd_webui")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "<html")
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
