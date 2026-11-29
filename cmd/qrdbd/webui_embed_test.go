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

//go:build !integration && qrdbd_webui

// These tests run under `make test-webui-embed`, which stages the fixture
// cmd/qrdbd/testdata/webui_dist into cmd/qrdbd/webui_dist; they hold for a
// real staged frontend dist too, since they compare against its index.html.

package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// embeddedIndex returns the index.html the qrdbd_webui build embedded.
func embeddedIndex(t *testing.T) string {
	t.Helper()
	b, err := webUIFS.ReadFile("webui_dist/index.html")
	require.NoError(t, err, "the qrdbd_webui build must embed webui_dist/index.html")
	require.NotEmpty(t, b)
	return string(b)
}

func serveWebUI(t *testing.T, path string) *http.Response {
	t.Helper()
	h := webUIHandler()
	require.NotNil(t, h, "the qrdbd_webui build must return a web UI handler")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec.Result()
}

func TestWebUIEmbed_RootServesIndex(t *testing.T) {
	want := embeddedIndex(t)
	resp := serveWebUI(t, "/")
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Contains(t, resp.Header.Get("Content-Type"), "text/html")
	assert.Equal(t, want, string(body))
}

func TestWebUIEmbed_UnknownSPAPathFallsBackToIndex(t *testing.T) {
	want := embeddedIndex(t)
	resp := serveWebUI(t, "/admin/tenants/no-such-view")
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Contains(t, resp.Header.Get("Content-Type"), "text/html")
	assert.Equal(t, want, string(body))
}
