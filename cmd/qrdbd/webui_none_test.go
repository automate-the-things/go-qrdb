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

//go:build !integration && qrdbd_webui && !qrdb_console

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWebUIHandler_ConsoleNotBuilt: a qrdbd_webui build without the
// console's bundle answers every unmatched route, the root and API paths
// alike, with 404 and the line naming the console repository.
func TestWebUIHandler_ConsoleNotBuilt(t *testing.T) {
	h := webUIHandler()
	require.NotNil(t, h)

	for _, path := range []string{"/", "/index.html", "/sql", "/api/unknown"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		assert.Equal(t, http.StatusNotFound, rec.Code, "GET %s", path)
		assert.Contains(t, rec.Body.String(), "https://github.com/automate-the-things/qrdb-console", "GET %s", path)
		assert.NotContains(t, rec.Body.String(), "<html", "GET %s", path)
	}
}
