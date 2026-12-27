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
