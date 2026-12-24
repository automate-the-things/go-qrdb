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

//go:build qrdbd_webui && qrdb_console

package main

import (
	"embed"
	"io/fs"
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
)

//go:embed webui_dist/*
var webUIFS embed.FS

// The web UI is built in automate-the-things/qrdb-console; its build stages
// the bundle in webui_dist/ and adds the qrdb_console tag. Without the tag,
// webui_none.go serves a line naming the console repository instead.

// webUIHandler returns an http.Handler that serves the embedded Svelte web UI
// with SPA fallback to index.html.
func webUIHandler() http.Handler {
	sub, err := fs.Sub(webUIFS, "webui_dist")
	if err != nil {
		panic("webui: failed to create sub filesystem: " + err.Error())
	}
	return rest.NewSPAHandler(sub)
}
