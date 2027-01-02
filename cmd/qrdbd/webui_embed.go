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

package main

import (
	"embed"
	"io/fs"
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// The web UI is built in automate-the-things/qrdb-console and its bundle is
// staged in webui_dist/. With nothing staged there the pattern matches no
// file and the build stops, so a webui build always holds the console.

//go:embed webui_dist/*
var webUIFS embed.FS

// consoleServerOptions returns the option that serves the embedded console.
func consoleServerOptions() []server.ServerOption {
	return []server.ServerOption{server.WithBundledWebUI(webUIHandler())}
}

// webUIHandler returns an http.Handler that serves the embedded Svelte web UI
// with SPA fallback to index.html.
func webUIHandler() http.Handler {
	sub, err := fs.Sub(webUIFS, "webui_dist")
	if err != nil {
		panic("webui: failed to create sub filesystem: " + err.Error())
	}
	return rest.NewSPAHandler(sub)
}
