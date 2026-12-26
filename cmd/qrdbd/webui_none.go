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

//go:build qrdbd_webui && !qrdb_console

package main

import "net/http"

// webUIConsoleNotBuilt is the page a qrdbd_webui build without the
// qrdb_console tag serves: the web UI is built in the console repository,
// whose build stages it in webui_dist/ and adds the tag (webui_embed.go).
const webUIConsoleNotBuilt = "front end not built: build it from https://github.com/automate-the-things/qrdb-console\n"

// webUIHandler answers every route the REST server leaves unmatched with
// 404 and webUIConsoleNotBuilt, so an API path is still a 404 and a browser
// learns where the web UI comes from.
func webUIHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(webUIConsoleNotBuilt))
	})
}
