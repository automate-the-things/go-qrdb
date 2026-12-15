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
