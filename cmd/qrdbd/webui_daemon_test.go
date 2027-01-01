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
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// embeddedAsset returns the path, under the web root, of one file of the
// embedded bundle other than index.html.
func embeddedAsset(t *testing.T) string {
	t.Helper()
	var asset string
	err := fs.WalkDir(webUIFS, "webui_dist", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if asset == "" && !d.IsDir() && p != "webui_dist/index.html" {
			asset = strings.TrimPrefix(p, "webui_dist")
		}
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, asset, "the staged bundle holds no asset besides index.html")
	return asset
}

// TestWebUIHandler_DaemonServesBundle starts the qrdbd_webui daemon through
// runStart with authentication on and fetches the web UI through its REST
// listener on the admin port (daemonPorts.admin) with no client credential: / is the bundle's index.html and an
// embedded asset is served as itself. It is the wiring runStart does
// (server.WithBundledWebUI), which the handler and REST bootstrap tests do
// not reach.
func TestWebUIHandler_DaemonServesBundle(t *testing.T) {
	asset := embeddedAsset(t)
	want, err := fs.ReadFile(webUIFS, "webui_dist"+asset)
	require.NoError(t, err)

	dir := t.TempDir()
	var base string
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		f := standaloneStartFlags(dir, p, "memory")
		f.authEnabled = true
		// No admin certificate is ever enrolled: the request below carries
		// no credential at all, as a browser opening the UI does.
		f.mtlsBindingPolicy = "enrolled"
		base = fmt.Sprintf("https://%s", net.JoinHostPort(testBindHost, strconv.Itoa(p.admin)))
		return runStartLaunch(t, f, hookFired(serving))
	})
	// A failed assertion below stops the daemon through startDaemon's
	// shutdown guard; a passing run stops it at the end.

	client, err := daemonCAClient(dir)
	require.NoError(t, err)

	get := func(path string) (int, string) {
		resp, err := client.Get(base + path)
		require.NoError(t, err, "GET %s", path)
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(body)
	}

	code, body := get("/")
	require.Equal(t, http.StatusOK, code, "GET / from the daemon: %s", body)
	require.Contains(t, body, "<html", "GET / is not the bundle's index.html")

	code, body = get(asset)
	require.Equal(t, http.StatusOK, code, "GET %s from the daemon", asset)
	require.Equal(t, string(want), body, "GET %s is not the embedded asset", asset)

	if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
		t.Fatalf("runStart returned an error after a clean shutdown: %v", err)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}
