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

package main

import (
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// One client certificate flag without the other is refused before any
// request, naming the missing flag (#2930).
func TestClientQueries_OneClientCertFlagRefused(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = io.WriteString(w, "{}")
	}))
	defer srv.Close()
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	writeServerCA(t, srv, caFile)

	for _, command := range []string{"status", "peers"} {
		for given, missing := range map[string]string{
			"--tls-cert-file": "--tls-key-file",
			"--tls-key-file":  "--tls-cert-file",
		} {
			t.Run(command+given, func(t *testing.T) {
				requests.Store(0)
				_, err := executeRoot(t, command,
					"--address", strings.TrimPrefix(srv.URL, "https://"),
					"--tls-ca-file", caFile,
					given, "client.pem")
				if err == nil || !strings.Contains(err.Error(), "requires "+missing) {
					t.Fatalf("%s with only %s: err = %v, want one naming %s", command, given, err, missing)
				}
				if n := requests.Load(); n != 0 {
					t.Fatalf("%s with only %s sent %d requests, want none", command, given, n)
				}
			})
		}
	}
}

// run prints a command's error on stderr once (#2930).
func TestRun_PrintsErrorOnce(t *testing.T) {
	stderr, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stderr.Close() }()
	savedArgs, savedStderr := os.Args, os.Stderr
	t.Cleanup(func() { os.Args, os.Stderr = savedArgs, savedStderr })
	os.Args, os.Stderr = []string{"qrdbd", "no-such-command"}, stderr

	if code := run(); code != 1 {
		t.Fatalf("run() = %d, want 1", code)
	}
	out, err := os.ReadFile(stderr.Name())
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(out), `unknown command "no-such-command"`); n != 1 {
		t.Fatalf("stderr names the error %d times, want once: %q", n, out)
	}
}

// writeServerCA writes srv's certificate as a PEM trust file.
func writeServerCA(t *testing.T, srv *httptest.Server, path string) {
	t.Helper()
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}
