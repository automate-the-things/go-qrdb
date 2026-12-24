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

//go:build etcdconformance

package main

import (
	"bufio"
	"bytes"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/cluster"
	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/result"
	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/versions"
)

const versionsFile = "../../versions.json"

func TestVersionsCheck(t *testing.T) {
	f, err := versions.Load(versionsFile)
	if err != nil {
		t.Fatal(err)
	}
	var pinned []string
	for _, e := range f.Minors {
		pinned = append(pinned, e.APIServer)
	}
	for name, tc := range map[string]struct {
		status int
		list   []string
		want   int
	}{
		"pinned minors are newest": {http.StatusOK, pinned, exitOK},
		"a newer minor":            {http.StatusOK, append([]string{"v0.999.0"}, pinned...), exitNotPassed},
		"the proxy fails":          {http.StatusBadGateway, pinned, exitError},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/k8s.io/apiserver/@v/list" {
					t.Errorf("asked for %s", r.URL.Path)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, strings.Join(tc.list, "\n"))
			}))
			defer srv.Close()
			var stderr bytes.Buffer
			if got := run([]string{"versions-check", "-versions", versionsFile, "-proxy", srv.URL}, io.Discard, &stderr); got != tc.want {
				t.Errorf("exit %d, want %d: %s", got, tc.want, &stderr)
			}
		})
	}
}

// The legs matrix prints are the legs result expects: reports for all of them
// pass, and removing one fails.
func TestMatrixAndResult(t *testing.T) {
	const suites = "cluster,storage"
	var stdout, stderr bytes.Buffer
	if got := run([]string{"matrix", "-versions", versionsFile, "-suites", suites}, &stdout, &stderr); got != exitOK {
		t.Fatalf("matrix: exit %d: %s", got, &stderr)
	}
	var m struct{ Minor, Suite []string }
	if err := json.Unmarshal(stdout.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	if len(m.Minor) != versions.MaxMinors || len(m.Suite) != 2 {
		t.Fatalf("matrix = %s", &stdout)
	}

	dir := t.TempDir()
	legs := filepath.Join(dir, "legs")
	if err := os.Mkdir(legs, 0o700); err != nil {
		t.Fatal(err)
	}
	var last string
	for _, minor := range m.Minor {
		for _, suite := range m.Suite {
			data, err := json.Marshal(result.Leg{Minor: minor, Suite: suite, Verdict: result.Passed, Tests: result.Tests{Passed: 1}})
			if err != nil {
				t.Fatal(err)
			}
			last = filepath.Join(legs, minor+"-"+suite+".json")
			if err := os.WriteFile(last, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}

	out := filepath.Join(dir, "result.json")
	args := []string{"result", "-versions", versionsFile, "-suites", suites, "-legs", legs, "-out", out,
		"-commit", strings.Repeat("a", 40), "-image-digest", "sha256:" + strings.Repeat("b", 64)}
	check := func(wantExit int) {
		t.Helper()
		stderr.Reset()
		if got := run(args, io.Discard, &stderr); got != wantExit {
			t.Fatalf("result: exit %d, want %d: %s", got, wantExit, &stderr)
		}
		data, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		var r result.Result
		if err := json.Unmarshal(data, &r); err != nil {
			t.Fatal(err)
		}
		if r.Passed != (wantExit == exitOK) || len(r.Legs) != len(m.Minor)*len(m.Suite) {
			t.Errorf("result.json = %s", data)
		}
	}
	check(exitOK)
	if err := os.Remove(last); err != nil {
		t.Fatal(err)
	}
	check(exitNotPassed)
}

func TestRun_UsageErrors(t *testing.T) {
	t.Setenv(cluster.EnvEndpoints, "") // forward has no cluster to serve
	for _, args := range [][]string{
		nil, {"nope"}, {"matrix"}, {"matrix", "-suites", "nope"},
		{"matrix", "-versions", versionsFile, "-suites", "cluster", "extra"},
		{"result", "-versions", versionsFile, "-suites", "cluster", "-legs", "absent"},
		{"forward"}, {"forward", "extra"},
	} {
		if got := run(args, io.Discard, io.Discard); got != exitError {
			t.Errorf("run(%q) = %d, want %d", args, got, exitError)
		}
	}
}

// forward prints the endpoint it serves, refuses an address that is not
// loopback, and exits 0 on SIGTERM with the endpoint gone.
func TestForward(t *testing.T) {
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	defer srv.Close()
	pair := srv.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cert, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	for path, b := range map[string]*pem.Block{
		cert: {Type: "CERTIFICATE", Bytes: pair.Certificate[0]}, keyFile: {Type: "PRIVATE KEY", Bytes: key},
	} {
		if err := os.WriteFile(path, pem.EncodeToMemory(b), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv(cluster.EnvEndpoints, srv.URL)
	t.Setenv(cluster.EnvCA, cert)
	t.Setenv(cluster.EnvCert, cert)
	t.Setenv(cluster.EnvKey, keyFile)

	var refusal bytes.Buffer
	if got := run([]string{"forward", "-listen", "0.0.0.0:0"}, io.Discard, &refusal); got != exitError || !strings.Contains(refusal.String(), "not a loopback address") {
		t.Fatalf("forward on every interface: exit %d: %s", got, &refusal)
	}

	stdout, w := io.Pipe()
	exit := make(chan int, 1)
	go func() {
		exit <- run([]string{"forward"}, w, io.Discard)
		_ = w.Close()
	}()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		t.Fatalf("forward printed %q: %v", line, err)
	}
	addr, ok := strings.CutPrefix(strings.TrimSpace(line), "http://127.0.0.1:")
	if !ok {
		t.Fatalf("forward printed %q, want a loopback endpoint", line)
	}
	c, err := net.Dial("tcp", "127.0.0.1:"+addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-exit:
		if got != exitOK {
			t.Errorf("forward: exit %d, want %d", got, exitOK)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("forward did not end on SIGTERM")
	}
	if c, err := net.Dial("tcp", "127.0.0.1:"+addr); err == nil {
		_ = c.Close()
		t.Error("the endpoint is still served")
	}
}
