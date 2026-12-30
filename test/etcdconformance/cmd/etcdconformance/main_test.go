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
	"errors"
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

// errWrite is the error of a stdout that takes nothing.
var errWrite = errors.New("stdout is closed")

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errWrite }

// wantError runs args and checks that it exits with exitError and says want.
func wantError(t *testing.T, stdout io.Writer, want string, args ...string) {
	t.Helper()
	var stderr bytes.Buffer
	if got := run(args, stdout, &stderr); got != exitError {
		t.Errorf("run(%q) = %d, want %d", args, got, exitError)
	}
	if !strings.Contains(stderr.String(), want) {
		t.Errorf("run(%q) says %q, want it to contain %q", args, &stderr, want)
	}
}

func TestRun_ErrorsNameTheCause(t *testing.T) {
	const absent = "absent.json"
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no command":                     {nil, usage},
		"unknown command":                {[]string{"nope"}, usage},
		"versions-check: unknown flag":   {[]string{"versions-check", "-nope"}, "flag provided but not defined: -nope"},
		"versions-check: argument":       {[]string{"versions-check", "extra"}, `unexpected argument "extra"`},
		"versions-check: no versions":    {[]string{"versions-check", "-versions", absent}, absent},
		"versions-check: bad proxy URL":  {[]string{"versions-check", "-versions", versionsFile, "-proxy", "http://%zz"}, "invalid URL escape"},
		"versions-check: no proxy there": {[]string{"versions-check", "-versions", versionsFile, "-proxy", "nope://proxy"}, "unsupported protocol scheme"},
		"matrix: unknown suite":          {[]string{"matrix", "-suites", "nope"}, `unknown suite "nope"`},
		"matrix: no versions":            {[]string{"matrix", "-suites", "cluster", "-versions", absent}, absent},
		"up: unknown flag":               {[]string{"up", "-nope"}, "flag provided but not defined: -nope"},
		"up: no nodes":                   {[]string{"up", "-env", absent, "-ca", absent, "-cert", absent, "-key", absent}, "all required"},
		"up: no certificate files":       {[]string{"up", "-nodes", "192.0.2.11", "-env", absent, "-ca", absent, "-cert", absent, "-key", absent}, "open " + absent},
		"result: unknown flag":           {[]string{"result", "-nope"}, "flag provided but not defined: -nope"},
		"result: unknown suite":          {[]string{"result", "-suites", "nope"}, `unknown suite "nope"`},
		"result: no versions":            {[]string{"result", "-suites", "cluster", "-versions", absent}, absent},
	} {
		t.Run(name, func(t *testing.T) {
			wantError(t, io.Discard, tc.want, tc.args...)
		})
	}
}

// An answer that is cut short or has no end is an error, never a short list
// that the check would pass or fail on.
func TestVersionsCheck_BadProxyAnswer(t *testing.T) {
	for name, tc := range map[string]struct {
		answer http.HandlerFunc
		want   string
	}{
		"cut short": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, "v0.1.0")
		}, io.ErrUnexpectedEOF.Error()},
		"too long": {func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(bytes.Repeat([]byte("\n"), maxListBytes+1))
		}, "the list is over"},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(tc.answer)
			defer srv.Close()
			wantError(t, io.Discard, tc.want, "versions-check", "-versions", versionsFile, "-proxy", srv.URL)
		})
	}
}

func TestResult_BadInput(t *testing.T) {
	commit, digest := strings.Repeat("a", 40), "sha256:"+strings.Repeat("b", 64)
	for name, tc := range map[string]struct {
		commit string
		// prepare changes the empty legs directory and returns the -out path.
		prepare func(t *testing.T, legs string) string
		want    string
	}{
		"a malformed report": {commit, func(t *testing.T, legs string) string {
			if err := os.WriteFile(filepath.Join(legs, "bad.json"), []byte("{"), 0o600); err != nil {
				t.Fatal(err)
			}
			return filepath.Join(t.TempDir(), "result.json")
		}, "bad.json: unexpected end of JSON input"},
		"an unreadable report": {commit, func(t *testing.T, legs string) string {
			if err := os.Mkdir(filepath.Join(legs, "dir.json"), 0o700); err != nil {
				t.Fatal(err)
			}
			return filepath.Join(t.TempDir(), "result.json")
		}, "dir.json: is a directory"},
		"a short commit": {"abc", func(t *testing.T, _ string) string {
			return filepath.Join(t.TempDir(), "result.json")
		}, `commit "abc" is not a full commit hash`},
		"no directory for the result": {commit, func(t *testing.T, _ string) string {
			return filepath.Join(t.TempDir(), "absent", "result.json")
		}, "no such file or directory"},
	} {
		t.Run(name, func(t *testing.T) {
			legs := t.TempDir()
			out := tc.prepare(t, legs)
			wantError(t, io.Discard, tc.want, "result", "-versions", versionsFile, "-suites", "cluster",
				"-legs", legs, "-commit", tc.commit, "-image-digest", digest, "-out", out)
			if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("a result was written: Stat = %v", err)
			}
		})
	}
}

// A file that is no .json report is not read as a leg: the run is judged on
// the legs alone, here none, so it did not pass.
func TestResult_IgnoresOtherFiles(t *testing.T) {
	legs := t.TempDir()
	if err := os.WriteFile(filepath.Join(legs, "junit.xml"), []byte("<no json>"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	got := run([]string{"result", "-versions", versionsFile, "-suites", "cluster", "-legs", legs,
		"-commit", strings.Repeat("a", 40), "-image-digest", "sha256:" + strings.Repeat("b", 64),
		"-out", filepath.Join(t.TempDir(), "result.json")}, io.Discard, &stderr)
	if got != exitNotPassed || !strings.Contains(stderr.String(), "a leg failed or is missing") {
		t.Errorf("exit %d, want %d: %s", got, exitNotPassed, &stderr)
	}
}

// Output that cannot be written is an error of every command.
func TestRun_FailingStdout(t *testing.T) {
	f, err := versions.Load(versionsFile)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for _, e := range f.Minors {
			_, _ = io.WriteString(w, e.APIServer+"\n")
		}
	}))
	defer srv.Close()
	for _, args := range [][]string{
		{"versions-check", "-versions", versionsFile, "-proxy", srv.URL},
		{"matrix", "-versions", versionsFile, "-suites", "cluster"},
		{"result", "-versions", versionsFile, "-suites", "cluster", "-legs", t.TempDir(),
			"-commit", strings.Repeat("a", 40), "-image-digest", "sha256:" + strings.Repeat("b", 64),
			"-out", filepath.Join(t.TempDir(), "result.json")},
	} {
		wantError(t, failingWriter{}, errWrite.Error(), args...)
	}
}
