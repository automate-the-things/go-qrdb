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
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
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
	for _, args := range [][]string{
		nil, {"nope"}, {"matrix"}, {"matrix", "-suites", "nope"},
		{"matrix", "-versions", versionsFile, "-suites", "cluster", "extra"},
		{"result", "-versions", versionsFile, "-suites", "cluster", "-legs", "absent"},
	} {
		if got := run(args, io.Discard, io.Discard); got != exitError {
			t.Errorf("run(%q) = %d, want %d", args, got, exitError)
		}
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

// standIn is two nodes of a cluster, 127.0.0.1 and localhost, both served by
// one admin API and one etcd listener under mutual TLS.
type standIn struct {
	ca, cert, key       string
	adminPort, etcdPort string
	// createStatus is the admin API's answer to the create.
	createStatus int

	mu sync.Mutex
	// requests are the admin API's, as "method path body".
	requests []string
	// asked are the hosts whose etcd listener was asked for its Status.
	asked []string
}

// seen returns the admin requests and the etcd hosts asked so far.
func (s *standIn) seen() (requests, asked []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requests...), append([]string(nil), s.asked...)
}

func (s *standIn) admin(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, r.Method+" "+r.URL.Path+" "+string(body))
	if r.Method == http.MethodPost {
		w.WriteHeader(s.createStatus)
		_, _ = io.WriteString(w, "the create's answer")
	}
}

// etcd answers Maintenance Status and KV Txn, unary gRPC calls, with an empty
// response: a five-byte frame header of no compression and no bytes. It records
// the node each Status asked.
func (s *standIn) etcd(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	w.Header().Set("Content-Type", "application/grpc")
	switch r.URL.Path {
	case "/etcdserverpb.Maintenance/Status":
		host, _, _ := net.SplitHostPort(r.Host)
		s.mu.Lock()
		s.asked = append(s.asked, host)
		s.mu.Unlock()
	case "/etcdserverpb.KV/Txn":
	default:
		w.Header().Set("Grpc-Status", "12") // UNIMPLEMENTED
		return
	}
	_, _ = w.Write(make([]byte, 5))
	w.Header().Set(http.TrailerPrefix+"Grpc-Status", "0")
}

// startStandIn starts the nodes. One self-signed certificate is the CA, the
// nodes' certificate and the admin's; each file has its own name.
func startStandIn(t *testing.T, createStatus int) *standIn {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "admin"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, DNSNames: []string{"localhost"},
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true, IsCA: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, kind string, der []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	s := &standIn{
		createStatus: createStatus,
		ca:           write("ca.pem", "CERTIFICATE", der),
		cert:         write("admin.pem", "CERTIFICATE", der),
		key:          write("admin-key.pem", "EC PRIVATE KEY", keyDER),
	}
	pool := x509.NewCertPool()
	if ca, err := os.ReadFile(s.ca); err != nil || !pool.AppendCertsFromPEM(ca) {
		t.Fatalf("the CA does not read back: %v", err)
	}
	serve := func(h http.HandlerFunc) string {
		srv := httptest.NewUnstartedServer(h)
		srv.EnableHTTP2 = true
		srv.TLS = &tls.Config{
			Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
			ClientAuth:   tls.RequireAndVerifyClientCert, ClientCAs: pool, MinVersion: tls.VersionTLS13,
		}
		srv.StartTLS()
		t.Cleanup(srv.Close)
		return strconv.Itoa(srv.Listener.Addr().(*net.TCPAddr).Port)
	}
	s.adminPort, s.etcdPort = serve(s.admin), serve(s.etcd)
	return s
}

// args is the up command against s that writes env, then the extra flags.
func (s *standIn) args(env string, extra ...string) []string {
	return append([]string{"up", "-nodes", "127.0.0.1,localhost", "-admin-port", s.adminPort, "-port", s.etcdPort,
		"-ca", s.ca, "-cert", s.cert, "-key", s.key, "-env", env, "-timeout", "30s"}, extra...)
}

func TestUp(t *testing.T) {
	s := startStandIn(t, http.StatusCreated)
	env := filepath.Join(t.TempDir(), "cluster.env")
	var stdout, stderr bytes.Buffer
	if got := run(s.args(env, "-database", "legs"), &stdout, &stderr); got != exitOK {
		t.Fatalf("exit %d, want %d: %s", got, exitOK, &stderr)
	}

	requests, asked := s.seen()
	if want := []string{
		`POST /v1/databases {"backend":"raft","name":"legs"}`,
		`PATCH /v1/databases/legs/etcd {"enabled":true,"listenAddr":"0.0.0.0:` + s.etcdPort + `"}`,
	}; !reflect.DeepEqual(requests, want) {
		t.Errorf("admin requests = %q, want %q", requests, want)
	}
	if want := []string{"127.0.0.1", "localhost"}; !reflect.DeepEqual(asked, want) {
		t.Errorf("waited for the listeners of %q, want %q", asked, want)
	}

	want := cluster.Config{
		Endpoints: []string{"https://127.0.0.1:" + s.etcdPort, "https://localhost:" + s.etcdPort},
		CAFile:    s.ca, CertFile: s.cert, KeyFile: s.key,
	}
	data, err := os.ReadFile(env)
	if err != nil {
		t.Fatal(err)
	}
	vars := map[string]string{}
	for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		name, value, ok := strings.Cut(line, "=")
		if !ok {
			t.Errorf("the environment has the line %q, want NAME=value", line)
		}
		vars[name] = value
	}
	got, err := cluster.FromEnv(func(name string) string { return vars[name] })
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("the environment reads back as %+v, %v, want %+v", got, err, want)
	}
	info, err := os.Stat(env)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode() != 0o600 {
		t.Errorf("the environment file has mode %v, want -rw-------", info.Mode())
	}
	if want := "etcd listener of legs serving on " + strings.Join(want.Endpoints, ", ") + "\n"; stdout.String() != want {
		t.Errorf("stdout = %q, want %q", &stdout, want)
	}
}

// Arguments up cannot work with end it before it asks the cluster anything.
func TestUp_BadArguments(t *testing.T) {
	s := startStandIn(t, http.StatusCreated)
	env := filepath.Join(t.TempDir(), "cluster.env")
	const required = "-nodes, -env, -ca, -cert and -key are all required"
	for name, tc := range map[string]struct{ extra, want string }{
		"unknown flag": {"-nope", "flag provided but not defined: -nope"},
		"argument":     {"extra", `unexpected argument "extra"`},
		"no nodes":     {"-nodes=", required},
		"no env":       {"-env=", required},
		"no CA":        {"-ca=", required},
		"no cert":      {"-cert=", required},
		"no key":       {"-key=", required},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout bytes.Buffer
			wantError(t, &stdout, tc.want, s.args(env, tc.extra)...)
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want none", &stdout)
			}
		})
	}
	wantError(t, io.Discard, required, "up")
	if requests, _ := s.seen(); len(requests) != 0 {
		t.Errorf("admin requests = %q, want none", requests)
	}
	if _, err := os.Stat(env); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("an environment was written: Stat = %v", err)
	}
}

// A cluster that does not come up is an error, and leaves no environment a
// leg could read.
func TestUp_ClusterError(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		extra  []string
		want   string
	}{
		"the create is refused": {http.StatusConflict, nil, "status 409: the create's answer"},
		"never ready":           {http.StatusServiceUnavailable, []string{"-timeout", "200ms"}, "gave up"},
	} {
		t.Run(name, func(t *testing.T) {
			s := startStandIn(t, tc.status)
			env := filepath.Join(t.TempDir(), "cluster.env")
			var stdout bytes.Buffer
			args := s.args(env, tc.extra...)
			wantError(t, &stdout, "etcdconformance up: create database etcd-conformance: ", args...)
			wantError(t, &stdout, tc.want, args...)
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want none", &stdout)
			}
			if _, err := os.Stat(env); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("an environment was written: Stat = %v", err)
			}
		})
	}
}

func TestUp_FailingOutput(t *testing.T) {
	s := startStandIn(t, http.StatusCreated)
	dir := t.TempDir()

	absent := filepath.Join(dir, "absent", "cluster.env")
	var stdout bytes.Buffer
	wantError(t, &stdout, absent+": no such file or directory", s.args(absent)...)
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q beside no environment, want none", &stdout)
	}

	wantError(t, failingWriter{}, errWrite.Error(), s.args(filepath.Join(dir, "cluster.env"))...)
}
