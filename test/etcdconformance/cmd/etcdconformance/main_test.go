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

//go:build etcdconformance

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/mod/semver"

	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/result"
	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/versions"
)

const versionsFile = "../../versions.json"

// testedCommit and testedDigest are what the runs in these tests test.
var (
	testedCommit = strings.Repeat("a", 40)
	testedDigest = "sha256:" + strings.Repeat("b", 64)
)

// passingReport is the report a passing leg writes, as decoded JSON, so that a
// test can write what the result package's own types cannot express.
func passingReport(t *testing.T, minor, suite string) map[string]any {
	t.Helper()
	f, err := versions.Load(versionsFile)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.Index(f.Names(), minor)
	if i < 0 {
		t.Fatalf("minor %s is not pinned", minor)
	}
	return map[string]any{
		"minor": minor, "suite": suite, "verdict": "passed",
		"commit": testedCommit, "image_digest": testedDigest, "kubernetes": f.Minors[i].Kubernetes,
		"tests": map[string]any{"passed": 1, "failed": 0, "skipped": 0},
	}
}

// writeReport writes report to the legs directory and returns its path.
func writeReport(t *testing.T, legs string, report map[string]any) string {
	t.Helper()
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(legs, fmt.Sprintf("%v-%v.json", report["minor"], report["suite"]))
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestVersionsCheck(t *testing.T) {
	f, err := versions.Load(versionsFile)
	if err != nil {
		t.Fatal(err)
	}
	var pinned []string
	for _, e := range f.Minors {
		pinned = append(pinned, e.APIServer)
	}
	// The newest pin's minor is published, the pinned patch is not.
	newest := len(pinned) - 1
	patchAbsent := append(slices.Clone(pinned[:newest]), semver.MajorMinor(pinned[newest])+".999")
	for name, tc := range map[string]struct {
		status int
		list   []string
		want   int
		says   string
	}{
		"pinned minors are newest": {http.StatusOK, pinned, exitOK, ""},
		"a newer minor":            {http.StatusOK, append([]string{"v0.999.0"}, pinned...), exitNotPassed, "1.999"},
		"a pinned patch is absent": {http.StatusOK, patchAbsent, exitNotPassed, pinned[newest]},
		"the proxy fails":          {http.StatusBadGateway, pinned, exitError, "502"},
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
			if !strings.Contains(stderr.String(), tc.says) {
				t.Errorf("stderr = %q, want it to contain %q", &stderr, tc.says)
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
			last = writeReport(t, legs, passingReport(t, minor, suite))
		}
	}

	out := filepath.Join(dir, "result.json")
	args := []string{"result", "-versions", versionsFile, "-suites", suites, "-legs", legs, "-out", out,
		"-commit", testedCommit, "-image-digest", testedDigest}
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
// A run whose legs all report a pass does not pass, and writes no result, when
// one report is of another build, or does not say what it tested or counted.
func TestResult_RefusesReport(t *testing.T) {
	const suite = "cluster"
	f, err := versions.Load(versionsFile)
	if err != nil {
		t.Fatal(err)
	}
	minor := f.Names()[0]
	set := func(key string, value any) func(map[string]any) {
		return func(report map[string]any) { report[key] = value }
	}
	drop := func(key string) func(map[string]any) {
		return func(report map[string]any) { delete(report, key) }
	}
	// inTests applies edit to the report's counts.
	inTests := func(edit func(map[string]any)) func(map[string]any) {
		return func(report map[string]any) { edit(report["tests"].(map[string]any)) }
	}
	type refusal struct {
		edit func(map[string]any)
		want string
	}
	cases := map[string]refusal{
		"no tests":            {drop("tests"), "tests.passed is missing"},
		"null tests":          {set("tests", nil), "tests.passed is missing"},
		"a renamed count":     {inTests(func(c map[string]any) { delete(c, "failed"); c["failures"] = 2 }), `unknown field "failures"`},
		"an extra count":      {inTests(set("errors", 2)), `unknown field "errors"`},
		"another minor's tag": {set("kubernetes", f.Minors[1].Kubernetes), "kubernetes"},
		"another commit":      {set("commit", strings.Repeat("c", 40)), "commit"},
		"another image":       {set("image_digest", "sha256:"+strings.Repeat("d", 64)), "image_digest"},
	}
	for _, key := range []string{"commit", "image_digest", "kubernetes"} {
		cases["no "+key] = refusal{drop(key), key}
		cases["null "+key] = refusal{set(key, nil), key}
		cases["empty "+key] = refusal{set(key, ""), key}
	}
	for _, key := range []string{"passed", "failed", "skipped"} {
		cases["no count "+key] = refusal{inTests(drop(key)), "tests." + key + " is missing"}
		cases["null count "+key] = refusal{inTests(set(key, nil)), "tests." + key + " is missing"}
		cases["negative count "+key] = refusal{inTests(set(key, -1)), "tests." + key + " is -1"}
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			legs, out := t.TempDir(), filepath.Join(t.TempDir(), "result.json")
			for _, m := range f.Names() {
				report := passingReport(t, m, suite)
				if m == minor {
					tc.edit(report)
				}
				writeReport(t, legs, report)
			}
			wantError(t, io.Discard, tc.want, "result", "-versions", versionsFile, "-suites", suite, "-legs", legs,
				"-commit", testedCommit, "-image-digest", testedDigest, "-out", out)
			if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("a result was written: Stat = %v", err)
			}
		})
	}
}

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
