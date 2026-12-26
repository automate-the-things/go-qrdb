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

package buildgates

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// goTestPkgsScope is the GO_TEST_PKGS value the scoped half of TestMakefileGoTestPkgs passes: one
// package of the api-keys unit leg and one of the service leg, both in the root module.
const goTestPkgsScope = "./pkg/api/errclass ./pkg/engine"

// freshCoverDir makes a new, empty COVER_DIR for a real coverage-leg or coverage-merge run and
// returns it relative to the repository root, as coverage-leg requires, and absolute. It lies under
// the ignored coverage/ directory and is unique to the call: two runs of this test in one checkout
// (a second go test of the package, or make test beside make check-action-pins) once shared one
// fixed directory, and each run's reset removed the leg profiles the other's make had just written.
func freshCoverDir(t *testing.T) (rel, abs string) {
	t.Helper()
	root := repoRoot(t)
	parent := filepath.Join(root, "coverage")
	if err := os.MkdirAll(parent, 0o750); err != nil {
		t.Fatal(err)
	}
	pruneStaleCoverDirs(t, parent, time.Now().Add(-staleCoverDirAge))
	abs, err := os.MkdirTemp(parent, coverDirPrefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(abs) })
	rel, err = filepath.Rel(root, abs)
	if err != nil {
		t.Fatal(err)
	}
	return filepath.ToSlash(rel), abs
}

// coverDirPrefix names the directories freshCoverDir makes under coverage/.
const coverDirPrefix = "go-test-pkgs-test-"

// staleCoverDirAge is the age past which a directory freshCoverDir made is left over from a run that
// was killed before its cleanup (a CI timeout, a -timeout panic): no run of this test lasts as long.
const staleCoverDirAge = 6 * time.Hour

// pruneStaleCoverDirs removes the directories freshCoverDir made under parent that were last changed
// before cutoff, so killed runs do not pile them up; a running test's directory is younger and stays.
func pruneStaleCoverDirs(t *testing.T, parent string, cutoff time.Time) {
	t.Helper()
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatalf("list %s for stale cover directories: %v", parent, err)
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), coverDirPrefix) {
			continue
		}
		info, err := e.Info()
		if err != nil || !info.ModTime().Before(cutoff) {
			continue
		}
		if err := os.RemoveAll(filepath.Join(parent, e.Name())); err != nil {
			t.Fatalf("remove stale cover directory %s: %v", e.Name(), err)
		}
	}
}

// scopeEnv returns the environment a make run gets: this process's, without any GO_TEST_PKGS,
// GO_LINT_PKGS, COVER_LEG or make state of its own, plus extra (NAME=value entries).
func scopeEnv(extra ...string) []string {
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		switch name {
		case "GO_TEST_PKGS", "GO_LINT_PKGS", "COVER_LEG", "MAKEFLAGS", "MAKELEVEL", "MFLAGS":
			continue
		}
		env = append(env, kv)
	}
	return append(env, extra...)
}

// runMake runs cmd, a make invocation built by the caller, in the repository root with
// scopeEnv(extra...) and the shared go list answers, and returns its combined output and error.
func runMake(t *testing.T, cmd *exec.Cmd, extra ...string) (string, error) {
	t.Helper()
	cmd.Dir = repoRoot(t)
	cmd.Env = sharedGoEnv(scopeEnv(extra...))
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// mustMake is runMake that fails the test when make fails.
func mustMake(t *testing.T, cmd *exec.Cmd, extra ...string) string {
	t.Helper()
	out, err := runMake(t, cmd, extra...)
	if err != nil {
		t.Fatalf("%s: %v\n%s", strings.Join(cmd.Args, " "), err, out)
	}
	return out
}

// makeStdout runs cmd like mustMake but returns its stdout alone: a go command's warning on
// stderr (a module-cache .tmp file another writer holds, say) is no package name. Stderr goes
// into the failure message only.
func makeStdout(t *testing.T, cmd *exec.Cmd, extra ...string) string {
	t.Helper()
	cmd.Dir = repoRoot(t)
	cmd.Env = sharedGoEnv(scopeEnv(extra...))
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("%s: %v\n%s%s", strings.Join(cmd.Args, " "), err, stdout.String(), stderr.String())
	}
	return stdout.String()
}

// goWrapper returns a GO command for make that writes line to stderr and then runs the real go
// command, exiting with status instead if status is not 0.
func goWrapper(t *testing.T, line string, status int) string {
	t.Helper()
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	tail := fmt.Sprintf("exec %q \"$@\"\n", goBin)
	if status != 0 {
		tail = fmt.Sprintf("%q \"$@\" >/dev/null 2>&1\nexit %d\n", goBin, status)
	}
	path := filepath.Join(t.TempDir(), "go")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' %q >&2\n%s", line, tail)
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

// recipePkgs returns the package arguments of the dry-run recipe line that starts with prefix:
// the trailing words of the line that start with "./".
func recipePkgs(t *testing.T, dry, prefix string) []string {
	t.Helper()
	for _, line := range strings.Split(dry, "\n") {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		words := strings.Fields(line)
		i := len(words)
		for i > 0 && strings.HasPrefix(words[i-1], "./") {
			i--
		}
		return words[i:]
	}
	t.Fatalf("no recipe line starts with %q in:\n%s", prefix, dry)
	return nil
}

// testGoEnv is the Makefile's TEST_GO_ENV, the prefix of test's go test command.
const testGoEnv = "env -u GO_BUILD_TAGS -u GO_TEST_PKGS -u MAKEFLAGS -u MFLAGS -u MAKELEVEL"

// goTestRecorder returns a GO command for make that runs the real go command for everything but
// go test, and for go test appends to the returned log, without testing anything, its arguments
// and the GO_BUILD_TAGS, GO_TEST_PKGS and MAKEFLAGS of its environment ("<unset>" if unset).
func goTestRecorder(t *testing.T) (path, log string) {
	t.Helper()
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path, log = filepath.Join(dir, "go"), filepath.Join(dir, "go-test.log")
	var b strings.Builder
	b.WriteString("#!/bin/sh\nif [ \"$1\" = test ]; then\n\t{\n\t\tprintf 'run=%s\\n' \"$*\"\n")
	for _, name := range []string{"GO_BUILD_TAGS", "GO_TEST_PKGS", "MAKEFLAGS"} {
		fmt.Fprintf(&b, "\t\tprintf '%s=%%s\\n' \"${%s-<unset>}\"\n", name, name)
	}
	fmt.Fprintf(&b, "\t\techo\n\t} >>%q\n\texit 0\nfi\nexec %q \"$@\"\n", log, goBin)
	if err := os.WriteFile(path, []byte(b.String()), 0o700); err != nil {
		t.Fatal(err)
	}
	return path, log
}

// goTestRuns reads a goTestRecorder log: one map of its NAME=value lines per go test run.
func goTestRuns(t *testing.T, log string) []map[string]string {
	t.Helper()
	b, err := os.ReadFile(log)
	if err != nil {
		t.Fatalf("read the go test log: %v", err)
	}
	var runs []map[string]string
	for _, block := range strings.Split(strings.TrimSpace(string(b)), "\n\n") {
		r := map[string]string{}
		for _, line := range strings.Split(block, "\n") {
			name, value, _ := strings.Cut(line, "=")
			r[name] = value
		}
		runs = append(runs, r)
	}
	return runs
}

// makefileAssignment returns "Makefile:<line>: <text>" for the line of the repository's Makefile
// that assigns name, so a failure that compares a make target against the variable names the line
// to read. Merge-queue runs 48840881981 and 48858171548 failed on a copy of this test that held its
// own list beside the Makefile's: comparing against the Makefile, and naming its line, keeps the
// two from drifting silently.
func makefileAssignment(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	return makefileAssignmentIn(string(b), name)
}

// makefileAssignmentIn returns "Makefile:<line>: <text>" for the first assignment of name in
// makefile: a line "name = ...", with any of :=, ::=, ?= or +=, and an override or export prefix.
// The text is the whole logical line: continuation lines ending in a backslash are joined to it.
func makefileAssignmentIn(makefile, name string) string {
	lines := strings.Split(makefile, "\n")
	for i, line := range lines {
		lhs, _, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		words := strings.Fields(strings.TrimRight(lhs, ":?+ \t"))
		for len(words) > 1 && (words[0] == "override" || words[0] == "export") {
			words = words[1:]
		}
		if len(words) != 1 || words[0] != name {
			continue
		}
		text := line
		for j := i; strings.HasSuffix(lines[j], "\\") && j+1 < len(lines); j++ {
			text = strings.TrimSuffix(text, "\\") + " " + strings.TrimSpace(lines[j+1])
		}
		return fmt.Sprintf("Makefile:%d: %s", i+1, text)
	}
	return "no line of the Makefile assigns " + name
}

// TestMakefileGoTestPkgs holds the GO_TEST_PKGS contract (#2213): unset, the unit, race, coverage
// and lint targets run the package lists they always ran; set, they run only the named packages,
// a leg that names none runs nothing and succeeds, and coverage floors apply to what ran.
func TestMakefileGoTestPkgs(t *testing.T) {
	t.Parallel()
	scoped := "GO_TEST_PKGS=" + goTestPkgsScope
	want := strings.Fields(goTestPkgsScope)

	t.Run("test", func(t *testing.T) {
		t.Parallel()
		// test's go test runs without the selection in its environment (testGoEnv), so the make
		// runs of the packages it tests read the Makefile's defaults.
		const run = testGoEnv + " go test -race"
		// The unset list is the Makefile's TEST_PKGS, as print-test-pkgs prints it.
		all := strings.Fields(makeStdout(t, exec.Command("make", "-s", "--no-print-directory", "print-test-pkgs")))
		if !slices.Contains(all, "./pkg/...") {
			t.Fatalf("make print-test-pkgs prints %q, which does not name ./pkg/...", all)
		}
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "test")), run); !slices.Equal(got, all) {
			t.Errorf("unset: make test runs %q, want TEST_PKGS %q (%s)", got, all, makefileAssignment(t, "TEST_PKGS"))
		}
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "test"), scoped), run); !slices.Equal(got, want) {
			t.Errorf("scoped: make test runs %q, want %q", got, want)
		}
	})

	// A scoped make test hands its selection to its own go test as -tags and packages, and to no
	// make run of the packages it tests; test-clusterproof, another recipe, keeps it.
	t.Run("test keeps its selection from the tested packages' make runs", func(t *testing.T) {
		t.Parallel()
		const tags = "go_test_pkgs_probe"
		for _, tc := range []struct {
			name  string
			args  []string
			extra []string
		}{
			{"command line", []string{"GO_BUILD_TAGS=" + tags, "GO_TEST_PKGS=./pkg/engine"}, nil},
			{"environment", nil, []string{"GO_BUILD_TAGS=" + tags, "GO_TEST_PKGS=./pkg/engine"}},
		} {
			rec, log := goTestRecorder(t)
			args := append([]string{"-s", "--no-print-directory", "test", "GO=" + rec}, tc.args...)
			out := mustMake(t, exec.Command("make", args...), tc.extra...)
			runs := goTestRuns(t, log)
			var unit, clusterproof map[string]string
			for _, r := range runs {
				switch {
				case strings.Contains(r["run"], "clusterproof"):
					clusterproof = r
				case strings.HasSuffix(r["run"], " ./pkg/engine"):
					unit = r
				}
			}
			if unit == nil || clusterproof == nil {
				t.Fatalf("%s: make test ran go test %v, want test-clusterproof's run and one of ./pkg/engine\n%s", tc.name, runs, out)
			}
			if !strings.Contains(unit["run"], "-tags "+tags+" ") {
				t.Errorf("%s: make test runs %q, want its selection's -tags %s", tc.name, unit["run"], tags)
			}
			for _, name := range []string{"GO_BUILD_TAGS", "GO_TEST_PKGS", "MAKEFLAGS"} {
				if unit[name] != "<unset>" {
					t.Errorf("%s: make test's go test has %s=%q in its environment, want it unset", tc.name, name, unit[name])
				}
			}
			if clusterproof["GO_BUILD_TAGS"] != tags {
				t.Errorf("%s: test-clusterproof's go test has GO_BUILD_TAGS=%q, want %s", tc.name, clusterproof["GO_BUILD_TAGS"], tags)
			}
			if tc.args != nil && !strings.Contains(clusterproof["MAKEFLAGS"], "GO_BUILD_TAGS="+tags) {
				t.Errorf("%s: test-clusterproof's MAKEFLAGS = %q, want the command-line GO_BUILD_TAGS", tc.name, clusterproof["MAKEFLAGS"])
			}
		}
	})

	t.Run("test-sdk", func(t *testing.T) {
		t.Parallel()
		const run = "cd sdk/go && go test -race"
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "test-sdk")), run); !slices.Equal(got, []string{"./..."}) {
			t.Errorf("unset: make test-sdk runs %q, want ./...", got)
		}
		dry := mustMake(t, exec.Command("make", "-n", "test-sdk"), scoped)
		if strings.Contains(dry, "go test") {
			t.Errorf("scoped to root packages, make test-sdk still runs go test:\n%s", dry)
		}
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "test-sdk"), "GO_TEST_PKGS=./sdk/go/transport ./pkg/engine"), run); !slices.Equal(got, []string{"./transport"}) {
			t.Errorf("scoped to ./sdk/go/transport, make test-sdk runs %q, want ./transport in sdk/go", got)
		}
	})

	t.Run("lint", func(t *testing.T) {
		t.Parallel()
		const run = "golangci-lint run"
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "lint")), run); !slices.Equal(got, []string{"./..."}) {
			t.Errorf("unset: make lint lints %q, want ./...", got)
		}
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "lint"), scoped), run); !slices.Equal(got, want) {
			t.Errorf("scoped: make lint lints %q, want %q", got, want)
		}
	})

	t.Run("unit legs", func(t *testing.T) {
		t.Parallel()
		legs := strings.Fields(makeStdout(t, exec.Command("make", "-s", "print-coverage-legs")))
		if len(legs) == 0 {
			t.Fatal("make print-coverage-legs printed no leg")
		}
		ran := map[string]string{}
		for _, leg := range legs {
			full := strings.Fields(makeStdout(t, exec.Command("make", "-s", "print-coverage-leg-packages"), "COVER_LEG="+leg))
			if len(full) == 0 {
				t.Errorf("unset: leg %s names no package", leg)
			}
			for _, p := range strings.Fields(makeStdout(t, exec.Command("make", "-s", "print-coverage-leg-packages"), "COVER_LEG="+leg, scoped)) {
				if !slices.Contains(full, p) {
					t.Errorf("scoped: leg %s runs %s, which its unset list does not name", leg, p)
				}
				ran[p] = leg
			}
		}
		wantRan := map[string]string{
			"github.com/jeremyhahn/go-qrdb/pkg/api/errclass": "api-keys",
			"github.com/jeremyhahn/go-qrdb/pkg/engine":       "service",
		}
		if len(ran) != len(wantRan) {
			t.Errorf("scoped: the legs run %v, want exactly %v", ran, wantRan)
		}
		for p, leg := range wantRan {
			if ran[p] != leg {
				t.Errorf("scoped: %s runs in leg %q, want %q", p, ran[p], leg)
			}
		}
		dry := mustMake(t, exec.Command("make", "-n", "print-coverage-leg-packages"), "COVER_LEG=service")
		if strings.Contains(dry, "sel=") {
			t.Errorf("unset: print-coverage-leg-packages filters by GO_TEST_PKGS:\n%s", dry)
		}
	})

	// A go command's stderr (a shared module cache's .tmp file, written by a concurrent go
	// command, in merge-queue run 48685662269) is never a package of a leg's list, and a go
	// error fails the list rather than shortening it.
	t.Run("leg list holds go stderr out", func(t *testing.T) {
		t.Parallel()
		const noise = "go: writing /gomodcache/cache/download/github.com/jeremyhahn/go-qrdb/@v/v0.0.0.info700030608.tmp: injected"
		warn := "GO=" + goWrapper(t, noise, 0)
		for _, tc := range []struct {
			leg  string
			want []string
		}{
			{"service", []string{"github.com/jeremyhahn/go-qrdb/pkg/engine"}},
			{"api-keys", []string{"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"}},
			{"sdk", nil},
		} {
			got := strings.Fields(makeStdout(t, exec.Command("make", "-s", "--no-print-directory", "print-coverage-leg-packages", warn), "COVER_LEG="+tc.leg, scoped))
			if !slices.Equal(got, tc.want) {
				t.Errorf("scoped, go writing %q to stderr: leg %s lists %q, want %q", noise, tc.leg, got, tc.want)
			}
		}
		fail := "GO=" + goWrapper(t, "go: injected failure", 1)
		for _, extra := range [][]string{{"COVER_LEG=service"}, {"COVER_LEG=service", scoped}} {
			if out, err := runMake(t, exec.Command("make", "-s", "--no-print-directory", "print-coverage-leg-packages", fail), extra...); err == nil {
				t.Errorf("%v: print-coverage-leg-packages succeeded with a failing go command:\n%s", extra, out)
			}
		}
	})

	t.Run("leg with none of the packages", func(t *testing.T) {
		t.Parallel()
		cover, dir := freshCoverDir(t)
		out := mustMake(t, exec.Command("make", "coverage-leg", "COVER_DIR="+cover), "COVER_LEG=tenant", scoped)
		if !strings.Contains(out, "leg tenant runs none of GO_TEST_PKGS") {
			t.Errorf("scoped coverage-leg tenant did not report running nothing:\n%s", out)
		}
		if got, err := os.ReadFile(filepath.Join(dir, "leg-tenant.out")); err != nil || string(got) != "mode: atomic\n" {
			t.Errorf("scoped coverage-leg tenant profile = %q (err %v), want its mode line alone", got, err)
		}
	})

	// A GO_TEST_PKGS entry for a directory the change deleted selects nothing: the leg runs the
	// packages that exist, and a leg left with none writes its mode-only profile and succeeds.
	t.Run("deleted package directory", func(t *testing.T) {
		t.Parallel()
		const gone = "./pkg/go-test-pkgs-deleted-dir"
		got := strings.Fields(makeStdout(t, exec.Command("make", "-s", "--no-print-directory", "print-coverage-leg-packages"), "COVER_LEG=service", "GO_TEST_PKGS="+gone+" ./pkg/engine"))
		if !slices.Equal(got, []string{"github.com/jeremyhahn/go-qrdb/pkg/engine"}) {
			t.Errorf("scoped to %s and ./pkg/engine, leg service runs %q, want pkg/engine alone", gone, got)
		}
		cover, dir := freshCoverDir(t)
		out := mustMake(t, exec.Command("make", "coverage-leg", "COVER_DIR="+cover), "COVER_LEG=service", "GO_TEST_PKGS="+gone)
		if !strings.Contains(out, "leg service runs none of GO_TEST_PKGS") {
			t.Errorf("scoped to %s alone, coverage-leg service did not report running nothing:\n%s", gone, out)
		}
		if b, err := os.ReadFile(filepath.Join(dir, "leg-service.out")); err != nil || string(b) != "mode: atomic\n" {
			t.Errorf("scoped to %s alone, leg-service.out = %q (err %v), want its mode line alone", gone, b, err)
		}
	})

	t.Run("coverage-merge", func(t *testing.T) {
		t.Parallel()
		const ratchet = "go run ./test/tools/coverratchet"
		dry := mustMake(t, exec.Command("make", "-n", "coverage-merge"))
		if !strings.Contains(dry, ratchet+" -profile coverage/total.out -baseline test/coverage-baseline.txt ") || strings.Contains(dry, "-discovery-floor") {
			t.Errorf("unset: coverage-merge does not gate total.out against the whole baseline:\n%s", dry)
		}

		errclass := "github.com/jeremyhahn/go-qrdb/pkg/api/errclass/errclass.go:1.1,9.2 10 "
		legs := strings.Fields(makeStdout(t, exec.Command("make", "-s", "print-coverage-legs")))
		// cover is the COVER_DIR of the latest writeLegsBody, relative to the repository root. Every
		// coverage-merge below reads it, so each one runs right after the writeLegs or writeLegsBody
		// that wrote its profiles (merge and scopedMerge call theirs themselves).
		var cover string
		// writeLegsBody writes every leg's profile into a fresh COVER_DIR, which it stores in cover
		// and returns as an absolute path, as a scoped coverage-leg would: api-keys measures the
		// given profile lines (none if body is empty), each other leg ran nothing.
		writeLegsBody := func(body string) string {
			var dir string
			cover, dir = freshCoverDir(t)
			for _, leg := range legs {
				profile := "mode: atomic\n"
				if leg == "api-keys" {
					profile += body
				}
				if err := os.WriteFile(filepath.Join(dir, "leg-"+leg+".out"), []byte(profile), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			return dir
		}
		// writeLegs is writeLegsBody with errclass measured at the given count (unless it is empty).
		writeLegs := func(count string) string {
			if count == "" {
				return writeLegsBody("")
			}
			return writeLegsBody(errclass + count + "\n")
		}
		merge := func(count string, extra ...string) (string, error) {
			writeLegs(count)
			return runMake(t, exec.Command("make", "coverage-merge", "COVER_DIR="+cover), extra...)
		}

		if out, err := merge("1", scoped); err != nil {
			t.Fatalf("scoped coverage-merge of a fully covered errclass failed: %v\n%s", err, out)
		}
		cut, err := os.ReadFile(filepath.Join(repoRoot(t), cover, "baseline-scoped.txt"))
		if err != nil {
			t.Fatal(err)
		}
		var held []string
		for _, line := range strings.Split(string(cut), "\n") {
			if line != "" && !strings.HasPrefix(line, "#") {
				held = append(held, strings.Fields(line)[0])
			}
		}
		if !slices.Equal(held, []string{"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"}) {
			t.Errorf("scoped baseline holds %q, want only the package that ran", held)
		}

		if out, err := merge("0", scoped); err == nil {
			t.Errorf("scoped coverage-merge passed errclass at 0%% coverage, below its floor:\n%s", out)
		}

		// pkg/store is baselined at 90.69, below COVER_MIN: a scoped run that measures it at its
		// number passes (the subset's total is not held to the repo-wide floor), and one that
		// measures it below its number fails.
		store := func(covered, uncovered int) string {
			const f = "github.com/jeremyhahn/go-qrdb/pkg/store/store.go:"
			return fmt.Sprintf("%s1.1,2.2 %d 1\n%s3.1,4.2 %d 0\n", f, covered, f, uncovered)
		}
		scopedMerge := func(body string) (string, error) {
			writeLegsBody(body)
			return runMake(t, exec.Command("make", "coverage-merge", "COVER_DIR="+cover), scoped)
		}
		if out, err := scopedMerge(store(9069, 931)); err != nil {
			t.Errorf("scoped coverage-merge failed pkg/store at its 90.69 baseline: %v\n%s", err, out)
		}
		if out, err := scopedMerge(store(8900, 1100)); err == nil {
			t.Errorf("scoped coverage-merge passed pkg/store at 89%%, below its 90.69 baseline:\n%s", out)
		}
		// A package without a baseline entry is still held to COVER_MIN on a scoped run.
		const unbaselined = "github.com/jeremyhahn/go-qrdb/pkg/nobaseline/f.go:"
		if out, err := scopedMerge(store(9069, 931) + unbaselined + "1.1,2.2 90 1\n" + unbaselined + "3.1,4.2 10 0\n"); err == nil || !strings.Contains(out, "pkg/nobaseline") {
			t.Errorf("scoped coverage-merge passed an unbaselined package at 90%%, below COVER_MIN (err %v):\n%s", err, out)
		}

		if out, err := merge("1"); err == nil {
			t.Errorf("unset: coverage-merge passed a profile of errclass alone against the whole baseline:\n%s", out)
		}

		dir := writeLegs("1")
		if err := os.Remove(filepath.Join(dir, "leg-tenant.out")); err != nil {
			t.Fatal(err)
		}
		if out, err := runMake(t, exec.Command("make", "coverage-merge", "COVER_DIR="+cover), scoped); err == nil || !strings.Contains(out, "did not pass") {
			t.Errorf("scoped: coverage-merge passed without leg tenant's profile (err %v):\n%s", err, out)
		}

		writeLegs("")
		out := mustMake(t, exec.Command("make", "coverage-merge", "COVER_DIR="+cover), scoped)
		if !strings.Contains(out, "nothing to gate") {
			t.Errorf("scoped coverage-merge with no leg profile did not report nothing to gate:\n%s", out)
		}
	})

	t.Run("coverage-baseline refuses a scoped run", func(t *testing.T) {
		t.Parallel()
		// COVER_LEGS= keeps a broken refusal from running every leg.
		out, err := runMake(t, exec.Command("make", "coverage-baseline", "COVER_LEGS="), scoped)
		if err == nil || !strings.Contains(out, "unset GO_TEST_PKGS") {
			t.Errorf("scoped coverage-baseline does not refuse (err %v):\n%s", err, out)
		}
	})
}

// TestMakefileAssignmentIn holds the line makefileAssignment names: the first assignment of the
// variable in any of make's forms, joined across continuation lines, and no line that merely
// mentions it.
func TestMakefileAssignmentIn(t *testing.T) {
	for _, tc := range []struct {
		name, makefile, want string
	}{
		{"plain", "A := 1\nTEST_PKGS = ./pkg/... ./cmd/...\n", "Makefile:2: TEST_PKGS = ./pkg/... ./cmd/..."},
		{"override", "override TEST_PKGS := ./pkg/...\n", "Makefile:1: override TEST_PKGS := ./pkg/..."},
		{"export", "export TEST_PKGS ?= ./pkg/...\n", "Makefile:1: export TEST_PKGS ?= ./pkg/..."},
		{"append", "TEST_PKGS += ./pkg/...\n", "Makefile:1: TEST_PKGS += ./pkg/..."},
		{"continued", "TEST_PKGS := \\\n\t./pkg/... \\\n\t./cmd/...\nX = 1\n", "Makefile:1: TEST_PKGS :=  ./pkg/...  ./cmd/..."},
		{"other variable", "MY_TEST_PKGS = ./pkg/...\nfoo: TEST_PKGS = x\n\tsel=$(TEST_PKGS)\n", "no line of the Makefile assigns TEST_PKGS"},
	} {
		if got := makefileAssignmentIn(tc.makefile, "TEST_PKGS"); got != tc.want {
			t.Errorf("%s: makefileAssignmentIn = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestPruneStaleCoverDirs holds that a cover directory a killed run left behind is removed and a
// running test's, or anything else under coverage/, is not.
func TestPruneStaleCoverDirs(t *testing.T) {
	parent := t.TempDir()
	old := time.Now().Add(-2 * staleCoverDirAge)
	for _, name := range []string{coverDirPrefix + "stale", coverDirPrefix + "live", "other-stale"} {
		if err := os.Mkdir(filepath.Join(parent, name), 0o750); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{coverDirPrefix + "stale", "other-stale"} {
		if err := os.Chtimes(filepath.Join(parent, name), old, old); err != nil {
			t.Fatal(err)
		}
	}
	pruneStaleCoverDirs(t, parent, time.Now().Add(-staleCoverDirAge))
	for name, want := range map[string]bool{coverDirPrefix + "stale": false, coverDirPrefix + "live": true, "other-stale": true} {
		if _, err := os.Stat(filepath.Join(parent, name)); (err == nil) != want {
			t.Errorf("after pruning, %s exists = %v, want %v", name, err == nil, want)
		}
	}
}
