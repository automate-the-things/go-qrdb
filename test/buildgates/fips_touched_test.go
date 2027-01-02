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

// fips_touched_test.go is the gate over `make test-fips-touched` (#2489).
//
// The merge queue runs the FIPS 140-3 shards (fips_legs_test.go); a PR's own
// CI does not, so a change can be green on its PR and red at the queue's
// FIPS step. `make test-fips-touched BASE=<sha> TIP=<sha>` runs the FIPS tier
// on what a range touches, so a lane runs it before it pushes. Its list is
// `make print-fips-touched-packages BASE= TIP=`, the lines of
// print-fips-packages whose package directory the range touches. This gate
// fails when:
//
//   - a range touching only docs lists a package, or test-fips-touched does
//     not pass it with the "touches no package" line;
//   - a range touching a package does not list its print-fips-packages line,
//     or a range touching a split package (FIPS_SPLIT) does not list every one
//     of its split legs, from a code file or from its testdata, or a range
//     moving a file out of a package does not list the package it left, the
//     same for a path git prints quoted;
//   - BASE or TIP missing, naming no commit, carrying shell code that runs,
//     or TIP not checked out (HEAD) does not exit 2;
//   - the environment test-fips-touched sets is not ci.yml's FIPS_ENV on the
//     module the release is pinned to, or a
//     range selecting packages does not run each of their go tests under it,
//     or a failing go test does not fail the target.
//
// The ranges are commits of a throwaway repository with this repository's
// paths, read through the FIPS_TOUCHED_GIT seam; the packages are this
// repository's, so the gate needs none of its history.
package buildgates

import (
	"bytes"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const (
	fipsTouchedNone   = "touches no package the FIPS shards run"
	fipsTouchedEnvVar = "FIPS_TOUCHED_ENV"
	fipsTouchedTarget = "test-fips-touched:"
	// fipsTouchedQuoted is a file of pkg/credentials whose path git prints
	// quoted, with escapes, under its default core.quotePath.
	fipsTouchedQuoted = "pkg/credentials/fips \"touched\" \u00e9.go"
	// fipsTouchedFixture is a testdata fixture whose directory and name hold
	// bytes git quotes and escapes in line-based output: a double quote, a
	// backslash, a tab, a newline and a non-ASCII byte (#2679).
	fipsTouchedFixture = "pkg/server/testdata/fips \"q\" \\ \u00e9/fix\tture\n.json"
	// fipsTouchedSplit is a pkg/server testdata fixture whose directory holds
	// a newline followed by a file path in pkg/credentials: a listing that
	// read the newline as a path boundary would select pkg/credentials, a
	// package the path does not touch (#2679).
	fipsTouchedSplit = "pkg/server/testdata/fips\npkg/credentials/fips_split.go"
)

// fipsTouchedMake runs make -s with args in the repository root, without the
// MAKEFLAGS, BASE or TIP a calling make (test-fips-touched itself) would pass
// down, and returns stdout, stderr and the exit status.
func fipsTouchedMake(t *testing.T, args ...string) (string, string, int) {
	t.Helper()
	return fipsTouchedMakeEnv(t, nil, args...)
}

// fipsTouchedMakeEnv is fipsTouchedMake with env added to the environment.
func fipsTouchedMakeEnv(t *testing.T, env []string, args ...string) (string, string, int) {
	t.Helper()
	cmd := exec.Command("make", append([]string{"-s", "--no-print-directory"}, args...)...)
	cmd.Dir = repoRoot(t)
	for _, kv := range scopeEnv() {
		if name, _, _ := strings.Cut(kv, "="); name != "BASE" && name != "TIP" {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, env...)
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	err := cmd.Run()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return out.String(), errOut.String(), 0
	case errors.As(err, &exit):
		return out.String(), errOut.String(), exit.ExitCode()
	default:
		t.Fatalf("make %s: %v", strings.Join(args, " "), err)
		return "", "", -1
	}
}

// fipsTouchedRepo builds a throwaway repository with one commit per entry of
// changes, each writing the named files (or, for an "<old>=><new>" entry,
// moving old to new unchanged), and returns its directory and the commits,
// the first an initial commit of a README.
func fipsTouchedRepo(t *testing.T, changes ...[]string) (string, []string) {
	t.Helper()
	dir := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		return fipsTouchedGit(t, dir, args...)
	}
	write := func(rel string) {
		t.Helper()
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(rel+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	git("init", "-q")
	write("README.md")
	git("add", "-A")
	git("commit", "-q", "-m", "initial")
	commits := []string{git("rev-parse", "HEAD")}
	for i, files := range changes {
		for _, f := range files {
			if from, to, ok := strings.Cut(f, "=>"); ok {
				if err := os.MkdirAll(filepath.Join(dir, filepath.Dir(filepath.FromSlash(to))), 0o750); err != nil {
					t.Fatal(err)
				}
				git("mv", from, to)
				continue
			}
			write(f)
		}
		git("add", "-A")
		git("commit", "-q", "-m", "change "+string(rune('a'+i)))
		commits = append(commits, git("rev-parse", "HEAD"))
	}
	return dir, commits
}

// fipsTouchedGit runs git in dir, without the caller's git configuration,
// and returns its trimmed output. Automatic maintenance is off: git commit
// leaves it running after it returns, and the full repack git 2.54 may start
// there deletes loose objects while the next commands write and read them, so
// a commit made a moment before is gone ("invalid reference", #4014).
func fipsTouchedGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=fips-touched", "-c", "user.email=fips-touched@example.invalid",
		"-c", "commit.gpgsign=false", "-c", "maintenance.auto=false"}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// fipsTouchedSeam returns the FIPS_TOUCHED_GIT assignment that reads repo
// from a work tree checked out at commit, as a range's TIP must be.
func fipsTouchedSeam(t *testing.T, repo, commit string) string {
	t.Helper()
	wt := filepath.Join(t.TempDir(), "wt")
	fipsTouchedGit(t, repo, "worktree", "add", "-q", "--detach", wt, commit)
	return "FIPS_TOUCHED_GIT=git -C " + wt
}

// fipsPackageLines returns the lines of print-fips-packages whose import path
// is pkg.
func fipsPackageLines(all []string, pkg string) []string {
	var lines []string
	for _, l := range all {
		if f := strings.Fields(l); len(f) >= 2 && f[1] == pkg {
			lines = append(lines, l)
		}
	}
	return lines
}

func fipsLines(out string) []string {
	var lines []string
	for l := range strings.Lines(out) {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	return lines
}

func TestFIPSTouched_ListsWhatARangeTouches(t *testing.T) {
	dir, c := fipsTouchedRepo(t,
		[]string{"docs/fips-touched.md", "ROADMAP.md"},
		[]string{"pkg/credentials/fips_touched.go"},
		[]string{"sdk/go/node/fips_touched_test.go"},
		[]string{"pkg/server/testdata/fips-touched/fixture.json"},
		// A move out of a package to a directory no shard runs: git's rename
		// detection would name only the destination.
		[]string{"pkg/credentials/fips_touched.go=>notes/fips_touched.go"},
		// Paths git prints quoted, C-style: a space, a double quote and a
		// non-ASCII byte in the name, added to a package and then moved out.
		[]string{fipsTouchedQuoted},
		[]string{fipsTouchedQuoted + "=>notes/" + filepath.Base(fipsTouchedQuoted)},
		// A testdata fixture git must quote, added to a split package and then
		// moved out to a directory no shard runs.
		[]string{fipsTouchedFixture},
		[]string{fipsTouchedFixture + "=>notes/" + filepath.Base(fipsTouchedFixture)},
		// A testdata fixture whose embedded newline, read as a path boundary,
		// would name a file of pkg/credentials: added to pkg/server and then
		// moved out to a directory no shard runs.
		[]string{fipsTouchedSplit},
		[]string{fipsTouchedSplit + "=>notes/" + filepath.Base(fipsTouchedSplit)},
	)
	out, errOut, code := fipsTouchedMake(t, "print-fips-packages")
	if code != 0 {
		t.Fatalf("make -s print-fips-packages exited %d\n%s", code, errOut)
	}
	all := fipsLines(out)

	split := func(pkg string) []string {
		lines := fipsPackageLines(all, pkg)
		if len(lines) < 2 {
			t.Fatalf("print-fips-packages lists %d lines for %s; want the split package's legs, at least 2", len(lines), pkg)
		}
		for _, l := range lines {
			if len(strings.Fields(l)) != 3 {
				t.Fatalf("print-fips-packages line %q for split package %s names no unit leg", l, pkg)
			}
		}
		return lines
	}
	cases := []struct {
		name, base, tip string
		want            []string
	}{
		{"docs only", c[0], c[1], nil},
		{"pkg/credentials", c[1], c[2], fipsPackageLines(all, localModule+"/pkg/credentials")},
		{"split sdk/go/node", c[2], c[3], split(localModule + "/sdk/go/node")},
		{"split pkg/server testdata", c[3], c[4], split(localModule + "/pkg/server")},
		{"move out of pkg/credentials", c[4], c[5], fipsPackageLines(all, localModule+"/pkg/credentials")},
		{"quoted path into pkg/credentials", c[5], c[6], fipsPackageLines(all, localModule+"/pkg/credentials")},
		{"quoted path out of pkg/credentials", c[6], c[7], fipsPackageLines(all, localModule+"/pkg/credentials")},
		{"quoted fixture into pkg/server testdata", c[7], c[8], split(localModule + "/pkg/server")},
		{"quoted fixture out of pkg/server testdata", c[8], c[9], split(localModule + "/pkg/server")},
		{"newline path into pkg/server testdata", c[9], c[10], split(localModule + "/pkg/server")},
		{"newline path out of pkg/server testdata", c[10], c[11], split(localModule + "/pkg/server")},
		{"empty range", c[5], c[5], nil},
	}
	for _, tc := range cases {
		seam := fipsTouchedSeam(t, dir, tc.tip)
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.want != nil && len(tc.want) == 0 {
				t.Fatalf("print-fips-packages lists no line for the package this range touches")
			}
			out, errOut, code := fipsTouchedMake(t, "print-fips-touched-packages", "BASE="+tc.base, "TIP="+tc.tip, seam)
			if code != 0 {
				t.Fatalf("print-fips-touched-packages exited %d\n%s", code, errOut)
			}
			if got := fipsLines(out); !slices.Equal(got, tc.want) {
				t.Errorf("print-fips-touched-packages printed %q; want %q", got, tc.want)
			}
		})
	}

	docsSeam := fipsTouchedSeam(t, dir, c[1])
	t.Run("test-fips-touched passes a docs-only range", func(t *testing.T) {
		t.Parallel()
		out, errOut, code := fipsTouchedMake(t, "test-fips-touched", "BASE="+c[0], "TIP="+c[1], docsSeam)
		if code != 0 || !strings.Contains(out, fipsTouchedNone) {
			t.Errorf("test-fips-touched on a docs-only range exited %d with %q; want 0 and %q\n%s", code, out, fipsTouchedNone, errOut)
		}
	})
}

// fipsTouchedScript writes an executable shell script with body to a
// temporary directory and returns its path.
func fipsTouchedScript(t *testing.T, name, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestFIPSTouched_FailedListingFails holds print-fips-packages, the inventory
// test-fips-touched selects from, to fail when one of its whole-package go
// list calls fails, never to print the partial list a pipe into sort would
// pass on (#2506). A GO stub fails the one listing and runs the real go for
// every other call.
func TestFIPSTouched_FailedListingFails(t *testing.T) {
	stub := fipsTouchedScript(t, "go", `case "$PWD $*" in $FIPS_TOUCHED_FAIL) echo "go stub: failing go $*" >&2; exit 1 ;; esac
exec "$FIPS_TOUCHED_REAL_GO" "$@"
`)
	for name, pattern := range map[string]string{
		// Glob patterns from a variable keep quotes literal: ? stands for a space.
		"root packages": `*?./pkg/...?./cmd/...*`,
		"sdk packages":  `*/sdk/go?list?*?./...`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			env := []string{"FIPS_TOUCHED_REAL_GO=" + realGo, "FIPS_TOUCHED_FAIL=" + pattern}
			out, errOut, code := fipsTouchedMakeEnv(t, env, "print-fips-packages", "GO="+stub)
			if code == 0 || !strings.Contains(errOut, "go stub: failing") {
				t.Errorf("print-fips-packages with the %s listing failing exited %d, stderr %q; want a non-zero exit after the stub's failure\n%s", name, code, errOut, out)
			}
		})
	}
}

// TestFIPSTouched_RevisionsAreData holds BASE and TIP out of the shell's
// source (#2506): a revision carrying shell metacharacters runs nothing and
// exits 2 as naming no commit. (A make function in a command-line variable
// runs when make exports it, for any target; a git ref name, which holds no
// space, cannot carry one.)
func TestFIPSTouched_RevisionsAreData(t *testing.T) {
	dir, c := fipsTouchedRepo(t, []string{"pkg/credentials/fips_touched.go"})
	seam := "FIPS_TOUCHED_GIT=git -C " + dir
	mark := t.TempDir()
	for _, target := range []string{"print-fips-touched-packages", "test-fips-touched"} {
		for i, args := range [][]string{
			{"BASE=" + c[0], "TIP=" + c[1] + "'; touch " + filepath.Join(mark, "shell-tip") + "; '"},
			{"BASE=" + c[0] + "\"; touch " + filepath.Join(mark, "shell-base") + "; \"", "TIP=" + c[1]},
			{"BASE=" + c[0], "TIP=$$(touch " + filepath.Join(mark, "subst-tip") + ")"},
		} {
			out, errOut, code := fipsTouchedMake(t, append([]string{target, seam}, args...)...)
			if code != 2 || !strings.Contains(errOut, "names no commit") {
				t.Errorf("make %s, revisions %d, exited %d, stdout %q, stderr %q; want exit 2 naming no commit", target, i, code, out, errOut)
			}
		}
	}
	if ran, err := os.ReadDir(mark); err != nil || len(ran) != 0 {
		t.Errorf("a revision ran code: %v %v", ran, err)
	}
}

// TestFIPSTouched_TipIsHead holds both targets to a TIP that is HEAD
// (#2506): the packages and their tests are the work tree's, so a range
// whose TIP is not checked out exits 2 before it selects anything.
func TestFIPSTouched_TipIsHead(t *testing.T) {
	dir, c := fipsTouchedRepo(t, []string{"docs/fips-touched.md"}, []string{"pkg/credentials/fips_touched.go"})
	for _, target := range []string{"print-fips-touched-packages", "test-fips-touched"} {
		out, errOut, code := fipsTouchedMake(t, target, "BASE="+c[0], "TIP="+c[1], "FIPS_TOUCHED_GIT=git -C "+dir)
		if code != 2 || !strings.Contains(errOut, "HEAD is not TIP") || out != "" {
			t.Errorf("make %s with HEAD past TIP exited %d, stdout %q, stderr %q; want exit 2 and HEAD is not TIP", target, code, out, errOut)
		}
	}
}

// fipsTouchedArgs returns the arguments the shell splits the make
// expression expr into, as the GOTEST stub of TestFIPSTouched_RunsTheSelection
// records them: each followed by a unit separator byte.
func fipsTouchedArgs(t *testing.T, expr string) string {
	t.Helper()
	out, errOut, code := fipsTouchedMake(t, `--eval=fips-touched-args: ; @printf '%s\037' `+expr, "fips-touched-args")
	if code != 0 || out == "" {
		t.Fatalf("make --eval printing %s exited %d with %q\n%s", expr, code, out, errOut)
	}
	return out
}

// TestFIPSTouched_RunsTheSelection runs test-fips-touched on a range that
// selects a whole root package and two split packages, with a GOTEST stub
// that records each call and its exact arguments (#2506): it wants each
// distinct split leg's go test, told apart from its package's other legs by
// its filter, to run exactly once in its module's directory, the root
// package's once, and nothing else, each under ci.yml's FIPS environment,
// and a failing go test to fail the target after the others still ran.
// fipsRun is one go test the FIPS tier runs: the directory it runs in, its
// -tags, -run and -skip values, and its package arguments, space-separated.
type fipsRun struct{ dir, tags, run, skip, pkgs string }

// fipsGoTest reads go test's arguments into a fipsRun run in dir.
func fipsGoTest(args []string, dir string) fipsRun {
	r := fipsRun{dir: dir}
	var pkgs []string
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "":
		case (a == "-tags" || a == "-run" || a == "-skip") && i+1 < len(args):
			i++
			switch a {
			case "-tags":
				r.tags = args[i]
			case "-run":
				r.run = args[i]
			default:
				r.skip = args[i]
			}
		default:
			pkgs = append(pkgs, a)
		}
	}
	r.pkgs = strings.Join(pkgs, " ")
	return r
}

func TestFIPSTouched_RunsTheSelection(t *testing.T) {
	dir, c := fipsTouchedRepo(t, []string{
		"pkg/credentials/fips_touched.go",
		"sdk/go/node/fips_touched_test.go",
		"pkg/server/testdata/fips-touched/fixture.json",
	})
	seam := fipsTouchedSeam(t, dir, c[1])
	out, errOut, code := fipsTouchedMake(t, "print-fips-touched-packages", "BASE="+c[0], "TIP="+c[1], seam)
	if code != 0 {
		t.Fatalf("print-fips-touched-packages exited %d\n%s", code, errOut)
	}
	root := repoRoot(t)
	credentials := localModule + "/pkg/credentials"
	tags := fipsGoTest(strings.Split(fipsTouchedArgs(t, "$(TAG_FLAG)"), "\037"), "").tags
	// Each split leg is one go test, expected from the leg itself and not from
	// the recipe's text (#2679): its module's directory, the package
	// print-fips-touched-packages lists for it, and the -run and -skip patterns
	// print-unit-leg-filter gives it, which tell two legs of one package apart.
	legs := map[fipsRun]string{}
	wantLegs := map[string]int{}
	legDirs := map[string]bool{}
	for _, l := range fipsLines(out) {
		f := strings.Fields(l)
		if len(f) == 3 {
			leg := f[2]
			pkgs, errOut, code := fipsTouchedMake(t, "print-unit-leg-packages", "UNIT_LEG="+leg)
			if code != 0 || strings.TrimSpace(pkgs) != f[1] {
				t.Fatalf("print-unit-leg-packages UNIT_LEG=%s printed %q (exit %d); want the package listed for it, %s\n%s", leg, pkgs, code, f[1], errOut)
			}
			filter, errOut, code := fipsTouchedMake(t, "print-unit-leg-filter", "UNIT_LEG="+leg)
			runPat, skipPat, ok := strings.Cut(strings.TrimSuffix(filter, "\n"), "\n")
			if code != 0 || !ok || !strings.HasPrefix(runPat, "run=") || !strings.HasPrefix(skipPat, "skip=") {
				t.Fatalf("print-unit-leg-filter UNIT_LEG=%s printed %q (exit %d)\n%s", leg, filter, code, errOut)
			}
			r := fipsRun{
				dir:  filepath.Join(root, f[0]),
				tags: tags,
				run:  strings.TrimPrefix(runPat, "run="),
				skip: strings.TrimPrefix(skipPat, "skip="),
				pkgs: strings.TrimSuffix(fipsTouchedArgs(t, "$(UNIT_LEG_"+leg+")"), "\037"),
			}
			if r.run == "" && r.skip == "" {
				t.Fatalf("split leg %s has neither a -run nor a -skip filter", leg)
			}
			if other, dup := legs[r]; dup || wantLegs[leg] != 0 {
				t.Fatalf("print-fips-touched-packages lists leg %s twice, or with the go test of leg %s", leg, other)
			}
			legs[r] = leg
			wantLegs[leg] = 1
			legDirs[r.dir] = true
		} else if f[1] != credentials {
			t.Fatalf("print-fips-touched-packages lists %q; the range touches no other whole package", l)
		}
	}
	if len(legDirs) != 2 || len(wantLegs) < 4 {
		t.Fatalf("print-fips-touched-packages lists split legs %v in %v; want the legs of pkg/server and sdk/go/node, in the root and the sdk module", wantLegs, legDirs)
	}
	whole := fipsRun{dir: root, tags: tags, pkgs: credentials}
	stub := fipsTouchedScript(t, "gotest", `{ printf '%s|%s|%s|' "$PWD" "$GOFIPS140" "$GODEBUG"; printf '%s\037' "$@"; echo; } >>"$FIPS_TOUCHED_LOG"
case "$*" in $FIPS_TOUCHED_FAIL) exit 3 ;; esac
`)
	for _, tc := range []struct {
		name, fail string
		wantCode   bool
	}{
		{"all pass", "", false},
		{"root package fails", "*" + credentials, true},
		{"split legs fail", "*-run*", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			log := filepath.Join(t.TempDir(), "gotest.log")
			env := []string{"FIPS_TOUCHED_LOG=" + log, "FIPS_TOUCHED_FAIL=" + tc.fail}
			out, errOut, code := fipsTouchedMakeEnv(t, env, "test-fips-touched", "BASE="+c[0], "TIP="+c[1], seam, "GOTEST="+stub)
			if (code != 0) != tc.wantCode {
				t.Errorf("test-fips-touched exited %d; want failure %v\n%s\n%s", code, tc.wantCode, out, errOut)
			}
			rec, err := os.ReadFile(log)
			if err != nil {
				t.Fatalf("test-fips-touched ran no go test: %v\n%s\n%s", err, out, errOut)
			}
			ranLegs := map[string]int{}
			ranWhole := 0
			for _, r := range fipsLines(string(rec)) {
				f := strings.SplitN(r, "|", 4)
				if len(f) != 4 {
					t.Fatalf("stub record %q", r)
				}
				if f[1] != fipsReleasePin || f[2] != "fips140=only" {
					t.Errorf("go test %q ran with GOFIPS140=%q GODEBUG=%q; want ci.yml's FIPS_ENV on the pinned module", f[3], f[1], f[2])
				}
				got := fipsGoTest(strings.Split(strings.TrimSuffix(f[3], "\037"), "\037"), f[0])
				switch leg, ok := legs[got]; {
				case ok:
					ranLegs[leg]++
				case got == whole:
					ranWhole++
				default:
					t.Errorf("test-fips-touched ran go test %q in %s, which is neither a listed split leg nor pkg/credentials", f[3], f[0])
				}
			}
			if !maps.Equal(ranLegs, wantLegs) || ranWhole != 1 {
				t.Errorf("test-fips-touched ran the split legs %v and pkg/credentials %d times; want each leg once, %v, and pkg/credentials once\n%s", ranLegs, ranWhole, wantLegs, rec)
			}
		})
	}
}

func TestFIPSTouched_NeedsBaseAndTip(t *testing.T) {
	for _, target := range []string{"print-fips-touched-packages", "test-fips-touched"} {
		for _, args := range [][]string{{"TIP=HEAD"}, {"BASE=HEAD"}, {"BASE=", "TIP=HEAD"}} {
			out, errOut, code := fipsTouchedMake(t, append([]string{target}, args...)...)
			if code != 2 || !strings.Contains(errOut, "usage: make "+target+" BASE=<sha> TIP=<sha>") || out != "" {
				t.Errorf("make %s %s exited %d, stdout %q, stderr %q; want exit 2 and the usage line", target, strings.Join(args, " "), code, out, errOut)
			}
		}
	}
}

// TestFIPSTouched_EnvIsTheFIPSJobs holds the environment test-fips-touched
// exports equal to ci.yml's FIPS_ENV on the release's pinned module, so a
// lane's run and the queue's shards cannot test different modes. The queue
// alone also runs the shards on latest.
func TestFIPSTouched_EnvIsTheFIPSJobs(t *testing.T) {
	root := repoRoot(t)
	mk, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	ci, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	def := regexp.MustCompile(`(?m)^`+fipsTouchedEnvVar+`\s*:=\s*(.+?)\s*$`).FindAllSubmatch(mk, -1)
	if len(def) != 1 {
		t.Fatalf("the Makefile defines %s %d times; want once", fipsTouchedEnvVar, len(def))
	}
	jobs := regexp.MustCompile(`(?m)^\s+FIPS_ENV:\s*(.+?)\s*$`).FindAllSubmatch(ci, -1)
	if len(jobs) == 0 {
		t.Fatal("ci.yml sets no FIPS_ENV")
	}
	for _, j := range jobs {
		want := strings.Replace(string(j[1]), "${{ matrix.module }}", "$(RELEASE_FIPS_MODULE)", 1)
		if got := string(def[0][1]); got != want {
			t.Errorf("Makefile %s is %q; ci.yml's FIPS_ENV is %q: the two must be equal", fipsTouchedEnvVar, got, want)
		}
	}
	if want := "GOFIPS140=$(RELEASE_FIPS_MODULE) GODEBUG=fips140=only"; string(def[0][1]) != want {
		t.Errorf("Makefile %s is %q; want %q", fipsTouchedEnvVar, def[0][1], want)
	}

	// The recipe exports it before any go test runs.
	recipe := regexp.MustCompile(`(?ms)^test-fips-touched:\n(.*?)\n\n`).FindSubmatch(mk)
	if recipe == nil {
		t.Fatalf("the Makefile has no %s recipe", fipsTouchedTarget)
	}
	body := string(recipe[1])
	export := strings.Index(body, "export $("+fipsTouchedEnvVar+")")
	gotest := strings.Index(body, "$(GOTEST)")
	if export < 0 || gotest < 0 || export > gotest {
		t.Errorf("the %s recipe must export $(%s) before its first $(GOTEST)", fipsTouchedTarget, fipsTouchedEnvVar)
	}
	if clusterproof := strings.Index(body, "test-clusterproof"); clusterproof >= 0 && clusterproof < export {
		t.Errorf("the %s recipe runs test-clusterproof before it exports $(%s)", fipsTouchedTarget, fipsTouchedEnvVar)
	}
}
