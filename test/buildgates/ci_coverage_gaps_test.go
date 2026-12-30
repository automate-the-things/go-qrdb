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
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// TestInternalPackagesRunInCI holds #2315: every package under ./internal with tests runs in a CI
// job. CI's unit job runs the `rest` coverage leg on a full run (COVER_ROOT_PKGS) and `make test
// GO_TEST_PKGS=<part>` on a scoped one (TEST_PKGS); a package in neither list runs in no job.
func TestInternalPackagesRunInCI(t *testing.T) {
	t.Parallel()
	const module = "github.com/jeremyhahn/go-qrdb/"
	list := exec.Command("go", "list", "-f", "{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}", "./internal/...")
	tested := strings.Fields(makeStdout(t, list))
	if len(tested) == 0 {
		t.Fatal("go list ./internal/... found no package with tests; the gate would check nothing")
	}

	legs := map[string][]string{
		"unit leg rest":     strings.Fields(makeStdout(t, exec.Command("make", "-s", "--no-print-directory", "print-unit-leg-packages"), "UNIT_LEG=rest")),
		"coverage leg rest": strings.Fields(makeStdout(t, exec.Command("make", "-s", "--no-print-directory", "print-coverage-leg-packages"), "COVER_LEG=rest")),
	}
	for _, pkg := range tested {
		for name, pkgs := range legs {
			if !slices.Contains(pkgs, pkg) {
				t.Errorf("%s does not run %s", name, pkg)
			}
		}
		rel := "./" + strings.TrimPrefix(pkg, module)
		scoped := "GO_TEST_PKGS=" + rel
		if got := raceRecipePkgs(t, mustMake(t, exec.Command("make", "-n", "test"), scoped), ""); !slices.Equal(got, []string{rel}) {
			t.Errorf("scoped: make test runs %q, want %q", got, rel)
		}
		got := strings.Fields(makeStdout(t, exec.Command("make", "-s", "--no-print-directory", "print-coverage-leg-packages"), "COVER_LEG=rest", scoped))
		if !slices.Equal(got, []string{pkg}) {
			t.Errorf("scoped: coverage leg rest measures %q, want %q", got, pkg)
		}
	}
}

// TestMakefileTestRunsScopedSDKPackages holds #2315's second gap: a scoped CI unit leg runs `make
// test GO_TEST_PKGS=<part>` alone, so the sdk/go packages of the part run there, in the SDK module,
// beside the root ones; unset, `make test` leaves them to test-sdk.
func TestMakefileTestRunsScopedSDKPackages(t *testing.T) {
	t.Parallel()
	const root, sdk = "", "sdk/go"

	mixed := mustMake(t, exec.Command("make", "-n", "test"), "GO_TEST_PKGS=./sdk/go/transport ./pkg/engine")
	if got := raceRecipePkgs(t, mixed, root); !slices.Equal(got, []string{"./pkg/engine"}) {
		t.Errorf("scoped mixed: make test runs %q in the root module, want ./pkg/engine", got)
	}
	if got := raceRecipePkgs(t, mixed, sdk); !slices.Equal(got, []string{"./transport"}) {
		t.Errorf("scoped mixed: make test runs %q in sdk/go, want ./transport", got)
	}

	only := mustMake(t, exec.Command("make", "-n", "test"), "GO_TEST_PKGS=./sdk/go/transport")
	if got := raceRecipePkgs(t, only, sdk); !slices.Equal(got, []string{"./transport"}) {
		t.Errorf("scoped to sdk/go only: make test runs %q in sdk/go, want ./transport", got)
	}
	if strings.Contains(only, "test: GO_TEST_PKGS names none") {
		t.Errorf("scoped to sdk/go only: make test says it runs nothing:\n%s", only)
	}

	unset := mustMake(t, exec.Command("make", "-n", "test"))
	for _, run := range raceRecipeRuns(unset) {
		if run.dir == sdk {
			t.Errorf("unset: make test runs the SDK module, which test-sdk runs:\n%s", unset)
		}
	}
}

// raceRecipeRun is one `go test -race` line of a dry-run recipe: the directory it runs in ("" for the
// repository root) and its package arguments.
type raceRecipeRun struct {
	dir  string
	pkgs []string
}

// raceRecipeRuns returns the dry-run recipe lines whose command, after an optional `cd <dir> &&` and
// an optional `env -u NAME ...` run (test's TEST_GO_ENV, however many names it unsets), is
// `go test -race`. The package arguments are the trailing words of the line that start with "./".
func raceRecipeRuns(dry string) []raceRecipeRun {
	var runs []raceRecipeRun
	for _, line := range strings.Split(dry, "\n") {
		words := strings.Fields(line)
		dir := ""
		if len(words) >= 3 && words[0] == "cd" && words[2] == "&&" {
			dir, words = words[1], words[3:]
		}
		if len(words) > 0 && words[0] == "env" {
			words = words[1:]
			for len(words) >= 2 && words[0] == "-u" {
				words = words[2:]
			}
		}
		if len(words) < 3 || words[0] != "go" || words[1] != "test" || words[2] != "-race" {
			continue
		}
		i := len(words)
		for i > 0 && strings.HasPrefix(words[i-1], "./") {
			i--
		}
		runs = append(runs, raceRecipeRun{dir: dir, pkgs: words[i:]})
	}
	return runs
}

// raceRecipePkgs returns the package arguments of the first `go test -race` recipe line (see
// raceRecipeRuns) that runs in dir, "" for the repository root.
func raceRecipePkgs(t *testing.T, dry, dir string) []string {
	t.Helper()
	for _, run := range raceRecipeRuns(dry) {
		if run.dir == dir {
			return run.pkgs
		}
	}
	t.Fatalf("no recipe line runs go test -race in %q in:\n%s", dir, dry)
	return nil
}
