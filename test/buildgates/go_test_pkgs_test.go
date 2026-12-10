package buildgates

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// goTestPkgsScope is the GO_TEST_PKGS value the scoped half of TestMakefileGoTestPkgs passes: one
// package of the api-keys unit leg and one of the service leg, both in the root module.
const goTestPkgsScope = "./pkg/api/errclass ./pkg/engine"

// goTestPkgsCoverDir is the COVER_DIR the real coverage-leg and coverage-merge runs use: relative to
// the repository root as coverage-leg requires, under the ignored coverage/ directory.
const goTestPkgsCoverDir = "coverage/go-test-pkgs-test"

// freshCoverDir empties goTestPkgsCoverDir and returns its absolute path.
func freshCoverDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(repoRoot(t), goTestPkgsCoverDir)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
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
// scopeEnv(extra...), and returns its combined output and error.
func runMake(t *testing.T, cmd *exec.Cmd, extra ...string) (string, error) {
	t.Helper()
	cmd.Dir = repoRoot(t)
	cmd.Env = scopeEnv(extra...)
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

// TestMakefileGoTestPkgs holds the GO_TEST_PKGS contract (#2213): unset, the unit, race, coverage
// and lint targets run the package lists they always ran; set, they run only the named packages,
// a leg that names none runs nothing and succeeds, and coverage floors apply to what ran.
func TestMakefileGoTestPkgs(t *testing.T) {
	scoped := "GO_TEST_PKGS=" + goTestPkgsScope
	want := strings.Fields(goTestPkgsScope)

	t.Run("test", func(t *testing.T) {
		const run = "go test -race"
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "test")), run); !slices.Equal(got, []string{"./pkg/...", "./cmd/...", "./test/buildgates/..."}) {
			t.Errorf("unset: make test runs %q, want ./pkg/... ./cmd/... ./test/buildgates/...", got)
		}
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "test"), scoped), run); !slices.Equal(got, want) {
			t.Errorf("scoped: make test runs %q, want %q", got, want)
		}
	})

	t.Run("test-sdk", func(t *testing.T) {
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
		const run = "golangci-lint run"
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "lint")), run); !slices.Equal(got, []string{"./..."}) {
			t.Errorf("unset: make lint lints %q, want ./...", got)
		}
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "lint"), scoped), run); !slices.Equal(got, want) {
			t.Errorf("scoped: make lint lints %q, want %q", got, want)
		}
	})

	t.Run("unit legs", func(t *testing.T) {
		legs := strings.Fields(mustMake(t, exec.Command("make", "-s", "print-coverage-legs")))
		if len(legs) == 0 {
			t.Fatal("make print-coverage-legs printed no leg")
		}
		ran := map[string]string{}
		for _, leg := range legs {
			full := strings.Fields(mustMake(t, exec.Command("make", "-s", "print-coverage-leg-packages"), "COVER_LEG="+leg))
			if len(full) == 0 {
				t.Errorf("unset: leg %s names no package", leg)
			}
			for _, p := range strings.Fields(mustMake(t, exec.Command("make", "-s", "print-coverage-leg-packages"), "COVER_LEG="+leg, scoped)) {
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

	t.Run("leg with none of the packages", func(t *testing.T) {
		dir := freshCoverDir(t)
		out := mustMake(t, exec.Command("make", "coverage-leg", "COVER_DIR="+goTestPkgsCoverDir), "COVER_LEG=tenant", scoped)
		if !strings.Contains(out, "leg tenant runs none of GO_TEST_PKGS") {
			t.Errorf("scoped coverage-leg tenant did not report running nothing:\n%s", out)
		}
		if got, err := os.ReadFile(filepath.Join(dir, "leg-tenant.out")); err != nil || string(got) != "mode: atomic\n" {
			t.Errorf("scoped coverage-leg tenant profile = %q (err %v), want its mode line alone", got, err)
		}
	})

	t.Run("coverage-merge", func(t *testing.T) {
		const ratchet = "go run ./test/tools/coverratchet"
		dry := mustMake(t, exec.Command("make", "-n", "coverage-merge"))
		if !strings.Contains(dry, ratchet+" -profile coverage/total.out -baseline test/coverage-baseline.txt ") || strings.Contains(dry, "-discovery-floor") {
			t.Errorf("unset: coverage-merge does not gate total.out against the whole baseline:\n%s", dry)
		}

		errclass := "github.com/jeremyhahn/go-qrdb/pkg/api/errclass/errclass.go:1.1,9.2 10 "
		legs := strings.Fields(mustMake(t, exec.Command("make", "-s", "print-coverage-legs")))
		// writeLegs writes every leg's profile as a scoped coverage-leg would: api-keys measures
		// errclass with the given count (unless count is empty), each other leg ran nothing.
		writeLegs := func(count string) string {
			dir := freshCoverDir(t)
			for _, leg := range legs {
				profile := "mode: atomic\n"
				if leg == "api-keys" && count != "" {
					profile += errclass + count + "\n"
				}
				if err := os.WriteFile(filepath.Join(dir, "leg-"+leg+".out"), []byte(profile), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			return dir
		}
		merge := func(count string, extra ...string) (string, error) {
			writeLegs(count)
			return runMake(t, exec.Command("make", "coverage-merge", "COVER_DIR="+goTestPkgsCoverDir), extra...)
		}

		if out, err := merge("1", scoped); err != nil {
			t.Fatalf("scoped coverage-merge of a fully covered errclass failed: %v\n%s", err, out)
		}
		cut, err := os.ReadFile(filepath.Join(repoRoot(t), goTestPkgsCoverDir, "baseline-scoped.txt"))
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

		if out, err := merge("1"); err == nil {
			t.Errorf("unset: coverage-merge passed a profile of errclass alone against the whole baseline:\n%s", out)
		}

		dir := writeLegs("1")
		if err := os.Remove(filepath.Join(dir, "leg-tenant.out")); err != nil {
			t.Fatal(err)
		}
		if out, err := runMake(t, exec.Command("make", "coverage-merge", "COVER_DIR="+goTestPkgsCoverDir), scoped); err == nil || !strings.Contains(out, "did not pass") {
			t.Errorf("scoped: coverage-merge passed without leg tenant's profile (err %v):\n%s", err, out)
		}

		writeLegs("")
		out := mustMake(t, exec.Command("make", "coverage-merge", "COVER_DIR="+goTestPkgsCoverDir), scoped)
		if !strings.Contains(out, "nothing to gate") {
			t.Errorf("scoped coverage-merge with no leg profile did not report nothing to gate:\n%s", out)
		}
	})

	t.Run("coverage-baseline refuses a scoped run", func(t *testing.T) {
		// COVER_LEGS= keeps a broken refusal from running every leg.
		out, err := runMake(t, exec.Command("make", "coverage-baseline", "COVER_LEGS="), scoped)
		if err == nil || !strings.Contains(out, "unset GO_TEST_PKGS") {
			t.Errorf("scoped coverage-baseline does not refuse (err %v):\n%s", err, out)
		}
	})
}
