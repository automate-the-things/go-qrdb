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
		if got := recipePkgs(t, mustMake(t, exec.Command("make", "-n", "test"), scoped), "go test -race"); !slices.Equal(got, []string{rel}) {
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
	const root, sdk = "go test -race", "cd sdk/go && go test -race"

	mixed := mustMake(t, exec.Command("make", "-n", "test"), "GO_TEST_PKGS=./sdk/go/transport ./pkg/engine")
	if got := recipePkgs(t, mixed, root); !slices.Equal(got, []string{"./pkg/engine"}) {
		t.Errorf("scoped mixed: make test runs %q in the root module, want ./pkg/engine", got)
	}
	if got := recipePkgs(t, mixed, sdk); !slices.Equal(got, []string{"./transport"}) {
		t.Errorf("scoped mixed: make test runs %q in sdk/go, want ./transport", got)
	}

	only := mustMake(t, exec.Command("make", "-n", "test"), "GO_TEST_PKGS=./sdk/go/transport")
	if got := recipePkgs(t, only, sdk); !slices.Equal(got, []string{"./transport"}) {
		t.Errorf("scoped to sdk/go only: make test runs %q in sdk/go, want ./transport", got)
	}
	if strings.Contains(only, "test: GO_TEST_PKGS names none") {
		t.Errorf("scoped to sdk/go only: make test says it runs nothing:\n%s", only)
	}

	if unset := mustMake(t, exec.Command("make", "-n", "test")); strings.Contains(unset, sdk) {
		t.Errorf("unset: make test runs the SDK module, which test-sdk runs:\n%s", unset)
	}
}
