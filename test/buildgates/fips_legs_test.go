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

// fips_legs_test.go is the gate over CI's FIPS 140-3 legs (#1230).
//
// ci.yml's `fips` job runs the two unit suites, `make test` and `make
// test-sdk`, under GODEBUG=fips140=only as parallel matrix shards, one per
// name in the Makefile's FIPS_LEGS, each `make test-fips-leg FIPS_LEG=<shard>`
// running its share of `make -s print-fips-packages`, dealt by measured time:
// each package whole, or, for a package one shard cannot hold, split by test
// name with the filters of the unit legs that split it (fips_split_test.go
// proves those select each of its tests once). Every shard runs twice (#3118):
// on the module the release's -fips artifacts are pinned to, the Makefile's
// RELEASE_FIPS_MODULE, and on `latest`, the toolchain's own. The job is the evidence the
// product is FIPS-clean only while the shards together are exactly both
// suites (sharded, not narrowed: Tenant 12:55Z review of #1902), so this
// gate fails when:
//
//   - a package of either suite, or of any unit leg, is in no shard, or a
//     split package lacks one of the unit legs that split it;
//   - a package or split leg is in two shards, a package runs both whole and
//     split, or a shard runs none or a package outside both suites, or in the
//     other module's directory;
//   - FIPS_WEIGHTS weighs a package of neither suite;
//   - ci.yml's matrix is not FIPS_LEGS on each of the two modules, its
//     FIPS_ENV does not select the matrix's module, or it lets one leg's failure cancel the
//     others, or its test step runs -race, does not run the matrix's leg or
//     does not put FIPS_ENV in front of it;
//   - the CI image's base stage does not leave the pinned module unpacked in
//     its module cache, which the shards cannot write to;
//   - a leg has no time limit of its own, one over the hosted runner's
//     ceiling (jobMinutesCeiling), or a go test per-package budget not 5
//     minutes inside it.
//
// Discovery floors on the leg and package counts keep an empty parse from
// passing: every other assertion is inside a loop, and an empty loop reports
// success.
package buildgates

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const (
	fipsLegTarget = "make test-fips-leg FIPS_LEG="
	// fipsLegCmd opens the command the toolchain container runs: the job's
	// FIPS_ENV in front of the shard. The container gets a fixed environment,
	// so a shard without this prefix runs on no FIPS module.
	fipsLegCmd     = "\"$FIPS_ENV " + fipsLegTarget
	fipsLegKey     = "leg"
	fipsLegEnv     = "${{ matrix.leg }}"
	fipsLegFix     = "print-fips-packages must list every package of `make test` and `make test-sdk`"
	fipsModuleKey  = "module"
	fipsMinutesKey = "minutes"
	fipsMinutesEnv = "${{ matrix.minutes }}"
	// fipsBudget is the step's go test per-package budget: the leg's limit
	// less 5 minutes, so a runaway package is named before the leg is killed.
	// ci-template v1.80 sets it through a GOTEST override with no -race: every
	// package already runs under -race in the coverage legs, and the FIPS legs
	// prove the FIPS 140-3 mode (fipsJobEnv).
	fipsBudget = "GOTEST='go test -count=1 -v -timeout=$((FIPS_LEG_MINUTES - 5))m'"
	// fipsJobEnv is the job's FIPS_ENV: the entry's module, chosen at build
	// time, under the strict enforcement level.
	fipsJobEnv = "GOFIPS140=${{ matrix.module }} GODEBUG=fips140=only"
	// fipsReleasePin is the module the release's -fips artifacts are built
	// on, NIST certificate 5581, and fipsLatest the toolchain's own module.
	fipsReleasePin = "v1.26.0"
	fipsLatest     = "latest"
	// fipsLegCeiling is the most minutes any leg may run: a hosted job's.
	fipsLegCeiling = jobMinutesCeiling
	// fipsBuildCmd is the build step's command: every package against the
	// FIPS module. It runs in one shard only, FIPS_BUILD_LEG (#2314).
	fipsBuildCmd = "$FIPS_ENV go build ./..."

	// Floors, well under today's counts (5 shards, 210 root and 53 SDK
	// packages), so a broken listing fails rather than checks nothing.
	fipsLegFloor     = 4
	fipsRootPkgFloor = 150
	fipsSDKPkgFloor  = 40

	// fipsSDKDir is the SDK module's directory, as print-fips-packages
	// prints it; the root module's is ".".
	fipsSDKDir = "sdk/go"
)

// fipsWorkflow is the slice of ci.yml the gate reads.
type fipsWorkflow struct {
	Jobs map[string]struct {
		Strategy struct {
			FailFast *bool     `yaml:"fail-fast"`
			Matrix   yaml.Node `yaml:"matrix"`
		} `yaml:"strategy"`
		TimeoutMinutes string            `yaml:"timeout-minutes"`
		Env            map[string]string `yaml:"env"`
		Steps          []fipsStep        `yaml:"steps"`
	} `yaml:"jobs"`
}

// fipsStep is one step of the fips job.
type fipsStep struct {
	Name string            `yaml:"name"`
	If   string            `yaml:"if"`
	Env  map[string]string `yaml:"env"`
	Run  string            `yaml:"run"`
}

// fipsJobProblems checks ci.yml's fips job against the Makefile's legs, the
// modules each leg runs on and its FIPS_BUILD_LEG, the one leg that builds
// every package.
func fipsJobProblems(body []byte, legs, modules []string, buildLeg string) []string {
	var wf fipsWorkflow
	if err := yaml.Unmarshal(body, &wf); err != nil {
		return []string{"parse ci.yml: " + err.Error()}
	}
	job, ok := wf.Jobs[fipsJob]
	if !ok {
		return []string{"ci.yml has no " + fipsJob + " job"}
	}
	var problems []string
	if job.Strategy.FailFast == nil || *job.Strategy.FailFast {
		problems = append(problems, fipsJob+" lacks `fail-fast: false`: one failing leg would cancel the "+
			"others, and their packages would go unmeasured")
	}
	if job.TimeoutMinutes != fipsMinutesEnv {
		problems = append(problems, fipsJob+"'s timeout-minutes is "+strconv.Quote(job.TimeoutMinutes)+
			"; want "+fipsMinutesEnv+", each leg's own limit")
	}
	if job.Env["FIPS_ENV"] != fipsJobEnv {
		problems = append(problems, fipsJob+"'s FIPS_ENV is "+strconv.Quote(job.Env["FIPS_ENV"])+
			"; want "+fipsJobEnv+", the matrix entry's module")
	}
	problems = append(problems, fipsMatrixProblems(job.Strategy.Matrix, legs, modules)...)
	runs := 0
	for _, s := range job.Steps {
		if !strings.Contains(s.Run, fipsLegTarget) {
			continue
		}
		runs++
		if s.Env["FIPS_LEG"] != fipsLegEnv || !strings.Contains(s.Run, fipsLegTarget+"'$FIPS_LEG'") {
			problems = append(problems, fipsJob+"'s step "+strconv.Quote(s.Name)+" does not run the matrix's "+
				"leg; want env FIPS_LEG: "+fipsLegEnv+" and "+fipsLegTarget+"'$FIPS_LEG'")
		}
		if !strings.Contains(s.Run, fipsLegCmd) {
			problems = append(problems, fipsJob+"'s step "+strconv.Quote(s.Name)+" does not run the shard under "+
				"the job's FIPS_ENV; want "+fipsLegCmd+" in the container's command")
		}
		if s.Env["FIPS_LEG_MINUTES"] != fipsMinutesEnv || !strings.Contains(s.Run, fipsBudget) {
			problems = append(problems, fipsJob+"'s step "+strconv.Quote(s.Name)+" does not set go test's "+
				"per-package budget inside the leg's limit; want env FIPS_LEG_MINUTES: "+fipsMinutesEnv+
				" and "+fipsBudget)
		}
		if strings.Contains(s.Run, "-race") {
			problems = append(problems, fipsJob+"'s step "+strconv.Quote(s.Name)+" runs under -race; ci-template v1.80 "+
				"runs the FIPS legs without it (the coverage legs run every package under -race)")
		}
	}
	if runs != 1 {
		problems = append(problems, fipsJob+" has "+strconv.Itoa(runs)+" steps running "+
			strconv.Quote(fipsLegTarget)+"; want exactly one")
	}
	return append(problems, fipsBuildProblems(job.Steps, legs, buildLeg)...)
}

// fipsBuildProblems checks the job builds every package against the FIPS
// module in exactly one step, run by FIPS_BUILD_LEG's shard alone (#2314):
// the build is the same in every shard, so one shard proves it.
func fipsBuildProblems(steps []fipsStep, legs []string, buildLeg string) []string {
	var problems []string
	if !slices.Contains(legs, buildLeg) {
		problems = append(problems, "FIPS_BUILD_LEG "+strconv.Quote(buildLeg)+" is not a leg `make -s print-fips-legs` "+
			"prints; fix: name one of FIPS_LEGS")
	}
	want := "${{ matrix.leg == '" + buildLeg + "' }}"
	builds := 0
	for _, s := range steps {
		if !strings.Contains(s.Run, fipsBuildCmd) {
			continue
		}
		builds++
		if strings.TrimSpace(s.If) != want {
			problems = append(problems, fipsJob+"'s step "+strconv.Quote(s.Name)+" has if "+strconv.Quote(s.If)+
				"; want "+want+": one shard, FIPS_BUILD_LEG, builds every package")
		}
	}
	if builds != 1 {
		problems = append(problems, fipsJob+" has "+strconv.Itoa(builds)+" steps running "+
			strconv.Quote(fipsBuildCmd)+"; want exactly one")
	}
	return problems
}

// fipsMatrixProblems checks the matrix is one literal `include:` list naming
// every Makefile leg once on each module, each with its own limit.
func fipsMatrixProblems(m yaml.Node, legs, modules []string) []string {
	if m.Kind != yaml.MappingNode || len(m.Content) != 2 || m.Content[0].Value != "include" {
		return []string{fipsJob + "'s matrix is not one `include:` list of {" + fipsLegKey + ", " +
			fipsModuleKey + ", " + fipsMinutesKey + "} entries: any other axis multiplies or edits the legs"}
	}
	if m.Content[1].Kind != yaml.SequenceNode {
		return []string{fipsJob + "'s matrix include is not a literal list"}
	}
	type entry struct{ leg, module string }
	var problems []string
	var got []entry
	for _, e := range m.Content[1].Content {
		leg, module, bad := fipsEntryProblems(e)
		problems = append(problems, bad...)
		if leg == "" || module == "" {
			continue
		}
		if slices.Contains(got, entry{leg, module}) {
			problems = append(problems, fipsJob+"'s matrix names leg "+strconv.Quote(leg)+" on module "+
				strconv.Quote(module)+" twice")
			continue
		}
		got = append(got, entry{leg, module})
		if !slices.Contains(legs, leg) {
			problems = append(problems, fipsJob+"'s matrix names leg "+strconv.Quote(leg)+
				", which `make -s print-fips-legs` does not print; fix: delete it from the matrix")
		}
		if !slices.Contains(modules, module) {
			problems = append(problems, fipsJob+"'s matrix names module "+strconv.Quote(module)+
				"; want only "+strings.Join(modules, " and "))
		}
	}
	for _, module := range modules {
		for _, l := range legs {
			if !slices.Contains(got, entry{l, module}) {
				problems = append(problems, fipsJob+"'s matrix runs no leg "+strconv.Quote(l)+" on module "+
					strconv.Quote(module)+"; fix: add it to the matrix (`make -s print-fips-legs` lists the legs)")
			}
		}
	}
	return problems
}

// fipsEntryProblems checks one include entry is exactly a leg name, a module
// and the leg's limit in minutes: more than the 5-minute margin go test's
// budget is cut by, and at most fipsLegCeiling. It returns the leg and the
// module, each empty when there is none.
func fipsEntryProblems(e *yaml.Node) (string, string, []string) {
	if e.Kind != yaml.MappingNode {
		return "", "", []string{fipsJob + "'s matrix include has an entry that is not a mapping"}
	}
	var leg, module, minutes string
	var problems []string
	for i := 0; i+1 < len(e.Content); i += 2 {
		switch key, val := e.Content[i].Value, e.Content[i+1].Value; key {
		case fipsLegKey:
			leg = val
		case fipsModuleKey:
			module = val
		case fipsMinutesKey:
			minutes = val
		default:
			problems = append(problems, fipsJob+"'s matrix entry has key "+strconv.Quote(key)+
				"; want only "+fipsLegKey+", "+fipsModuleKey+" and "+fipsMinutesKey)
		}
	}
	if leg == "" {
		return "", module, append(problems, fipsJob+"'s matrix has an entry with no "+fipsLegKey)
	}
	if module == "" {
		problems = append(problems, fipsJob+"'s leg "+strconv.Quote(leg)+" has no "+fipsModuleKey)
	}
	if n, err := strconv.Atoi(minutes); err != nil || n <= 5 || n > fipsLegCeiling {
		problems = append(problems, fipsJob+"'s leg "+strconv.Quote(leg)+" has "+fipsMinutesKey+" "+
			strconv.Quote(minutes)+"; want a whole number over 5 and at most "+strconv.Itoa(fipsLegCeiling))
	}
	return leg, module, problems
}

// fipsPartitionProblems checks the shards run the suites exactly. A shard's
// item is a package run whole, or `<package> <unit leg>`: the package's tests
// that unit leg's filter selects. splits maps a package to the unit legs whose
// filters together select each of its tests once (fips_split_test.go). Every
// package of suite runs whole in one shard or as one item for each of its
// splits legs; no item runs twice, and every shard runs one.
func fipsPartitionProblems(legs []string, legPkgs map[string][]string, suite []string, splits map[string][]string) []string {
	var problems []string
	legOf := map[string]string{}
	whole := map[string]bool{}
	parts := map[string][]string{}
	for _, l := range legs {
		if len(legPkgs[l]) == 0 {
			problems = append(problems, "FIPS shard "+strconv.Quote(l)+" runs no package; fix: delete it "+
				"from FIPS_LEGS, or correct print-fips-leg-packages")
		}
		for _, item := range legPkgs[l] {
			if prev, dup := legOf[item]; dup {
				problems = append(problems, item+" runs in FIPS shard "+prev+" and again in shard "+l+
					"; fix: print-fips-packages must list each package, and each split leg, once")
				continue
			}
			legOf[item] = l
			p, leg, split := strings.Cut(item, " ")
			if !slices.Contains(suite, p) {
				problems = append(problems, "FIPS shard "+l+" runs "+p+", which neither `make test` nor "+
					"`make test-sdk` runs; fix: correct print-fips-packages")
				continue
			}
			if !split {
				whole[p] = true
				continue
			}
			if !slices.Contains(splits[p], leg) {
				problems = append(problems, "FIPS shard "+l+" runs "+p+" split by unit leg "+leg+", which does "+
					"not split it (its split legs: "+strings.Join(splits[p], ", ")+"); fix: name in "+
					"FIPS_SHARD_<shard> only unit legs that split one package by test name")
				continue
			}
			parts[p] = append(parts[p], leg)
		}
	}
	for _, p := range suite {
		switch {
		case whole[p] && len(parts[p]) > 0:
			problems = append(problems, p+" runs whole and split by test name in the FIPS shards; fix: "+fipsLegFix)
		case len(parts[p]) > 0:
			for _, leg := range splits[p] {
				if !slices.Contains(parts[p], leg) {
					problems = append(problems, p+": the tests unit leg "+leg+" selects are in no FIPS shard; "+
						"fix: name "+leg+" in a FIPS_SHARD_<shard> beside the package's other split legs")
				}
			}
		case !whole[p]:
			problems = append(problems, p+" is in no FIPS shard; fix: "+fipsLegFix)
		}
	}
	return problems
}

// goList lists the import paths patterns match in dir under tags.
func goList(t *testing.T, dir, tags string, patterns ...string) []string {
	t.Helper()
	pkgs, err := listPackages(dir, tags, patterns...)
	if err != nil {
		t.Fatal(err)
	}
	return pkgs
}

// goListError is a failed go list, carrying the stderr that names its cause:
// an exit status alone says nothing about which package or file failed.
type goListError struct {
	dir      string
	patterns []string
	err      error
	stderr   string
}

func (e *goListError) Error() string {
	return "go list " + strings.Join(e.patterns, " ") + " in " + e.dir + ": " + e.err.Error() + "\n" + e.stderr
}

func (e *goListError) Unwrap() error { return e.err }

// listPackages runs go list under tags in dir and returns the import paths it
// prints, or a *goListError holding go list's stderr.
func listPackages(dir, tags string, patterns ...string) ([]string, error) {
	cmd := exec.Command("go", append([]string{"list", "-tags", tags}, patterns...)...) // #nosec G204 -- patterns come from the Makefile's own TEST_PKGS
	cmd.Dir = dir
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return nil, &goListError{dir: dir, patterns: patterns, err: err, stderr: errOut.String()}
	}
	return strings.Fields(out.String()), nil
}

// TestFIPSLegs_ListPackagesReportsStderr proves a failing go list's own
// message reaches the gate's failure text, not only its exit status: run
// 70728 failed with "exit status 1" and nothing to say which package broke.
func TestFIPSLegs_ListPackagesReportsStderr(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/broken\n\ngo 1.21\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "broken.go"), []byte("packag broken\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := listPackages(dir, "", "./...")
	var gle *goListError
	if !errors.As(err, &gle) {
		t.Fatalf("listPackages on a broken package: err = %v, want a *goListError", err)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Errorf("goListError does not unwrap to the *exec.ExitError: %v", err)
	}
	for _, want := range []string{"broken.go", "expected 'package'", "in " + dir} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("failure text lacks %q:\n%s", want, err)
		}
	}
}

// TestFIPSLegs_ListPackagesListsAPackage is the passing case: the import paths
// go list prints come back, and stderr is not mixed into them.
func TestFIPSLegs_ListPackagesListsAPackage(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/fine\n\ngo 1.21\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "fine.go"), []byte("package fine\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pkgs, err := listPackages(dir, "", "./...")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(pkgs, []string{"example.com/fine"}) {
		t.Errorf("listPackages = %q, want [example.com/fine]", pkgs)
	}
}

func TestFIPSLegs_ShardsPartitionTheSuites(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	legs := strings.Fields(makeOutput(t, root, "print-fips-legs"))
	if len(legs) < fipsLegFloor {
		t.Fatalf("`make -s print-fips-legs` printed %d legs, below the floor of %d", len(legs), fipsLegFloor)
	}

	tags := makeOutput(t, root, "print-build-tags")
	rootPkgs := goList(t, root, tags, strings.Fields(makeOutput(t, root, "print-test-pkgs"))...)
	sdkPkgs := goList(t, filepath.Join(root, fipsSDKDir), tags, "./...")
	if len(rootPkgs) < fipsRootPkgFloor || len(sdkPkgs) < fipsSDKPkgFloor {
		t.Fatalf("listed %d root and %d SDK packages, below the floors of %d and %d",
			len(rootPkgs), len(sdkPkgs), fipsRootPkgFloor, fipsSDKPkgFloor)
	}
	suite := append(slices.Clone(rootPkgs), sdkPkgs...)

	// Every package a unit leg runs is in the suites, so it is in a shard:
	// the FIPS run covers what the unit legs cover. A unit leg with a test
	// filter over one package is one of the legs that split it.
	splits := map[string][]string{}
	for _, l := range strings.Fields(makeOutput(t, root, "print-coverage-legs")) {
		pkgs := strings.Fields(makeOutput(t, root, "print-unit-leg-packages", "UNIT_LEG="+l))
		for _, p := range pkgs {
			if !slices.Contains(suite, p) {
				t.Errorf("unit leg %s runs %s, which no FIPS shard runs; fix: %s", l, p, fipsLegFix)
			}
		}
		if len(pkgs) == 1 && unitLegFilter(t, root, l).split() {
			splits[pkgs[0]] = append(splits[pkgs[0]], l)
		}
	}

	legPkgs := make(map[string][]string, len(legs))
	for _, l := range legs {
		for line := range strings.Lines(makeOutput(t, root, "print-fips-leg-packages", "FIPS_LEG="+l)) {
			dir, item, ok := strings.Cut(strings.TrimSpace(line), " ")
			p, _, _ := strings.Cut(item, " ")
			want := rootPkgs
			if dir == fipsSDKDir {
				want = sdkPkgs
			}
			if !ok || (dir != "." && dir != fipsSDKDir) || !slices.Contains(want, p) {
				t.Errorf("FIPS shard %s lists %q; want `<module dir> <import path> [<unit leg>]` with dir . for "+
					"a root package and %s for an SDK one", l, line, fipsSDKDir)
			}
			legPkgs[l] = append(legPkgs[l], item)
		}
	}
	for _, p := range fipsPartitionProblems(legs, legPkgs, suite, splits) {
		t.Error(p)
	}

	// A weight names a package of the suites, so a moved or renamed package
	// cannot leave the deal weighing nothing.
	for _, w := range strings.Fields(makeOutput(t, root, "print-fips-weights")) {
		rel, secs, ok := strings.Cut(w, "=")
		if n, err := strconv.Atoi(secs); !ok || err != nil || n <= 0 {
			t.Errorf("FIPS_WEIGHTS entry %q is not <package path>=<whole seconds>", w)
		}
		if !slices.Contains(suite, localModule+"/"+rel) {
			t.Errorf("FIPS_WEIGHTS weighs %s, a package of neither suite; fix: correct its path or drop it", rel)
		}
	}

	body, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatalf("read ci.yml: %v", err)
	}
	for _, p := range fipsJobProblems(body, legs, []string{fipsReleasePin, fipsLatest}, makeOutput(t, root, "print-fips-build-leg")) {
		t.Error(p)
	}
}

// TestFIPSLegs_ReleasePin holds the module the release's -fips artifacts are
// built on to the literal the shards run on (#3118): a RELEASE_FIPS_MODULE
// changed alone fails here before a release is cut.
func TestFIPSLegs_ReleasePin(t *testing.T) {
	const target = "print-release-fips-module"
	got := makeOutput(t, repoRoot(t), "--eval="+target+": ; @echo $(RELEASE_FIPS_MODULE)", target)
	if got != fipsReleasePin {
		t.Errorf("the Makefile's RELEASE_FIPS_MODULE is %q; want %q, the module the fips job runs on", got, fipsReleasePin)
	}
}

// fipsImagePinProblem returns why the CI image's base stage does not leave the
// pinned FIPS module unpacked and readable in its module cache, or "". The go
// command unpacks a GOFIPS140 version from GOROOT into GOMODCACHE on first use,
// and a run's user cannot write to the image's cache, so without that step
// every shard and release build on the pin ends in "permission denied" (#3118).
func fipsImagePinProblem(dockerfile, pin string) string {
	const open = "chmod -R a+rX /gomodcache"
	stage := ""
	for _, ins := range dockerInstructions(dockerfile) {
		f := strings.Fields(ins)
		switch {
		case strings.EqualFold(f[0], "FROM"):
			stage = f[len(f)-1]
		case stage == ciImageBaseStage && strings.EqualFold(f[0], "RUN"):
			_, after, ok := strings.Cut(ins, "GOFIPS140="+pin+" go list std ")
			if !ok {
				continue
			}
			if !strings.Contains(after, open) {
				return "unpacks the module but does not run `" + open + "` after it"
			}
			return ""
		}
	}
	return "does not run `GOFIPS140=" + pin + " go list std`"
}

// TestFIPSLegs_ImageHoldsTheReleasePin holds the CI image to the pinned
// module: the shards and release-cross run in it as a user who cannot write to
// its module cache.
func TestFIPSLegs_ImageHoldsTheReleasePin(t *testing.T) {
	body, err := os.ReadFile(filepath.Join(repoRoot(t), ciImageDockerfile))
	if err != nil {
		t.Fatal(err)
	}
	if p := fipsImagePinProblem(string(body), fipsReleasePin); p != "" {
		t.Errorf("%s's stage %s %s", ciImageDockerfile, ciImageBaseStage, p)
	}

	const (
		unpack = "    GOFIPS140=v9 go list std >/dev/null; \\\n"
		good   = "FROM x AS base\nRUN set -eu; \\\n" + unpack + "    chmod -R a+rX /gomodcache\nFROM base AS toolchain\n"
	)
	for _, c := range []struct{ name, body, want string }{
		{"unpacked and readable", good, ""},
		{"not unpacked", strings.Replace(good, unpack, "", 1), "does not run `GOFIPS140=v9"},
		{"another version", strings.Replace(good, "v9", "v8", 1), "does not run `GOFIPS140=v9"},
		{"another stage", strings.Replace(good, "AS base", "AS tools", 1), "does not run `GOFIPS140=v9"},
		{"not opened after", "FROM x AS base\nRUN chmod -R a+rX /gomodcache; GOFIPS140=v9 go list std >/dev/null\n", "does not run `chmod"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := fipsImagePinProblem(c.body, "v9")
			if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
				t.Errorf("problem = %q, want one containing %q", got, c.want)
			}
		})
	}
}

func TestFIPSLegs_PartitionProblems(t *testing.T) {
	legs := []string{"a", "b", "c"}
	suite := []string{"p1", "p2", "p3"}
	splits := map[string][]string{"p3": {"x", "y"}}
	cases := []struct {
		name    string
		legPkgs map[string][]string
		want    string
	}{
		{"valid", map[string][]string{"a": {"p1"}, "b": {"p2", "p3 x"}, "c": {"p3 y"}}, ""},
		{"valid whole", map[string][]string{"a": {"p1"}, "b": {"p2"}, "c": {"p3"}}, ""},
		{"missing", map[string][]string{"a": {"p1"}, "b": {"p3 x"}, "c": {"p3 y"}}, "p2 is in no FIPS shard"},
		{"split leg missing", map[string][]string{"a": {"p1"}, "b": {"p2"}, "c": {"p3 x"}}, "the tests unit leg y selects are in no FIPS shard"},
		{"duplicate", map[string][]string{"a": {"p1", "p2"}, "b": {"p2"}, "c": {"p3"}}, "p2 runs in FIPS shard a and again in shard b"},
		{"split leg twice", map[string][]string{"a": {"p1", "p3 x"}, "b": {"p2", "p3 x"}, "c": {"p3 y"}}, "p3 x runs in FIPS shard a and again in shard b"},
		{"whole and split", map[string][]string{"a": {"p1", "p3"}, "b": {"p2", "p3 x"}, "c": {"p3 y"}}, "p3 runs whole and split"},
		{"not a split leg", map[string][]string{"a": {"p1"}, "b": {"p2", "p3 x"}, "c": {"p3 z"}}, "split by unit leg z"},
		{"empty shard", map[string][]string{"a": nil, "b": {"p1", "p2"}, "c": {"p3"}}, `FIPS shard "a" runs no package`},
		{"outside the suites", map[string][]string{"a": {"p1", "q"}, "b": {"p2"}, "c": {"p3"}}, "FIPS shard a runs q"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := fipsPartitionProblems(legs, c.legPkgs, suite, splits)
			if c.want == "" {
				if len(p) != 0 {
					t.Fatalf("want no problems, got %q", p)
				}
				return
			}
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, c.want) }) {
				t.Fatalf("want a problem containing %q, got %q", c.want, p)
			}
		})
	}
}

const fipsJobFixture = `jobs:
  fips:
    strategy:
      fail-fast: false
      matrix:
        include:
          - leg: a
            module: pin
            minutes: 45
          - leg: rest
            module: pin
            minutes: 30
          - leg: a
            module: latest
            minutes: 45
          - leg: rest
            module: latest
            minutes: 30
    timeout-minutes: ${{ matrix.minutes }}
    env:
      FIPS_ENV: GOFIPS140=${{ matrix.module }} GODEBUG=fips140=only
    steps:
      - name: Build all packages against the FIPS module
        if: ${{ matrix.leg == 'a' }}
        run: scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" "$FIPS_ENV go build ./..."
      - name: Unit tests (FIPS 140-only)
        env:
          FIPS_LEG: ${{ matrix.leg }}
          FIPS_LEG_MINUTES: ${{ matrix.minutes }}
        run: scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" "$FIPS_ENV make test-fips-leg FIPS_LEG='$FIPS_LEG' GOTEST='go test -count=1 -v -timeout=$((FIPS_LEG_MINUTES - 5))m'"
`

func TestFIPSLegs_JobProblems(t *testing.T) {
	legs := []string{"a", "rest"}
	modules := []string{"pin", "latest"}
	if p := fipsJobProblems([]byte(fipsJobFixture), legs, modules, "a"); len(p) != 0 {
		t.Fatalf("valid fixture: want no problems, got %q", p)
	}
	if p := fipsJobProblems([]byte(fipsJobFixture), legs, modules, "zz"); !slices.ContainsFunc(p, func(s string) bool {
		return strings.Contains(s, `FIPS_BUILD_LEG "zz" is not a leg`)
	}) {
		t.Fatalf("build leg outside the legs: want a FIPS_BUILD_LEG problem, got %q", p)
	}
	cases := []struct {
		name, old, new, want string
	}{
		{"leg missing", "          - leg: rest\n            module: pin\n            minutes: 30\n", "", `runs no leg "rest" on module "pin"`},
		{"leg missing on latest", "          - leg: rest\n            module: latest\n            minutes: 30\n", "", `runs no leg "rest" on module "latest"`},
		{"unknown module", "module: latest", "module: v1.0.0", `names module "v1.0.0"`},
		{"no module", "            module: pin\n", "", `leg "a" has no module`},
		{"fixed module", "GOFIPS140=${{ matrix.module }}", "GOFIPS140=latest", "FIPS_ENV is \"GOFIPS140=latest"},
		{"not strict", "fips140=only", "fips140=on", "FIPS_ENV is"},
		{"no FIPS_ENV", "    env:\n      FIPS_ENV: GOFIPS140=${{ matrix.module }} GODEBUG=fips140=only\n", "", `FIPS_ENV is ""`},
		{"unknown leg", "leg: rest", "leg: b", `names leg "b"`},
		{"leg twice", "leg: rest", "leg: a", `names leg "a" on module "pin" twice`},
		{"extra axis", "        include:", "        os: [x]\n        include:", "not one `include:` list"},
		{"extra key", "minutes: 30", "minutes: 30\n            os: x", `has key "os"`},
		{"no leg", "- leg: rest", "- os: rest", "entry with no leg"},
		{"computed matrix", fipsJobFixture[strings.Index(fipsJobFixture, "include:"):strings.Index(fipsJobFixture, "\n    timeout-minutes")], "include: ${{ fromJSON(needs.x.outputs.legs) }}", "is not a literal list"},
		{"over ceiling", "minutes: 45", "minutes: 351", `"a" has minutes "351"`},
		{"under budget margin", "minutes: 30", "minutes: 5", `"rest" has minutes "5"`},
		{"no minutes", "\n            minutes: 30", "", `"rest" has minutes ""`},
		{"fixed limit", "timeout-minutes: ${{ matrix.minutes }}", "timeout-minutes: 45", "timeout-minutes is \"45\""},
		{"fail-fast", "fail-fast: false", "fail-fast: true", "fail-fast: false"},
		{"fixed leg", "FIPS_LEG='$FIPS_LEG'", "FIPS_LEG=a", "does not run the matrix's leg"},
		{"fixed budget", "-timeout=$((FIPS_LEG_MINUTES - 5))m", "-timeout=40m", "per-package budget"},
		// v1.79's GOTEST_TIMEOUT kept the Makefile's -race GOTEST.
		{"default GOTEST", "GOTEST='go test -count=1 -v -timeout=$((FIPS_LEG_MINUTES - 5))m'", "GOTEST_TIMEOUT=$((FIPS_LEG_MINUTES - 5))m", "per-package budget"},
		{"under -race", "go test -count=1 -v", "go test -race -count=1 -v", "runs under -race"},
		{"no minutes env", "          FIPS_LEG_MINUTES: ${{ matrix.minutes }}\n", "", "per-package budget"},
		{"shard without FIPS_ENV", "$FIPS_ENV make test-fips-leg", "make test-fips-leg", "does not run the shard under the job's FIPS_ENV"},
		{"no leg step", "make test-fips-leg", "make test", "0 steps running"},
		// #2314: one shard builds every package.
		{"build in every shard", "        if: ${{ matrix.leg == 'a' }}\n", "", "want ${{ matrix.leg == 'a' }}"},
		{"build in another shard", "matrix.leg == 'a'", "matrix.leg == 'rest'", "want ${{ matrix.leg == 'a' }}"},
		{"no build step", "go build ./...", "true", `0 steps running "$FIPS_ENV go build ./..."`},
		{"build twice", "      - name: Unit tests (FIPS 140-only)", "      - name: again\n        if: ${{ matrix.leg == 'a' }}\n        run: $FIPS_ENV go build ./...\n      - name: Unit tests (FIPS 140-only)", `2 steps running "$FIPS_ENV go build ./..."`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			body := strings.Replace(fipsJobFixture, c.old, c.new, 1)
			if body == fipsJobFixture {
				t.Fatalf("mutation %q did not apply", c.old)
			}
			p := fipsJobProblems([]byte(body), legs, modules, "a")
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, c.want) }) {
				t.Fatalf("want a problem containing %q, got %q", c.want, p)
			}
		})
	}
}
