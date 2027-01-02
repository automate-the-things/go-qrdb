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
	"slices"
	"strconv"
	"strings"
	"testing"
)

// makeLegsJob describes a ci.yml job that runs one make target in the
// Makefile's legs, one matrix job per leg.
type makeLegsJob struct {
	// job is the ci.yml job.
	job string
	// legsTarget prints the Makefile's legs; partsTarget prints what the
	// target runs, or what one leg runs when legVar is set.
	legsTarget, partsTarget string
	// target is the make invocation the leg's step runs, up to the leg.
	target string
	// legVar is the make variable, and the step env variable, naming the leg.
	legVar string
}

// stepText is the text the job's one step runs: the target, then the leg.
func (j makeLegsJob) stepText() string {
	return j.target + " " + j.legVar + "='$" + j.legVar + "'"
}

var makeLegsJobs = []makeLegsJob{
	{"test-tags", "print-test-tags-legs", "print-test-tags-parts", "make -k test-tags", "TEST_TAGS_LEG"},
	{"lint-gates", "print-lint-gates-legs", "print-lint-gates", "make lint-gates", "LINT_GATES_LEG"},
}

// makeLegsProblems checks ci.yml's spec.job against the Makefile's legs: one
// literal `leg:` matrix naming every leg once, `fail-fast: false`, and
// exactly one step running spec.target, for the matrix's leg.
func makeLegsProblems(body []byte, spec makeLegsJob, legs []string) []string {
	wf, err := parseLegWorkflow(body)
	if err != nil {
		return []string{"ci.yml: not parseable YAML: " + err.Error()}
	}
	where := "ci.yml's " + spec.job
	job, ok := wf.Jobs[spec.job]
	if !ok {
		return []string{"ci.yml has no " + spec.job + " job"}
	}
	var problems []string
	if job.Strategy.FailFast == nil || *job.Strategy.FailFast {
		problems = append(problems, where+" lacks `fail-fast: false`: one failing leg would cancel the others")
	}
	problems = append(problems, legMatrixProblems(where, spec.legsTarget, job.Strategy.Matrix, legs)...)
	runs := 0
	for _, s := range job.Steps {
		if !strings.Contains(s.Run, spec.target) {
			continue
		}
		runs++
		if !strings.Contains(s.Run, spec.stepText()) || s.Env[spec.legVar] != legMatrixEnv {
			problems = append(problems, where+"'s step "+strconv.Quote(s.Name)+" does not run the matrix's leg; want env "+
				spec.legVar+": "+legMatrixEnv+" passed as "+spec.stepText())
		}
	}
	if runs != 1 {
		problems = append(problems, where+" has "+strconv.Itoa(runs)+" steps running `"+spec.target+"`; want exactly one")
	}
	return problems
}

// TestMakeLegs_MatchTheMakefile holds each split of a make target into CI
// legs: ci.yml's matrix runs exactly the Makefile's legs, and the legs
// together run everything the target runs unsplit, each part in exactly one
// leg, so the split drops and repeats nothing.
func TestMakeLegs_MatchTheMakefile(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	body := workflowFiles(t)["ci.yml"]
	for _, spec := range makeLegsJobs {
		t.Run(spec.job, func(t *testing.T) {
			legs := strings.Fields(makeOutput(t, root, spec.legsTarget))
			if len(legs) < 2 {
				t.Fatalf("`make -s %s` printed %d legs, want at least 2", spec.legsTarget, len(legs))
			}
			for _, p := range makeLegsProblems(body, spec, legs) {
				t.Error(p)
			}
			// The leg variable is cleared on the command line: inside a CI leg
			// the environment names that job's own leg.
			all := strings.Fields(makeOutput(t, root, spec.partsTarget, spec.legVar+"="))
			legParts := make([][]string, len(legs))
			for i, l := range legs {
				legParts[i] = strings.Fields(makeOutput(t, root, spec.partsTarget, spec.legVar+"="+l))
			}
			for _, p := range legPartsProblems(spec.partsTarget, all, legs, legParts) {
				t.Error(p)
			}
		})
	}
}

// legPartsProblems checks a split of a make target into legs: legParts[i] is
// what leg legs[i] runs. Every leg runs something, no part runs in two legs,
// and the legs together run all, what the target runs unsplit.
func legPartsProblems(partsTarget string, all, legs []string, legParts [][]string) []string {
	var problems, union []string
	for i, l := range legs {
		if len(legParts[i]) == 0 {
			problems = append(problems, "leg "+l+" runs nothing")
		}
		for _, p := range legParts[i] {
			if slices.Contains(union, p) {
				problems = append(problems, p+" runs in more than one leg")
			}
			union = append(union, p)
		}
	}
	for _, p := range all {
		if !slices.Contains(union, p) {
			problems = append(problems, p+" runs in no leg; fix: add it to one leg")
		}
	}
	for _, p := range union {
		if !slices.Contains(all, p) {
			problems = append(problems, p+" runs in a leg, but `make -s "+partsTarget+"` does not print it")
		}
	}
	return problems
}

// TestLegPartsProblems_CanFail proves the split check fails on a part in no
// leg, a part in two legs, a leg that runs nothing and a part the unsplit
// target does not run.
func TestLegPartsProblems_CanFail(t *testing.T) {
	all := []string{"a", "b", "c"}
	legs := []string{"1", "2"}
	if p := legPartsProblems("print-x", all, legs, [][]string{{"a", "b"}, {"c"}}); len(p) != 0 {
		t.Fatalf("valid split: %v", p)
	}
	for name, c := range map[string]struct {
		parts [][]string
		want  string
	}{
		"a part in no leg":         {[][]string{{"a"}, {"c"}}, "b runs in no leg"},
		"a part in two legs":       {[][]string{{"a", "b"}, {"b", "c"}}, "b runs in more than one leg"},
		"a leg that runs nothing":  {[][]string{{"a", "b", "c"}, {}}, "leg 2 runs nothing"},
		"a part not in the target": {[][]string{{"a", "b"}, {"c", "d"}}, "d runs in a leg"},
	} {
		t.Run(name, func(t *testing.T) {
			p := legPartsProblems("print-x", all, legs, c.parts)
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, c.want) }) {
				t.Fatalf("want a problem containing %q, got %v", c.want, p)
			}
		})
	}
}

// TestMakeLegs_CanFail proves the matrix check fails on a leg the Makefile
// lacks, a missing leg and a step that ignores the leg.
func TestMakeLegs_CanFail(t *testing.T) {
	for _, spec := range makeLegsJobs {
		t.Run(spec.job, func(t *testing.T) {
			fixture := func(matrix, run string) []byte {
				return []byte("jobs:\n  " + spec.job + ":\n    strategy:\n      fail-fast: false\n      matrix:\n        leg:\n" +
					matrix + "    steps:\n      - name: the leg\n        env:\n          " + spec.legVar +
					": ${{ matrix.leg }}\n        run: " + run + "\n")
			}
			good := "scripts/in-toolchain-image.sh \"$TOOLCHAIN_IMAGE\" \"" + spec.stepText() + "\""
			legs := []string{"1", "2"}
			if p := makeLegsProblems(fixture("          - \"1\"\n          - \"2\"\n", good), spec, legs); len(p) != 0 {
				t.Fatalf("valid fixture: %v", p)
			}
			for name, body := range map[string][]byte{
				"extra leg":   fixture("          - \"1\"\n          - \"2\"\n          - \"3\"\n", good),
				"missing leg": fixture("          - \"1\"\n", good),
				"leg ignored": fixture("          - \"1\"\n          - \"2\"\n", spec.target),
			} {
				if len(makeLegsProblems(body, spec, legs)) == 0 {
					t.Errorf("%s: no problem reported", name)
				}
			}
		})
	}
}

// fullRung is what print-test-tags-full reports, and what the coverage legs
// it names run: test-tags runs the full rung, set, over pkgs alone, so every
// other package of all must be run under set by one of legs.
type fullRung struct {
	set       string
	pkgs      []string
	legs      []string
	all       []string
	buildTags string
	// narrowed is go list of pkgs, listed of all, under set.
	narrowed, listed []string
	// legPkgs and legFilter are each leg's print-coverage-leg-packages and
	// print-unit-leg-filter output.
	legPkgs   map[string][]string
	legFilter map[string]string
}

// unfilteredLeg is print-unit-leg-filter's output for a leg that runs every test.
const unfilteredLeg = "run=\nskip="

// fullRungProblems holds R-D3 of #2314: the full rung left test-tags only for
// the packages the coverage legs already test under that exact set, with
// every test (no -run or -skip filter); coverage-leg runs go test -race.
func fullRungProblems(r fullRung) []string {
	var problems []string
	if want := strings.Join(strings.Fields(r.buildTags), ","); r.set != want {
		problems = append(problems, "the full rung is "+strconv.Quote(r.set)+", but the coverage legs run under BUILD_TAGS "+strconv.Quote(want))
	}
	if len(r.pkgs) == 0 || len(r.narrowed) == 0 {
		problems = append(problems, "test-tags runs the full rung over no package")
	}
	if len(r.legs) == 0 {
		problems = append(problems, "no coverage leg is named to run the full rung")
	}
	for _, l := range r.legs {
		if f := r.legFilter[l]; f != unfilteredLeg {
			problems = append(problems, "coverage leg "+l+" filters its tests ("+strings.ReplaceAll(f, "\n", " ")+"): it does not run the full rung's tests")
		}
	}
	for _, pkg := range r.listed {
		if slices.Contains(r.narrowed, pkg) {
			continue
		}
		covered := false
		for _, l := range r.legs {
			covered = covered || slices.Contains(r.legPkgs[l], pkg)
		}
		if !covered {
			problems = append(problems, pkg+" left the full rung, but no coverage leg of "+strings.Join(r.legs, " ")+" runs it: add it to TEST_TAGS_FULL_PKGS")
		}
	}
	return problems
}

// parseTestTagsFull reads print-test-tags-full's "key words..." lines.
func parseTestTagsFull(out string) map[string][]string {
	keys := map[string][]string{}
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		if len(f) > 0 {
			keys[f[0]] = f[1:]
		}
	}
	return keys
}

// TestTestTagsFullRung checks the Makefile: every TEST_TAGS_PKGS package the
// full rung no longer runs in test-tags is run under that set by a coverage leg.
func TestTestTagsFullRung(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	keys := parseTestTagsFull(makeOutput(t, root, "print-test-tags-full"))
	r := fullRung{
		set:       strings.Join(keys["set"], " "),
		pkgs:      keys["pkgs"],
		legs:      keys["legs"],
		all:       keys["all"],
		buildTags: makeOutput(t, root, "print-build-tags"),
		legPkgs:   map[string][]string{},
		legFilter: map[string]string{},
	}
	var err error
	if r.narrowed, err = listPackages(root, r.set, r.pkgs...); err != nil {
		t.Fatal(err)
	}
	if r.listed, err = listPackages(root, r.set, r.all...); err != nil {
		t.Fatal(err)
	}
	for _, l := range r.legs {
		r.legPkgs[l] = strings.Fields(makeOutput(t, root, "print-coverage-leg-packages", "COVER_LEG="+l, "GO_TEST_PKGS="))
		r.legFilter[l] = makeOutput(t, root, "print-unit-leg-filter", "UNIT_LEG="+l)
	}
	for _, p := range fullRungProblems(r) {
		t.Error(p)
	}
}

// TestTestTags_UsesTheMakefileTimeout checks that every go test command of
// test-tags names a -timeout: without one a slow runner fails at go's 10m default.
func TestTestTags_UsesTheMakefileTimeout(t *testing.T) {
	const timeout = "17m"
	// A calling make hands its command-line variables on in MAKEFLAGS: the
	// FIPS job's GOTEST would replace the one the upgrade probe runs with.
	t.Setenv("MAKEFLAGS", "")
	out := makeOutput(t, repoRoot(t), "-n", "test-tags", "GOTEST_TIMEOUT="+timeout)
	commands := 0
	for _, line := range strings.Split(out, "\n") {
		if !strings.HasPrefix(line, "GOTEST=") && !strings.HasPrefix(line, "go test ") {
			continue
		}
		commands++
		if !strings.Contains(line, " -timeout="+timeout) {
			t.Errorf("a test-tags command does not use GOTEST_TIMEOUT: %s", line)
		}
	}
	if commands != 3 {
		t.Errorf("test-tags runs %d go test commands, want 3: the tag sets, codec_cbor and the upgrade probe\n%s", commands, out)
	}
}

// TestTestTagsFullRungByPosition holds the position test-tags.sh narrows to the
// full rung: the set at TEST_TAGS_FULL_AT, in every set and in leg
// TEST_TAGS_FULL_LEG's sets, is the full rung (the coverage legs' tags), so the
// position names it and a reduced rung equal to it in tag string is not picked.
func TestTestTagsFullRungByPosition(t *testing.T) {
	root := repoRoot(t)
	keys := parseTestTagsFull(makeOutput(t, root, "print-test-tags-full"))
	set := strings.Join(keys["set"], " ")
	if len(keys["at"]) != 1 || len(keys["leg"]) != 1 {
		t.Fatalf("print-test-tags-full: at %v leg %v, want one word each", keys["at"], keys["leg"])
	}
	at, err := strconv.Atoi(keys["at"][0])
	if err != nil || at < 1 {
		t.Fatalf("TEST_TAGS_FULL_AT %q is not a position", keys["at"][0])
	}
	for _, leg := range []string{"", keys["leg"][0]} {
		sets := strings.Fields(makeOutput(t, root, "print-test-tags-sets", "TEST_TAGS_LEG="+leg))
		if len(sets) < at || sets[at-1] != set {
			t.Errorf("TEST_TAGS_LEG=%q: set %d of %v is not the full rung %q", leg, at, sets, set)
		}
	}
}

// TestTestTagsNarrowsOffPullRequestOnly holds ci.yml to narrowing the full
// rung, if at all, only off pull_request: on a pull request a coverage leg can
// run scoped (`make test` on its selection), so nothing else runs the full rung
// over the packages narrowing drops. ci.yml that never sets TEST_TAGS_NARROW
// leaves narrowing off everywhere.
func TestTestTagsNarrowsOffPullRequestOnly(t *testing.T) {
	body := string(workflowFiles(t)["ci.yml"])
	const conditional = "TEST_TAGS_NARROW: ${{ github.event_name != 'pull_request' && '1' || '0' }}"
	n := strings.Count(body, "TEST_TAGS_NARROW")
	if n == 0 {
		return // narrowing off: every run keeps the full rung over every package
	}
	if strings.Count(body, conditional) != 1 || n != 2 ||
		!strings.Contains(body, "make -k test-tags TEST_TAGS_LEG='$TEST_TAGS_LEG' TEST_TAGS_NARROW='$TEST_TAGS_NARROW'") {
		t.Errorf("ci.yml sets TEST_TAGS_NARROW other than as the test-tags step's %q, passed to make", conditional)
	}
}

// TestFullRungProblemsFixtures proves each fullRungProblems check fails.
func TestFullRungProblemsFixtures(t *testing.T) {
	good := func() fullRung {
		return fullRung{
			set: "a,b", pkgs: []string{"./d/..."}, legs: []string{"auth", "service"},
			all: []string{"./d/...", "./c/...", "./s"}, buildTags: "a b",
			narrowed: []string{"m/d"}, listed: []string{"m/d", "m/c", "m/s"},
			legPkgs:   map[string][]string{"auth": {"m/c"}, "service": {"m/s", "m/x"}},
			legFilter: map[string]string{"auth": unfilteredLeg, "service": unfilteredLeg},
		}
	}
	if p := fullRungProblems(good()); len(p) != 0 {
		t.Fatalf("the good fixture fails: %v", p)
	}
	cases := map[string]struct {
		edit func(*fullRung)
		want string
	}{
		"set differs from BUILD_TAGS": {func(r *fullRung) { r.buildTags = "a b qrdb_fts" }, "coverage legs run under BUILD_TAGS"},
		"package covered by no leg":   {func(r *fullRung) { r.legPkgs["auth"] = nil }, "m/c left the full rung"},
		"leg filters its tests":       {func(r *fullRung) { r.legFilter["service"] = "run=^TestX\nskip=" }, "coverage leg service filters"},
		"no narrowed package":         {func(r *fullRung) { r.narrowed = nil }, "over no package"},
		"no leg named":                {func(r *fullRung) { r.legs = nil }, "no coverage leg is named"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := good()
			c.edit(&r)
			p := fullRungProblems(r)
			if !strings.Contains(strings.Join(p, "\n"), c.want) {
				t.Errorf("problems %v, want one containing %q", p, c.want)
			}
		})
	}
}
