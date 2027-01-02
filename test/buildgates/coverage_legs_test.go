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

// coverage_legs_test.go is the gate over the sharded unit suites (DS-7377).
//
// `make coverage` is one repo-wide gate, and on a 4-vCPU hosted runner its
// race suite outlasts a job's 6 hours. So ci.yml and release.yml measure it
// in matrix legs, one per name in the Makefile's COVER_LEGS, each
// `make coverage-leg COVER_LEG=<leg>` uploading its profile, and ONE merge
// job downloads every profile and runs `make coverage-merge`, the threshold
// and the baseline ratchet. The gate is whole only while the legs are exactly
// the Makefile's list, so this test fails when:
//
//   - a matrix is not the Makefile's list (`make -s print-coverage-legs`),
//     names a leg twice, or adds an axis;
//   - a matrix lets one leg's failure cancel the others;
//   - a leg's limit is not a literal number of minutes at most
//     jobMinutesCeiling, or its go test per-package budget is not that limit
//     less 5 minutes;
//   - a leg's step does not run the matrix's leg, or a coverage leg does not
//     upload its profile (and, in the toolchain image, copy it out);
//   - the merge job does not need the legs, download every profile or run
//     `make coverage-merge`.
package buildgates

import (
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const (
	coverLegFloor   = 5
	coverProfileArt = "coverage-leg-${{ matrix.leg }}"
	coverProfile    = "coverage/leg-${{ matrix.leg }}.out"
	legMatrixEnv    = "${{ matrix.leg }}"
	legBudgetMargin = 5
)

// legJob describes one sharded job a workflow must carry.
type legJob struct {
	workflow, job string
	// legsTarget is the make target that prints the Makefile's leg list.
	legsTarget string
	// target is the make invocation the leg's step runs, up to the leg.
	target string
	// legVar is the step env variable carrying the leg.
	legVar string
	// profile requires the coverage profile's upload; copyOut also requires
	// it to be copied out of the toolchain image's container.
	profile, copyOut bool
}

// mergeJob describes the coverage gate over a workflow's legs.
type mergeJob struct {
	workflow, job, legs string
}

var (
	legJobs = []legJob{
		{"ci.yml", "coverage", "print-coverage-legs", "coverage-leg COVER_LEG=", "COVER_LEG", true, true},
		{"release.yml", "coverage", "print-coverage-legs", "coverage-leg COVER_LEG=", "COVER_LEG", true, false},
	}
	mergeJobs = []mergeJob{
		{"ci.yml", "coverage-merge", "coverage"},
		{"release.yml", "coverage-merge", "coverage"},
	}
)

type legStep struct {
	Name string            `yaml:"name"`
	If   string            `yaml:"if"`
	Uses string            `yaml:"uses"`
	Run  string            `yaml:"run"`
	Env  map[string]string `yaml:"env"`
	With map[string]string `yaml:"with"`
}

type legWorkflow struct {
	Jobs map[string]struct {
		Needs    yaml.Node `yaml:"needs"`
		Timeout  string    `yaml:"timeout-minutes"`
		Strategy struct {
			FailFast *bool     `yaml:"fail-fast"`
			Matrix   yaml.Node `yaml:"matrix"`
		} `yaml:"strategy"`
		Steps []legStep `yaml:"steps"`
	} `yaml:"jobs"`
}

// parseLegWorkflow reads a workflow's jobs: their needs, limits, strategies
// and steps.
func parseLegWorkflow(body []byte) (legWorkflow, error) {
	var wf legWorkflow
	err := yaml.Unmarshal(body, &wf)
	return wf, err
}

// legJobProblems checks one sharded job in body against the Makefile's legs.
func legJobProblems(body []byte, spec legJob, legs []string) []string {
	wf, err := parseLegWorkflow(body)
	if err != nil {
		return []string{spec.workflow + ": not parseable YAML: " + err.Error()}
	}
	where := spec.workflow + "'s " + spec.job
	job, ok := wf.Jobs[spec.job]
	if !ok {
		return []string{spec.workflow + " has no " + spec.job + " job"}
	}
	var problems []string
	if job.Strategy.FailFast == nil || *job.Strategy.FailFast {
		problems = append(problems, where+" lacks `fail-fast: false`: one failing leg would cancel the others")
	}
	problems = append(problems, legMatrixProblems(where, spec.legsTarget, job.Strategy.Matrix, legs)...)
	minutes, err := strconv.Atoi(job.Timeout)
	if err != nil || minutes <= legBudgetMargin || minutes > jobMinutesCeiling {
		problems = append(problems, where+"'s timeout-minutes "+strconv.Quote(job.Timeout)+
			" is not a literal number of minutes over "+strconv.Itoa(legBudgetMargin)+" and at most "+strconv.Itoa(jobMinutesCeiling))
	}
	budget := "GOTEST_TIMEOUT=" + strconv.Itoa(minutes-legBudgetMargin) + "m"
	runs := 0
	for _, s := range job.Steps {
		if !strings.Contains(s.Run, spec.target) {
			continue
		}
		runs++
		if s.Env[spec.legVar] != legMatrixEnv || !strings.Contains(s.Run, "$"+spec.legVar) {
			problems = append(problems, where+"'s step "+strconv.Quote(s.Name)+" does not run the matrix's leg; want env "+
				spec.legVar+": "+legMatrixEnv+" passed as $"+spec.legVar)
		}
		if err == nil && !strings.Contains(s.Run, budget) {
			problems = append(problems, where+"'s step "+strconv.Quote(s.Name)+" does not set "+budget+
				", go test's per-package budget 5 minutes inside the leg's limit")
		}
		if spec.copyOut && s.Env["IN_IMAGE_COPY_OUT"] != coverProfile {
			problems = append(problems, where+"'s step "+strconv.Quote(s.Name)+" does not copy "+coverProfile+
				" out of the stage's container (IN_IMAGE_COPY_OUT)")
		}
	}
	if runs != 1 {
		problems = append(problems, where+" has "+strconv.Itoa(runs)+" steps running "+strconv.Quote(spec.target)+"; want exactly one")
	}
	if spec.profile && !slices.ContainsFunc(job.Steps, func(s legStep) bool {
		return strings.HasPrefix(s.Uses, "actions/upload-artifact@") && s.With["name"] == coverProfileArt &&
			s.With["path"] == coverProfile && s.With["if-no-files-found"] == "error"
	}) {
		problems = append(problems, where+" does not upload "+coverProfile+" as "+coverProfileArt+
			" with if-no-files-found: error; the merge job would gate on a missing leg")
	}
	return problems
}

// legMatrixProblems checks the matrix is one literal `leg:` list naming every
// Makefile leg once.
func legMatrixProblems(where, legsTarget string, m yaml.Node, legs []string) []string {
	if m.Kind != yaml.MappingNode || len(m.Content) != 2 || m.Content[0].Value != "leg" || m.Content[1].Kind != yaml.SequenceNode {
		return []string{where + "'s matrix is not one literal `leg:` list: any other axis multiplies or edits the legs"}
	}
	var problems, got []string
	for _, e := range m.Content[1].Content {
		switch {
		case slices.Contains(got, e.Value):
			problems = append(problems, where+"'s matrix names leg "+strconv.Quote(e.Value)+" twice")
		case !slices.Contains(legs, e.Value):
			problems = append(problems, where+"'s matrix names leg "+strconv.Quote(e.Value)+
				", which `make -s "+legsTarget+"` does not print; fix: delete it from the matrix")
		}
		got = append(got, e.Value)
	}
	for _, l := range legs {
		if !slices.Contains(got, l) {
			problems = append(problems, where+"'s matrix runs no leg "+strconv.Quote(l)+
				", which `make -s "+legsTarget+"` prints; fix: add it to the matrix")
		}
	}
	return problems
}

// mergeJobProblems checks the coverage gate over the legs.
func mergeJobProblems(body []byte, spec mergeJob) []string {
	wf, err := parseLegWorkflow(body)
	if err != nil {
		return []string{spec.workflow + ": not parseable YAML: " + err.Error()}
	}
	where := spec.workflow + "'s " + spec.job
	job, ok := wf.Jobs[spec.job]
	if !ok {
		return []string{spec.workflow + " has no " + spec.job + " job, the one coverage gate over the legs"}
	}
	var problems []string
	if !slices.Contains(needsList(job.Needs), spec.legs) {
		problems = append(problems, where+" does not need "+spec.legs+": it would gate before the legs finish")
	}
	if !slices.ContainsFunc(job.Steps, func(s legStep) bool {
		return strings.HasPrefix(s.Uses, "actions/download-artifact@") && s.With["pattern"] == "coverage-leg-*" &&
			s.With["merge-multiple"] == "true" && s.With["path"] == "coverage"
	}) {
		problems = append(problems, where+" does not download every coverage-leg-* profile into coverage/")
	}
	if !slices.ContainsFunc(job.Steps, func(s legStep) bool { return strings.Contains(s.Run, "make coverage-merge") }) {
		problems = append(problems, where+" does not run `make coverage-merge`, the threshold and the baseline")
	}
	return problems
}

func TestCoverageLegs_MatchTheMakefile(t *testing.T) {
	root := repoRoot(t)
	files := workflowFiles(t)
	for _, spec := range legJobs {
		legs := strings.Fields(makeOutput(t, root, spec.legsTarget))
		if len(legs) < coverLegFloor {
			t.Fatalf("`make -s %s` printed %d legs, under the floor of %d", spec.legsTarget, len(legs), coverLegFloor)
		}
		for _, p := range legJobProblems(files[spec.workflow], spec, legs) {
			t.Error(p)
		}
	}
	for _, spec := range mergeJobs {
		for _, p := range mergeJobProblems(files[spec.workflow], spec) {
			t.Error(p)
		}
	}
}

const legFixture = `jobs:
  coverage:
    timeout-minutes: 180
    strategy:
      fail-fast: false
      matrix:
        leg: [a, b]
    steps:
      - name: leg
        env:
          COVER_LEG: ${{ matrix.leg }}
          IN_IMAGE_COPY_OUT: coverage/leg-${{ matrix.leg }}.out
        run: make coverage-leg COVER_LEG='$COVER_LEG' GOTEST_TIMEOUT=175m
      - uses: actions/upload-artifact@0000000000000000000000000000000000000000 # v6
        with:
          name: coverage-leg-${{ matrix.leg }}
          path: coverage/leg-${{ matrix.leg }}.out
          if-no-files-found: error
  coverage-merge:
    needs: [preflight, coverage]
    steps:
      - uses: actions/download-artifact@0000000000000000000000000000000000000000 # v7
        with:
          pattern: coverage-leg-*
          merge-multiple: true
          path: coverage
      - run: make coverage-merge
`

var fixtureLegSpec = legJob{"ci.yml", "coverage", "print-coverage-legs", "coverage-leg COVER_LEG=", "COVER_LEG", true, true}

func TestCoverageLegs_FixtureIsValid(t *testing.T) {
	if p := legJobProblems([]byte(legFixture), fixtureLegSpec, []string{"a", "b"}); len(p) != 0 {
		t.Fatalf("the fixture's legs must pass: %v", p)
	}
	if p := mergeJobProblems([]byte(legFixture), mergeJob{"ci.yml", "coverage-merge", "coverage"}); len(p) != 0 {
		t.Fatalf("the fixture's merge must pass: %v", p)
	}
}

// TestCoverageLegs_CanFail mutates the fixture once per rule.
func TestCoverageLegs_CanFail(t *testing.T) {
	cases := map[string]struct{ old, new, want string }{
		"a missing leg":              {"leg: [a, b]", "leg: [a]", "runs no leg \"b\""},
		"an unknown leg":             {"leg: [a, b]", "leg: [a, b, c]", "does not print"},
		"a leg twice":                {"leg: [a, b]", "leg: [a, b, a]", "twice"},
		"a second axis":              {"leg: [a, b]", "leg: [a, b]\n        go: [x]", "not one literal `leg:` list"},
		"fail-fast":                  {"fail-fast: false", "fail-fast: true", "fail-fast: false"},
		"a limit over the ceiling":   {"timeout-minutes: 180", "timeout-minutes: 360", "at most 350"},
		"a budget past the limit":    {"GOTEST_TIMEOUT=175m", "GOTEST_TIMEOUT=180m", "GOTEST_TIMEOUT=175m"},
		"a step on a fixed leg":      {"COVER_LEG: ${{ matrix.leg }}", "COVER_LEG: a", "does not run the matrix's leg"},
		"no copy-out":                {"          IN_IMAGE_COPY_OUT: coverage/leg-${{ matrix.leg }}.out\n", "", "IN_IMAGE_COPY_OUT"},
		"an optional upload":         {"if-no-files-found: error", "if-no-files-found: warn", "does not upload"},
		"two leg steps":              {"      - uses: actions/upload-artifact", "      - run: make coverage-leg COVER_LEG=x\n      - uses: actions/upload-artifact", "want exactly one"},
		"merge without the legs":     {"needs: [preflight, coverage]", "needs: [preflight]", "does not need coverage"},
		"merge without the profiles": {"pattern: coverage-leg-*", "pattern: coverage-leg-a", "does not download"},
		"merge without the gate":     {"run: make coverage-merge", "run: make coverage", "does not run `make coverage-merge`"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(legFixture, c.old) {
				t.Fatalf("the fixture lacks %q", c.old)
			}
			body := []byte(strings.Replace(legFixture, c.old, c.new, 1))
			problems := append(legJobProblems(body, fixtureLegSpec, []string{"a", "b"}),
				mergeJobProblems(body, mergeJob{"ci.yml", "coverage-merge", "coverage"})...)
			if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, c.want) }) {
				t.Fatalf("want a problem containing %q, got %v", c.want, problems)
			}
		})
	}
}

// coverLegPartitionProblems checks that the coverage legs measure every
// package of the suite once (#2420): legPkgs[l] is what leg l measures, the
// subprocess leg's share with the packages coverage-merge-subprocess.sh
// covers, and split names the legs that run their package under a test-name
// filter (UNIT_RUN_<leg> or UNIT_SKIP_<leg>). A package only split legs share is measured once
// (fips_split_test.go proves those legs select each of its tests once); any
// other package in two legs is measured twice, and one in no leg not at all.
func coverLegPartitionProblems(suite, legs []string, legPkgs map[string][]string, split map[string]bool) []string {
	var problems []string
	owners := map[string][]string{}
	for _, l := range legs {
		if len(legPkgs[l]) == 0 {
			problems = append(problems, "coverage leg "+l+" measures no package")
		}
		for _, p := range legPkgs[l] {
			if !slices.Contains(suite, p) {
				problems = append(problems, "coverage leg "+l+" measures "+p+", which is not in the coverage suite")
			}
			owners[p] = append(owners[p], l)
		}
	}
	for _, p := range suite {
		ls := owners[p]
		switch {
		case len(ls) == 0:
			problems = append(problems, p+" is in no coverage leg; fix: name it in a UNIT_LEG_<leg> or leave it to rest")
		case len(ls) > 1 && slices.ContainsFunc(ls, func(l string) bool { return !split[l] }):
			problems = append(problems, p+" is in more than one coverage leg ("+strings.Join(ls, " ")+
				"), not all of them split by test name; fix: name it in one leg")
		}
	}
	return problems
}

// coverSuite is every package the coverage legs measure together: the root
// module's COVER_ROOT_PKGS and the SDK module's packages under BUILD_TAGS,
// less the generated proto and example packages coverage leaves out.
func coverSuite(t *testing.T, root string) []string {
	t.Helper()
	tags := makeOutput(t, root, "print-build-tags")
	pkgs := append(goList(t, root, tags, strings.Fields(makeOutput(t, root, "print-cover-root-pkgs"))...),
		goList(t, filepath.Join(root, fipsSDKDir), tags, "./...")...)
	return slices.DeleteFunc(pkgs, func(p string) bool {
		return strings.Contains(p, "/proto/") || strings.Contains(p, "/sdk/go/examples/")
	})
}

// TestCoverageLegs_PartitionThePackages holds the Makefile's coverage legs to
// the suite: every package is in exactly one leg (or in split legs alone), so
// moving a package to a leg of its own (powerloss, #2420) neither drops nor
// repeats one.
func TestCoverageLegs_PartitionThePackages(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	legs := strings.Fields(makeOutput(t, root, "print-coverage-legs"))
	if len(legs) < coverLegFloor {
		t.Fatalf("`make -s print-coverage-legs` printed %d legs, under the floor of %d", len(legs), coverLegFloor)
	}
	subLeg := makeOutput(t, root, "print-cover-subprocess-leg")
	if !slices.Contains(legs, subLeg) {
		t.Fatalf("COVER_SUBPROCESS_LEG %q is not one of the coverage legs %v", subLeg, legs)
	}
	cmd := exec.Command("./scripts/coverage-merge-subprocess.sh", "--list")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("coverage-merge-subprocess.sh --list: %v", err)
	}
	legPkgs := map[string][]string{subLeg: strings.Fields(string(out))}
	split := map[string]bool{}
	for _, l := range legs {
		legPkgs[l] = append(legPkgs[l], strings.Fields(makeOutput(t, root, "print-coverage-leg-packages", "COVER_LEG="+l, "GO_TEST_PKGS="))...)
		split[l] = unitLegFilter(t, root, l).split()
	}
	for _, p := range coverLegPartitionProblems(coverSuite(t, root), legs, legPkgs, split) {
		t.Error(p)
	}
}

// TestCoverLegPartitionProblems_CanFail proves the partition check fails on a
// package in no leg, a package in two legs, a package a split and an unsplit
// leg share, a leg that measures nothing and a package outside the suite.
func TestCoverLegPartitionProblems_CanFail(t *testing.T) {
	suite := []string{"p/a", "p/b", "p/c", "p/d"}
	legs := []string{"x", "y", "split-1", "split-2"}
	split := map[string]bool{"split-1": true, "split-2": true}
	valid := func() map[string][]string {
		return map[string][]string{"x": {"p/a", "p/b"}, "y": {"p/c"}, "split-1": {"p/d"}, "split-2": {"p/d"}}
	}
	if p := coverLegPartitionProblems(suite, legs, valid(), split); len(p) != 0 {
		t.Fatalf("valid partition: %v", p)
	}
	cases := map[string]struct {
		edit func(m map[string][]string)
		want string
	}{
		"a package in no leg":            {func(m map[string][]string) { m["x"] = []string{"p/a"} }, "p/b is in no coverage leg"},
		"a package in two legs":          {func(m map[string][]string) { m["y"] = []string{"p/b", "p/c"} }, "p/b is in more than one coverage leg"},
		"a split package in a whole leg": {func(m map[string][]string) { m["y"] = []string{"p/c", "p/d"} }, "p/d is in more than one coverage leg"},
		"a leg that measures nothing":    {func(m map[string][]string) { m["y"] = nil; m["x"] = []string{"p/a", "p/b", "p/c"} }, "coverage leg y measures no package"},
		"a package outside the suite":    {func(m map[string][]string) { m["y"] = []string{"p/c", "p/e"} }, "p/e, which is not in the coverage suite"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			m := valid()
			c.edit(m)
			p := coverLegPartitionProblems(suite, legs, m, split)
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, c.want) }) {
				t.Fatalf("want a problem containing %q, got %v", c.want, p)
			}
		})
	}
}
