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

package buildgates

import (
	"os/exec"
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
	{"test-tags", "print-test-tags-legs", "print-test-tags-sets", "make -k test-tags", "TEST_TAGS_LEG"},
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
			var union []string
			for _, l := range legs {
				parts := strings.Fields(makeOutput(t, root, spec.partsTarget, spec.legVar+"="+l))
				if len(parts) == 0 {
					t.Errorf("leg %s runs nothing", l)
				}
				for _, p := range parts {
					if slices.Contains(union, p) {
						t.Errorf("%s runs in more than one leg", p)
					}
					union = append(union, p)
				}
			}
			slices.Sort(all)
			slices.Sort(union)
			if !slices.Equal(all, union) {
				t.Errorf("the legs run %v, want `make -s %s` %v", union, spec.partsTarget, all)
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

// TestTestTagsFullRungIsCoverage holds #2314's R-D3: test-tags runs no full-tag
// rung, because the coverage legs already run every TEST_TAGS_PKGS package under
// BUILD_TAGS with -race and no -run or -skip filter. Should a package leave its
// leg, or a leg gain a filter, the full rung must come back to TEST_TAGS_SETS.
func TestTestTagsFullRungIsCoverage(t *testing.T) {
	build := strings.Fields(makeStdout(t, exec.Command("make", "-s", "print-build-tags"), "GO_BUILD_TAGS="))
	if len(build) == 0 {
		t.Fatal("make print-build-tags printed no tags")
	}
	full := strings.Join(build, ",")
	if sets := strings.Fields(makeStdout(t, exec.Command("make", "-s", "print-test-tags-sets"))); slices.Contains(sets, full) {
		t.Errorf("TEST_TAGS_SETS runs the full set %s, which the coverage legs already run (#2314)", full)
	}

	list := exec.Command("go", append([]string{"list", "-tags", full},
		strings.Fields(makeStdout(t, exec.Command("make", "-s", "print-test-tags-pkgs")))...)...) // #nosec G204 -- go list over the Makefile's own package patterns
	pkgs := strings.Fields(makeStdout(t, list))
	if len(pkgs) == 0 {
		t.Fatal("TEST_TAGS_PKGS lists no package")
	}

	legOf := map[string]string{}
	for _, leg := range strings.Fields(makeStdout(t, exec.Command("make", "-s", "print-coverage-legs"))) {
		for _, p := range strings.Fields(makeStdout(t, exec.Command("make", "-s", "--no-print-directory", "print-coverage-leg-packages", "COVER_LEG="+leg))) {
			legOf[p] = leg
		}
	}
	subLeg := strings.TrimSpace(makeStdout(t, exec.Command("make", "-s", "print-cover-subprocess-leg")))
	sub := map[string]bool{}
	for _, p := range strings.Fields(makeStdout(t, exec.Command("./scripts/coverage-merge-subprocess.sh", "--list"))) {
		sub[p] = true
	}

	tagFlag := `-tags "` + strings.Join(build, " ") + `"`
	checked := map[string]bool{}
	for _, p := range pkgs {
		leg, ok := legOf[p]
		viaSub := !ok && sub[p]
		if viaSub {
			leg, ok = subLeg, true
		}
		if !ok {
			t.Errorf("%s is in TEST_TAGS_PKGS but in no coverage leg: test-tags needs its full-set rung back", p)
			continue
		}
		key := leg + "/" + strconv.FormatBool(viaSub)
		if checked[key] {
			continue
		}
		checked[key] = true
		if filter := strings.TrimSpace(makeStdout(t, exec.Command("make", "-s", "print-unit-leg-filter", "UNIT_LEG="+leg))); filter != "run=\nskip=" {
			t.Errorf("coverage leg %s (runs %s) filters its tests:\n%s", leg, p, filter)
		}
		dry := mustMake(t, exec.Command("make", "-n", "coverage-leg", "COVER_LEG="+leg))
		if viaSub {
			tagFlag := `COVERAGE_MERGE_TAGS="` + strings.Join(build, " ") + `"`
			if !strings.Contains(dry, tagFlag) {
				t.Errorf("coverage leg %s runs the subprocess packages without %s:\n%s", leg, tagFlag, dry)
			}
			continue
		}
		for _, want := range []string{tagFlag, "-race"} {
			if !strings.Contains(dry, want) {
				t.Errorf("coverage leg %s (runs %s) has no %s:\n%s", leg, p, want, dry)
			}
		}
	}
}
