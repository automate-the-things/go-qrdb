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
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// testTagsLegStep is the step of ci.yml's test-tags job that runs one leg.
const testTagsLegStep = "make -k test-tags TEST_TAGS_LEG='$TEST_TAGS_LEG'"

// testTagsLegsProblems checks ci.yml's test-tags job against the Makefile's
// legs: one literal `leg:` matrix naming every leg once, `fail-fast: false`,
// and exactly one step running the matrix's leg.
func testTagsLegsProblems(body []byte, legs []string) []string {
	var wf legWorkflow
	if err := yaml.Unmarshal(body, &wf); err != nil {
		return []string{"ci.yml: not parseable YAML: " + err.Error()}
	}
	const where = "ci.yml's test-tags"
	job, ok := wf.Jobs["test-tags"]
	if !ok {
		return []string{"ci.yml has no test-tags job"}
	}
	var problems []string
	if job.Strategy.FailFast == nil || *job.Strategy.FailFast {
		problems = append(problems, where+" lacks `fail-fast: false`: one failing leg would cancel the other")
	}
	problems = append(problems, legMatrixProblems(where, "print-test-tags-legs", job.Strategy.Matrix, legs)...)
	runs := 0
	for _, s := range job.Steps {
		if !strings.Contains(s.Run, "make -k test-tags") {
			continue
		}
		runs++
		if !strings.Contains(s.Run, testTagsLegStep) || s.Env["TEST_TAGS_LEG"] != legMatrixEnv {
			problems = append(problems, where+"'s step "+strconv.Quote(s.Name)+" does not run the matrix's leg; want env TEST_TAGS_LEG: "+
				legMatrixEnv+" passed as "+testTagsLegStep)
		}
	}
	if runs != 1 {
		problems = append(problems, where+" has "+strconv.Itoa(runs)+" steps running `make -k test-tags`; want exactly one")
	}
	return problems
}

// TestTestTagsLegs_MatchTheMakefile holds the split of `make test-tags` into
// CI legs: ci.yml's matrix runs exactly the Makefile's legs, and the legs
// together run every set of TEST_TAGS_SETS exactly once, so the split drops
// and repeats no tag set.
func TestTestTagsLegs_MatchTheMakefile(t *testing.T) {
	root := repoRoot(t)
	legs := strings.Fields(makeOutput(t, root, "print-test-tags-legs"))
	if len(legs) < 2 {
		t.Fatalf("`make -s print-test-tags-legs` printed %d legs, want at least 2", len(legs))
	}
	for _, p := range testTagsLegsProblems(workflowFiles(t)["ci.yml"], legs) {
		t.Error(p)
	}
	all := strings.Fields(makeOutput(t, root, "print-test-tags-sets"))
	var union []string
	for _, l := range legs {
		sets := strings.Fields(makeOutput(t, root, "print-test-tags-sets", "TEST_TAGS_LEG="+l))
		if len(sets) == 0 {
			t.Errorf("leg %s runs no tag set", l)
		}
		for _, s := range sets {
			if slices.Contains(union, s) {
				t.Errorf("tag set %s runs in more than one leg", s)
			}
			union = append(union, s)
		}
	}
	slices.Sort(all)
	slices.Sort(union)
	if !slices.Equal(all, union) {
		t.Errorf("the legs run the tag sets %v, want TEST_TAGS_SETS %v", union, all)
	}
}

// TestTestTagsLegs_CanFail proves the matrix check fails on a leg the
// Makefile lacks, a missing leg and a step that ignores the leg.
func TestTestTagsLegs_CanFail(t *testing.T) {
	fixture := func(matrix, run string) []byte {
		return []byte(`jobs:
  test-tags:
    strategy:
      fail-fast: false
      matrix:
        leg:
` + matrix + `    steps:
      - name: make test-tags
        env:
          TEST_TAGS_LEG: ${{ matrix.leg }}
        run: ` + run + "\n")
	}
	good := "scripts/in-toolchain-image.sh \"$TOOLCHAIN_IMAGE\" \"" + testTagsLegStep + "\""
	legs := []string{"1", "2"}
	if p := testTagsLegsProblems(fixture("          - \"1\"\n          - \"2\"\n", good), legs); len(p) != 0 {
		t.Fatalf("valid fixture: %v", p)
	}
	for name, body := range map[string][]byte{
		"extra leg":   fixture("          - \"1\"\n          - \"2\"\n          - \"3\"\n", good),
		"missing leg": fixture("          - \"1\"\n", good),
		"leg ignored": fixture("          - \"1\"\n          - \"2\"\n", "make -k test-tags"),
	} {
		if len(testTagsLegsProblems(body, legs)) == 0 {
			t.Errorf("%s: no problem reported", name)
		}
	}
}
