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

// ci.yml runs the standalone integration suite on arm64 too (#2155): one job,
// integration-standalone-arm64, on GitHub's free hosted ubuntu-24.04-arm
// runner. It runs exactly when integration-standalone does (the same `if:`
// and needs), builds its own arm64 integration image (no IT_PREBUILT: the
// image integration-image makes is amd64), and is not a required check:
// CI Gate does not need it.

import (
	"slices"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// arm64Workflow is the part of ci.yml the arm64 job's placement reads.
type arm64Workflow struct {
	Jobs map[string]struct {
		RunsOn any    `yaml:"runs-on"`
		If     string `yaml:"if"`
		Needs  any    `yaml:"needs"`
		Steps  []struct {
			Name string `yaml:"name"`
			If   string `yaml:"if"`
			Run  string `yaml:"run"`
			Uses string `yaml:"uses"`
			With struct {
				Name string `yaml:"name"`
			} `yaml:"with"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// arm64JobProblems returns every way ci.yml misplaces the arm64 job.
func arm64JobProblems(body []byte) []string {
	var wf arm64Workflow
	if err := gocodecyaml.New[arm64Workflow]().Unmarshal(body, &wf); err != nil {
		return []string{"ci.yml: not parseable YAML: " + err.Error()}
	}
	var problems []string
	var onArm []string
	for name, job := range wf.Jobs {
		if label, _ := job.RunsOn.(string); label == arm64HostedRunner {
			onArm = append(onArm, name)
		}
	}
	if len(onArm) != 1 || onArm[0] != arm64IntegrationJob {
		problems = append(problems, "ci.yml jobs on "+arm64HostedRunner+": ["+strings.Join(onArm, ", ")+"], want exactly ["+arm64IntegrationJob+"] (#2155)")
	}
	job, ok := wf.Jobs[arm64IntegrationJob]
	if !ok {
		return append(problems, "ci.yml has no job "+arm64IntegrationJob+" (#2155)")
	}
	std, ok := wf.Jobs["integration-standalone"]
	if !ok {
		return append(problems, "ci.yml has no job integration-standalone")
	}
	if job.If != std.If {
		problems = append(problems, arm64IntegrationJob+"'s if: is "+job.If+", not integration-standalone's "+std.If)
	}
	armNeeds, stdNeeds := nodeStrings(job.Needs), nodeStrings(std.Needs)
	for _, n := range stdNeeds {
		if !slices.Contains(armNeeds, n) {
			problems = append(problems, arm64IntegrationJob+" does not need "+n+", which integration-standalone needs: it would not run exactly when that job does")
		}
	}
	for _, n := range armNeeds {
		if !slices.Contains(stdNeeds, n) {
			problems = append(problems, arm64IntegrationJob+" needs "+n+", which integration-standalone does not: it would not run exactly when that job does")
		}
	}
	runs := 0
	for _, s := range job.Steps {
		if strings.Contains(s.Run, "make integration-test-standalone") {
			runs++
			if strings.TrimSpace(s.If) != "" {
				problems = append(problems, arm64IntegrationJob+"'s step "+s.Name+" runs integration-test-standalone under if: "+s.If+": the suite step runs whenever the job does")
			}
			if strings.Contains(s.Run, "IT_PREBUILT") {
				problems = append(problems, arm64IntegrationJob+" runs integration-test-standalone with IT_PREBUILT: the prebuilt integration image is amd64; the job builds its own")
			}
		}
		if s.With.Name == "it-image" || strings.Contains(s.Run, "ci-image.sh load") || strings.Contains(s.Run, "it-image:") {
			problems = append(problems, arm64IntegrationJob+"'s step "+s.Name+" loads the amd64 integration image (artifact or LAN registry)")
		}
	}
	if runs != 1 {
		problems = append(problems, arm64IntegrationJob+" has no step running make integration-test-standalone")
	}
	if gate, ok := wf.Jobs["ci-gate"]; !ok {
		problems = append(problems, "ci.yml has no job ci-gate")
	} else if slices.Contains(nodeStrings(gate.Needs), arm64IntegrationJob) {
		problems = append(problems, "ci-gate needs "+arm64IntegrationJob+": the arm64 job is not a required check (#2155)")
	}
	return problems
}

// nodeStrings returns a needs: value, a job name or a list of them.
func nodeStrings(n any) []string {
	if s, ok := n.(string); ok {
		return []string{s}
	}
	list, _ := n.([]any)
	out := make([]string, 0, len(list))
	for _, c := range list {
		if s, ok := c.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func TestArm64IntegrationJob(t *testing.T) {
	for _, p := range arm64JobProblems(workflowFiles(t)[ciFile]) {
		t.Error(p)
	}
}

func TestArm64IntegrationJob_CanFail(t *testing.T) {
	body := string(workflowFiles(t)[ciFile])
	if p := arm64JobProblems([]byte(body)); len(p) != 0 {
		t.Fatalf("ci.yml itself reports %q", p)
	}
	const jobHead = "  " + arm64IntegrationJob + ":\n"
	cases := map[string]struct{ old, new string }{
		"prebuilt image":   {`make integration-test-standalone INT_PROJECT="$INT_PROJECT"` + "\n", `make integration-test-standalone INT_PROJECT="$INT_PROJECT" IT_PREBUILT=1` + "\n"},
		"another if":       {"    if: ${{ ((github.event_name != 'workflow_dispatch'", "    if: ${{ github.event_name == 'schedule' && ((github.event_name != 'workflow_dispatch'"},
		"a second arm job": {"  integration-standalone:\n    name: Integration (standalone stack)\n    runs-on: ubuntu-latest", "  integration-standalone:\n    name: Integration (standalone stack)\n    runs-on: ubuntu-24.04-arm"},
		"required":         {"    needs: [preflight, row, toolchain,", "    needs: [" + arm64IntegrationJob + ", preflight, row, toolchain,"},
		"suite disabled":   {"      - name: Integration tests (standalone stack, arm64)\n        run: |\n", "      - name: Integration tests (standalone stack, arm64)\n        if: ${{ false }}\n        run: |\n"},
		"no suite":         {"make integration-test-standalone INT_PROJECT=\"$INT_PROJECT\"\n", "make integration-test-cluster INT_PROJECT=\"$INT_PROJECT\"\n"},
		"job gone":         {jobHead, "  " + arm64IntegrationJob + "-old:\n"},
	}
	// The need cases edit the job's own needs line, found from its head
	// whatever the order of its entries.
	i := strings.Index(body, jobHead)
	if i < 0 {
		t.Fatalf("ci.yml has no %s", strings.TrimSpace(jobHead))
	}
	const needsKey = "    needs: ["
	n0 := strings.Index(body[i:], needsKey)
	if steps := strings.Index(body[i:], "\n    steps:\n"); n0 < 0 || steps < 0 || n0 > steps {
		t.Fatalf("%s has no needs: [...] line", arm64IntegrationJob)
	}
	n0 += i + len(needsKey)
	n1 := strings.Index(body[n0:], "]")
	if n1 < 0 {
		t.Fatalf("%s's needs line is not closed", arm64IntegrationJob)
	}
	n1 += n0
	needs := strings.Split(body[n0:n1], ",")
	for k := range needs {
		needs[k] = strings.TrimSpace(needs[k])
	}
	withNeeds := func(list []string) string { return body[:n0] + strings.Join(list, ", ") + body[n1:] }
	reordered := slices.Clone(needs)
	slices.Reverse(reordered)
	if len(needs) < 2 {
		t.Fatalf("%s needs %v; the fixture wants two or more", arm64IntegrationJob, needs)
	}
	if p := arm64JobProblems([]byte(withNeeds(reordered))); len(p) != 0 {
		t.Errorf("reordered needs %v report %q", reordered, p)
	}
	needCases := map[string]string{
		"an added need":  withNeeds(append(slices.Clone(needs), "toolchain")),
		"a dropped need": withNeeds(needs[1:]),
	}
	for name, mutated := range needCases {
		if mutated == body {
			t.Fatalf("%s: the fixture edit did not apply", name)
		}
		if len(arm64JobProblems([]byte(mutated))) == 0 {
			t.Errorf("%s: no problem reported", name)
		}
	}
	for name, c := range cases {
		mutated := strings.Replace(body, c.old, c.new, 1)
		if name == "another if" {
			// The edit must reach the arm64 job's if:, not integration-standalone's.
			mutated = body[:i] + strings.Replace(body[i:], c.old, c.new, 1)
		}
		if name == "prebuilt image" || name == "no suite" || name == "suite disabled" {
			mutated = body[:i] + strings.Replace(body[i:], c.old, c.new, 1)
		}
		if mutated == body {
			t.Fatalf("%s: the fixture edit did not apply", name)
		}
		if len(arm64JobProblems([]byte(mutated))) == 0 {
			t.Errorf("%s: no problem reported", name)
		}
	}
}
