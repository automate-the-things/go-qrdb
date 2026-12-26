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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// arm64Workflow is the part of ci.yml the arm64 job's placement reads.
type arm64Workflow struct {
	Env  map[string]any `yaml:"env"`
	Jobs map[string]struct {
		RunsOn any            `yaml:"runs-on"`
		If     string         `yaml:"if"`
		Needs  any            `yaml:"needs"`
		Env    map[string]any `yaml:"env"`
		Steps  []struct {
			Name string         `yaml:"name"`
			If   string         `yaml:"if"`
			Run  string         `yaml:"run"`
			Uses string         `yaml:"uses"`
			Env  map[string]any `yaml:"env"`
			With struct {
				Name string `yaml:"name"`
			} `yaml:"with"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// arm64PrebuiltKeys are the variables that put integration-image on its
// prebuilt path (it-image-step): IT_PREBUILT=1, or an IT_IMAGE that is a
// sha256: image ID or an @sha256: reference, which skips docker-build-it
// whatever IT_PREBUILT says. The arm64 job sets neither, anywhere its suite
// step reads them: the prebuilt integration image is amd64.
var arm64PrebuiltKeys = []struct {
	name  string
	inRun *regexp.Regexp
	why   string
}{
	{"IT_PREBUILT", regexp.MustCompile(`IT_PREBUILT`), "the prebuilt integration image is amd64; the job builds its own"},
	{"IT_IMAGE", regexp.MustCompile(`(^|[^A-Za-z0-9_])IT_IMAGE\b`), "an IT_IMAGE override (a sha256: ID or @sha256: reference) takes integration-image's prebuilt path, the amd64 image; the job builds its own"},
}

// arm64SuiteCall is the command the arm64 job's suite step runs.
const arm64SuiteCall = "make integration-test-standalone"

// runsSuite reports whether a step's run script calls the suite on a line
// the shell runs: a commented-out call does not count.
func runsSuite(run string) bool {
	for _, l := range strings.Split(run, "\n") {
		l = strings.TrimSpace(l)
		if i := strings.Index(l, "#"); i >= 0 && (i == 0 || l[i-1] == ' ' || l[i-1] == '\t') {
			l = l[:i]
		}
		if strings.Contains(l, arm64SuiteCall) {
			return true
		}
	}
	return false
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
	for _, k := range arm64PrebuiltKeys {
		if _, ok := wf.Env[k.name]; ok {
			problems = append(problems, "ci.yml sets "+k.name+" in the workflow env: "+arm64IntegrationJob+" "+k.why)
		}
		if _, ok := job.Env[k.name]; ok {
			problems = append(problems, arm64IntegrationJob+" sets "+k.name+" in its env: "+k.why)
		}
	}
	runs := 0
	for _, s := range job.Steps {
		if runsSuite(s.Run) {
			runs++
			if strings.TrimSpace(s.If) != "" {
				problems = append(problems, arm64IntegrationJob+"'s step "+s.Name+" runs integration-test-standalone under if: "+s.If+": the suite step runs whenever the job does")
			}
			for _, k := range arm64PrebuiltKeys {
				if k.inRun.MatchString(s.Run) {
					problems = append(problems, arm64IntegrationJob+" runs integration-test-standalone with "+k.name+": "+k.why)
				}
				if _, ok := s.Env[k.name]; ok {
					problems = append(problems, arm64IntegrationJob+"'s step "+s.Name+" sets "+k.name+" in its env: "+k.why)
				}
			}
		}
		if s.With.Name == "it-image" || strings.Contains(s.Run, "ci-image.sh load") || strings.Contains(s.Run, "it-image:") {
			problems = append(problems, arm64IntegrationJob+"'s step "+s.Name+" loads the amd64 integration image (artifact or LAN registry)")
		}
	}
	if runs != 1 {
		problems = append(problems, arm64IntegrationJob+" has "+strconv.Itoa(runs)+" steps running "+arm64SuiteCall+" on a line the shell runs, want 1")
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
		"a second arm job": {"  integration-standalone:\n    name: Integration (standalone stack)\n    runs-on: ${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}", "  integration-standalone:\n    name: Integration (standalone stack)\n    runs-on: ubuntu-24.04-arm"},
		"required":         {"    needs: [preflight, row, toolchain,", "    needs: [" + arm64IntegrationJob + ", preflight, row, toolchain,"},
		"suite disabled":   {"      - name: Integration tests (standalone stack, arm64)\n        run: |\n", "      - name: Integration tests (standalone stack, arm64)\n        if: ${{ false }}\n        run: |\n"},
		"no suite":         {"make integration-test-standalone INT_PROJECT=\"$INT_PROJECT\"\n", "make integration-test-cluster INT_PROJECT=\"$INT_PROJECT\"\n"},
		"job gone":         {jobHead, "  " + arm64IntegrationJob + "-old:\n"},
		"suite commented":  {"          make integration-test-standalone INT_PROJECT=", "          # make integration-test-standalone INT_PROJECT="},
		"prebuilt job env": {"    timeout-minutes: 180\n", "    timeout-minutes: 180\n    env:\n      IT_PREBUILT: \"1\"\n"},
		"prebuilt step env": {"      - name: Integration tests (standalone stack, arm64)\n        run: |\n",
			"      - name: Integration tests (standalone stack, arm64)\n        env:\n          IT_PREBUILT: \"1\"\n        run: |\n"},
		"image job env": {"    timeout-minutes: 180\n", "    timeout-minutes: 180\n    env:\n      IT_IMAGE: ${{ needs.integration-image.outputs.it_id }}\n"},
		"image step env": {"      - name: Integration tests (standalone stack, arm64)\n        run: |\n",
			"      - name: Integration tests (standalone stack, arm64)\n        env:\n          IT_IMAGE: ${{ needs.integration-image.outputs.it_id }}\n        run: |\n"},
		"image on make line": {`make integration-test-standalone INT_PROJECT="$INT_PROJECT"` + "\n", `make integration-test-standalone INT_PROJECT="$INT_PROJECT" IT_IMAGE=sha256:abc` + "\n"},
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
		switch name {
		case "prebuilt image", "no suite", "suite disabled", "suite commented", "prebuilt job env", "prebuilt step env",
			"image job env", "image step env", "image on make line":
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

// TestArm64IntegrationJob_SuiteRuns runs the arm64 job's suite step as the
// runner does, `bash -e` on its run script with the workflow, job and step
// env and GITHUB_RUN_ID set, against a make that records its arguments: the
// step runs the suite exactly once, and fails when the suite fails.
func TestArm64IntegrationJob_SuiteRuns(t *testing.T) {
	var wf arm64Workflow
	if err := gocodecyaml.New[arm64Workflow]().Unmarshal(workflowFiles(t)[ciFile], &wf); err != nil {
		t.Fatalf("ci.yml: %v", err)
	}
	job, ok := wf.Jobs[arm64IntegrationJob]
	if !ok {
		t.Fatalf("ci.yml has no job %s", arm64IntegrationJob)
	}
	idx := -1
	for k, st := range job.Steps {
		if strings.Contains(st.Run, "integration-test-standalone") {
			if idx >= 0 {
				t.Fatalf("%s has two steps naming integration-test-standalone", arm64IntegrationJob)
			}
			idx = k
		}
	}
	if idx < 0 {
		t.Fatalf("%s has no step naming integration-test-standalone", arm64IntegrationJob)
	}
	step := job.Steps[idx]
	dir := t.TempDir()
	script := filepath.Join(dir, "step.sh")
	if err := os.WriteFile(script, []byte(step.Run), 0o600); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	stub := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$ARM64_MAKE_LOG\"\nexit \"${ARM64_MAKE_RC:-0}\"\n"
	if err := os.WriteFile(filepath.Join(bin, "make"), []byte(stub), 0o700); err != nil {
		t.Fatal(err)
	}
	env := os.Environ()
	for _, m := range []map[string]any{wf.Env, job.Env, step.Env} {
		for k, v := range m {
			env = append(env, k+"="+fmt.Sprint(v))
		}
	}
	env = append(env, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "GITHUB_RUN_ID=4242")
	for _, rc := range []string{"0", "1"} {
		log := filepath.Join(dir, "make-"+rc+".log")
		run := exec.Command("bash", "-e", script)
		run.Dir = dir
		run.Env = append(slices.Clone(env), "ARM64_MAKE_LOG="+log, "ARM64_MAKE_RC="+rc)
		out, err := run.CombinedOutput()
		if rc == "1" {
			if err == nil {
				t.Errorf("the suite step exits 0 when make integration-test-standalone fails:\n%s", out)
			}
			continue
		}
		if err != nil {
			t.Fatalf("the suite step fails against a passing make: %v\n%s", err, out)
		}
		calls, _ := os.ReadFile(log)
		suite := 0
		for _, c := range strings.Split(strings.TrimSpace(string(calls)), "\n") {
			if f := strings.Fields(c); len(f) > 0 && f[0] == "integration-test-standalone" {
				suite++
				if !slices.Contains(f, "INT_PROJECT=qrdb-int-arm64-4242") {
					t.Errorf("the suite runs as %q, not under INT_PROJECT=qrdb-int-arm64-4242", c)
				}
			}
		}
		if suite != 1 {
			t.Errorf("the suite step ran make integration-test-standalone %d times, want 1; make calls:\n%s", suite, calls)
		}
	}
}

// ghaExpr is a GitHub Actions expression in an env value.
var ghaExpr = regexp.MustCompile(`\$\{\{[^}]*\}\}`)

// TestArm64IntegrationJob_NativeImage proves the arm64 job builds its own
// image: `make -n integration-image` under the suite step's effective env
// (workflow, job and step env merged, each ${{ }} value a sha256: digest so
// an override shows) reaches docker-build-it, never the prebuilt lookup. The
// same dry run with IT_IMAGE=sha256:abc reaches the lookup: the check can
// fail.
func TestArm64IntegrationJob_NativeImage(t *testing.T) {
	var wf arm64Workflow
	if err := gocodecyaml.New[arm64Workflow]().Unmarshal(workflowFiles(t)[ciFile], &wf); err != nil {
		t.Fatalf("ci.yml: %v", err)
	}
	job, ok := wf.Jobs[arm64IntegrationJob]
	if !ok {
		t.Fatalf("ci.yml has no job %s", arm64IntegrationJob)
	}
	var stepEnv map[string]any
	for _, st := range job.Steps {
		if runsSuite(st.Run) {
			stepEnv = st.Env
		}
	}
	merged := map[string]string{}
	for _, m := range []map[string]any{wf.Env, job.Env, stepEnv} {
		for k, v := range m {
			merged[k] = ghaExpr.ReplaceAllString(fmt.Sprint(v), "sha256:0123456789abcdef")
		}
	}
	var env []string
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); k != "IT_IMAGE" && k != "IT_PREBUILT" {
			env = append(env, kv)
		}
	}
	for k, v := range merged {
		env = append(env, k+"="+v)
	}
	dryRun := func(extra ...string) string {
		run := exec.Command("make", append([]string{"-n", "-s", "integration-image", "INT_PROJECT=cr2316c-probe"}, extra...)...)
		run.Dir = repoRoot(t)
		run.Env = env
		out, err := run.CombinedOutput()
		if err != nil {
			t.Fatalf("make -n integration-image %v: %v\n%s", extra, err, out)
		}
		return string(out)
	}
	if out := dryRun(); !strings.Contains(out, "docker-build-it") || strings.Contains(out, "docker image inspect") {
		t.Errorf("under %s's env integration-image does not build its own image (want docker-build-it, no docker image inspect):\n%s", arm64IntegrationJob, out)
	}
	if out := dryRun("IT_IMAGE=sha256:abc"); !strings.Contains(out, "docker image inspect") || strings.Contains(out, "docker-build-it") {
		t.Errorf("IT_IMAGE=sha256:abc does not take the prebuilt path; the native-path check proves nothing:\n%s", out)
	}
}
