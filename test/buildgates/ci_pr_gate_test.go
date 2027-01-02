package buildgates

import (
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The short pull request run (#3044). Under the merge queue a pull request
// without the label ci:full runs the format check, lint, the build, the unit
// tests of the packages it touches and the cheap checks. The jobs in
// queueJobs skip on it, and the merge_group run runs them. CI Gate excuses
// those skips by name, on a short run alone. These tests hold the two lists
// (the jobs' `if:` and the gate's queue_runs) equal and run the gate's script.

const (
	// shortPRIf is the run that leaves queueJobs to the merge queue.
	shortPRIf = "github.event_name == 'pull_request' && vars.CI_MERGE_QUEUE == 'true' && !contains(github.event.pull_request.labels.*.name, 'ci:full')"

	// queueClause is the negation of shortPRIf, the last term of the `if:` of
	// every job in queueJobs.
	queueClause = "(github.event_name != 'pull_request' || vars.CI_MERGE_QUEUE != 'true' || contains(github.event.pull_request.labels.*.name, 'ci:full'))"

	// shortPRGateEnv is ci-gate's SHORT_PR.
	shortPRGateEnv = "${{ " + shortPRIf + " }}"

	// imageBuildJob runs on a short pull request, where integration-image
	// does not: only the full tier's steps read that image.
	imageBuildJob = "image"

	// imageBuildIf is imageBuildJob's tier condition: the code tier's, with
	// the integration image required on every run but a short one. The status
	// function is what lets it run after a skipped need, so it names the
	// result of each need itself.
	imageBuildIf = "!cancelled() && needs.preflight.result == 'success' && needs.toolchain.result == 'success' && " +
		"((needs.integration-image.result == 'success' && needs.integration-image.outputs.it_image != '') || (" + shortPRIf + ")) && " +
		codeTierToolchainIf

	fmtCheckRun = `scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" "make fmt-check"`
)

// queueJobs are the jobs a short pull request leaves to the merge queue.
var queueJobs = []string{
	"coverage-fts", "coverage-merge", "integration-cluster", "integration-image",
	"lint-gates", "lint-sweeps", "template-harness", "test-clusterproof", "test-tags",
}

// shortPRJobs are the jobs that must run on a short pull request.
var shortPRJobs = []string{
	"code-review-tests", "coverage", "gitleaks", "image", "lint", "preflight",
	"row", "signatures", "toolchain",
}

// withoutQueueClause strips queueClause from the end of a job's `if:` and
// reports whether it was there.
func withoutQueueClause(cond string) (string, bool) {
	c := strings.TrimSpace(cond)
	s, ok := strings.CutSuffix(c, " && "+queueClause+" }}")
	if !ok {
		return c, false
	}
	return s + " }}", true
}

var queueRunsList = regexp.MustCompile(`(?s)queue_runs\(\) \{.*?\bfor q in ([a-z0-9 -]+); do`)

// shortPRProblems lists every way the jobs a short pull request skips and
// the skips ci-gate excuses on it can differ.
func shortPRProblems(wf ciWorkflow) []string {
	run, env, ok := gateScript(wf)
	if !ok {
		return []string{"ci.yml has no " + ciGateJob + " step defining check()"}
	}
	var problems, listed, skips []string
	if m := queueRunsList.FindStringSubmatch(run); m != nil {
		listed = strings.Fields(m[1])
	} else {
		problems = append(problems, ciGateJob+" defines no queue_runs list")
	}
	if got := env["SHORT_PR"]; got != shortPRGateEnv {
		problems = append(problems, ciGateJob+"'s SHORT_PR is "+got+", not "+shortPRGateEnv)
	}
	for _, name := range slices.Sorted(maps.Keys(wf.Jobs)) {
		cond := wf.Jobs[name].If
		_, queued := withoutQueueClause(cond)
		if queued {
			skips = append(skips, name)
		}
		if queued != slices.Contains(listed, name) {
			problems = append(problems, "job "+name+": its `if:` and queue_runs disagree on whether the merge queue runs it")
		}
		if queued || name == ciGateJob || !slices.Contains(shortPRJobs, name) {
			continue
		}
		for _, dep := range needsList(wf.Jobs[name].Needs) {
			if slices.Contains(listed, dep) && !strings.Contains(cond, "!cancelled()") {
				problems = append(problems, "job "+name+" runs on a short pull request but needs "+dep+", which skips there")
			}
		}
	}
	if !slices.Equal(skips, queueJobs) {
		problems = append(problems, "the jobs left to the merge queue are "+strings.Join(skips, " ")+
			", not "+strings.Join(queueJobs, " "))
	}
	return problems
}

func TestCIShortPRJobLists(t *testing.T) {
	wf := readCIWorkflow(t)
	for _, p := range shortPRProblems(wf) {
		t.Error(p)
	}
	for _, name := range shortPRJobs {
		if _, ok := wf.Jobs[name]; !ok {
			t.Errorf("ci.yml has no job %s", name)
		}
	}
}

// TestCIShortPRJobLists_CanFail: an edit to either list alone is a problem.
func TestCIShortPRJobLists_CanFail(t *testing.T) {
	body := string(readCIWorkflowBytes(t))
	for name, edit := range map[string][2]string{
		"a job leaves the gate's list":         {"for q in lint-gates ", "for q in "},
		"a job joins the gate's list":          {"for q in lint-gates ", "for q in lint lint-gates "},
		"a job drops the clause":               {" && " + queueClause, ""},
		"the gate reads another condition":     {"SHORT_PR: " + shortPRGateEnv, "SHORT_PR: ${{ github.event_name == 'pull_request' }}"},
		"image waits on a job that is not run": {"if: ${{ !cancelled() && needs.preflight.result == 'success' && needs.toolchain.result == 'success' && ((needs", "if: ${{ ((needs"},
	} {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(body, edit[0]) {
				t.Fatalf("ci.yml does not contain %q", edit[0])
			}
			if p := shortPRProblems(parseWorkflow(t, strings.Replace(body, edit[0], edit[1], 1))); len(p) == 0 {
				t.Fatal("the edit is not reported")
			}
		})
	}
}

// TestCIShortPRFormatCheck: `make fmt` runs in lint-gates, which a short run
// leaves to the queue, so lint checks the format on a pull request.
func TestCIShortPRFormatCheck(t *testing.T) {
	for _, s := range readCIWorkflow(t).Jobs["lint"].Steps {
		if strings.TrimSpace(s.Run) != fmtCheckRun {
			continue
		}
		if want := "${{ !cancelled() && env.TOOLCHAIN_IMAGE != '' && github.event_name == 'pull_request' }}"; s.If != want {
			t.Fatalf("lint's format check runs under %q, not %q", s.If, want)
		}
		return
	}
	t.Fatalf("lint has no step running %s", fmtCheckRun)
}

// TestCIGateScriptOnAShortPR runs ci-gate's script: a skipped job passes as
// the merge queue's only when SHORT_PR is true and queue_runs names it.
func TestCIGateScriptOnAShortPR(t *testing.T) {
	run, env, ok := gateScript(readCIWorkflow(t))
	if !ok {
		t.Fatalf("ci.yml has no %s step defining check()", ciGateJob)
	}
	gate := func(results map[string]string, fullTier string, extra ...string) int {
		return runGate(t, run, env, results, fullTier, "false", "false", "false", extra...)
	}
	// What a short run skips: the queue's jobs, and the jobs its other tiers
	// already skip on an unlabelled pull request.
	short := func(edits ...string) map[string]string {
		r := map[string]string{
			"integration-standalone": "skipped", "integration-features": "skipped", "fips": "skipped",
			"soak": "skipped", "clusterproof-soak": "skipped", "publish": "skipped",
		}
		for _, name := range queueJobs {
			r[name] = "skipped"
		}
		for i := 0; i < len(edits); i += 2 {
			r[edits[i]] = edits[i+1]
		}
		return r
	}
	if rc := gate(short(), "false", "SHORT_PR=true"); rc != 0 {
		t.Fatalf("a green short run: exit %d, want 0", rc)
	}
	for _, name := range queueJobs {
		for _, result := range []string{"failure", "cancelled", ""} {
			if rc := gate(short(name, result), "false", "SHORT_PR=true"); rc == 0 {
				t.Errorf("a short run whose %s is %q passes", name, result)
			}
		}
		only := map[string]string{"soak": "skipped", "clusterproof-soak": "skipped", "publish": "skipped", name: "skipped"}
		for _, value := range []string{"", "false", "True", "1"} {
			if rc := gate(only, "true", "SHORT_PR="+value); rc == 0 {
				t.Errorf("a pull request run with SHORT_PR %q and %s skipped passes", value, name)
			}
		}
		only["row"] = "skipped"
		if rc := gate(only, "true", "SHORT_PR=false", "PULL=false"); rc == 0 {
			t.Errorf("a merge_group run with %s skipped passes", name)
		}
	}
	if rc := gate(short(), "false"); rc == 0 {
		t.Error("a run with SHORT_PR unset passes on the queue's skips")
	}
	for _, name := range shortPRJobs {
		for _, result := range []string{"skipped", "failure", "cancelled", ""} {
			if rc := gate(short(name, result), "false", "SHORT_PR=true"); rc == 0 {
				t.Errorf("a short run whose %s is %q passes", name, result)
			}
		}
	}
}
