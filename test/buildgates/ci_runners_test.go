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

// ci_runners_test.go is the gate over where the workflows run (DS-7377;
// owner rulings 999 and 1006, which supersede Tenant Agent rulings 833 and
// 834 and their two-pool rule).
//
// GitHub-hosted first: every job of every workflow runs on the standard
// GitHub-hosted ubuntu-latest runner. A job that cannot names one
// self-hosted label and carries a categorized waiver on its runs-on line,
// `# self-hosted: <category>: <reason>` (waiverProblem): `hardware` (it
// needs hardware no hosted runner has) or `oversize` (it exceeds a measured
// hosted limit: disk, memory, the 6-hour job limit), in any workflow; or
// `credential`, for code-review.yml's Codex review job alone, whose
// reviewer token is mounted on that runner only. The review-only labels
// codex and qwen (reviewRunnerLabels) are reserved to their code-review.yml
// review jobs whatever the waiver category (Tenant Agent ruling 1007). The self-hosted machinery
// the forge's runners needed -- the bigdisk pools and their routing
// expressions, the batch and ci-gate labels, the forge registry, the named
// cache volumes, the stale-stack reaper -- is gone. It fails when:
//
//   - a job's runs-on is neither the literal `ubuntu-latest` nor one
//     self-hosted label whose line comment passes waiverProblem;
//   - a job not on the literal `ubuntu-latest` (a waived label or ci.yml's
//     runner-selection expressions) has a step that wipes a hosted runner's
//     disk (sudo rm, docker prune), or restores a cache, not gated to the
//     hosted runner;
//   - ci.yml's typescriptJob leaves a credential in its checkout or runs an
//     apt install off the hosted runner (Company Agent m2396);
//   - an `if:` still splits on github.server_url, outside the jobs that speak
//     the Gitea API (giteaOnlyJobs) and batch.yml, whose splits are left to
//     their owner;
//   - a removed script is back in scripts/;
//   - a job has no timeout-minutes, or one over jobMinutesCeiling;
//   - an actions/cache entry is saved on any event but the nightly schedule
//     on main (CI_CACHE_SAVE), off a hosted runner, or by the combined
//     actions/cache action, which saves on every event (#1597: a push to
//     main runs on the pool, so a save gated on it never ran);
//   - a workflow writes a GOMAXPROCS or go -p count instead of letting
//     scripts/in-toolchain-image.sh derive it from the runner.
//
// code-review.yml is a copy of the code-review template: its runs-on lines
// are held to the waiver rule above, and the template keeps its other rules.
//
// The discovery floors keep an empty parse from passing: every other
// assertion is inside a loop, and an empty loop reports success.
package buildgates

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const (
	// jobMinutesCeiling is the most minutes any job may be given: a hosted
	// job is killed at 360, and a limit under that names the runaway job
	// rather than letting the runner cancel it unnamed.
	jobMinutesCeiling = 350
	// hostedRunner is the runs-on every job names unless it carries a waiver.
	hostedRunner = "ubuntu-latest"
	// ciFile is the main CI workflow, held to a floor of hosted jobs.
	ciFile = "ci.yml"
	// reviewWorkflow is the code-review template's copy, and reviewJob its
	// Codex review job, the one job a credential waiver may name.
	reviewWorkflow = "code-review.yml"
	reviewJob      = "review"
	// hostedStepTerm is the conjunct a step carries in its `if:` so that it
	// never runs on a self-hosted runner: a step that wipes a hosted
	// runner's disk.
	hostedStepTerm = "runner.environment == 'github-hosted'"
	// typescriptJob runs its make target natively (Company Agent m2396,
	// 2026-11-10), so it is held to leaving no credential in its checkout
	// and installing no apt package off the hosted runner.
	typescriptJob = "test-typescript"
	// ciPublishExpr is when a run publishes: a push to main, and nothing else.
	ciPublishExpr = "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}"
	// cacheSaveExpr is when a run saves the hosted Go caches: the nightly
	// schedule on main, the one main run on a hosted runner (a push to main
	// runs on the pool, #1597).
	cacheSaveExpr = "${{ github.event_name == 'schedule' && github.ref == 'refs/heads/main' }}"
	// cachePublishTerm is the conjunct every cache save's `if:` carries,
	// beside hostedStepTerm.
	cachePublishTerm = "env.CI_CACHE_SAVE == 'true'"
	// cacheSaveAction and cacheAction are the split and the combined cache
	// actions; the combined one saves in its post step on every event.
	cacheSaveAction    = "actions/cache/save@"
	cacheRestoreAction = "actions/cache/restore@"
	cacheAction        = "actions/cache@"

	// Floors, well under today's counts (7 workflows, 50 jobs).
	runnerWorkflowFloor = 6
	runnerJobFloor      = 30
	// hostedJobFloor, under ci.yml's count (19 jobs: 10 on the literal
	// ubuntu-latest, 8 on preflight's runner or runner_docker output, which
	// is the GitHub-hosted runner or the Dells' bigdisk pools by the balanced
	// selection, ruling 1137, and hosted whenever the selection cannot count;
	// preflight on preflightRunsOn): a regression of the workflow
	// onto any other runner fails here.
	hostedJobFloor = 15

	// The four runner-selection runs-on expressions of ci.yml, byte-exact.
	// preflightRunsOn (ci-template v1.95.0) places the first attempt of a
	// same-repository pull request's run on the self-hosted unit that
	// CI_LIGHT_RUNNER names, under CI_RUNNER_POOL=balanced, and every other
	// run, a merge_group's included, on ubuntu-latest; it holds on the
	// preflight job alone. gateQueueRunsOn (ci-template v1.97.0) places the
	// first attempt of a merge_group run's CI Gate on that unit, under every
	// CI_RUNNER_POOL, and every other run on preflight's selection; it holds
	// on the ci-gate job alone, which only reads results. The other two read preflight's selection (v1.48,
	// ruling 1024; balanced since v1.54, ruling 1137).
	preflightRunsOn    = `${{ github.server_url == 'https://github.com' && vars.CI_RUNNER_POOL == 'balanced' && github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository && github.run_attempt == 1 && contains(fromJSON('["light","bigdisk","bigdisk-docker"]'), vars.CI_LIGHT_RUNNER) && fromJSON(format('["self-hosted","linux","x64","{0}","pr-tier"]', vars.CI_LIGHT_RUNNER)) || 'ubuntu-latest' }}`
	gateQueueRunsOn    = `${{ github.server_url == 'https://github.com' && github.event_name == 'merge_group' && github.run_attempt == 1 && contains(fromJSON('["light","bigdisk","bigdisk-docker"]'), vars.CI_LIGHT_RUNNER) && fromJSON(format('["self-hosted","linux","x64","{0}","pr-tier"]', vars.CI_LIGHT_RUNNER)) || fromJSON(needs.preflight.outputs.runner || '"ubuntu-latest"') }}`
	runnerDockerRunsOn = `${{ fromJSON(needs.preflight.outputs.runner_docker) }}`
	runnerRunsOn       = `${{ fromJSON(needs.preflight.outputs.runner || '"ubuntu-latest"') }}`
	// DS-10437 (Tenant 03:31Z 11-24, ruling 617): ci.yml's ci-gate and the
	// review's scope and gate run on the bigdisk pool for a push to main and a
	// same-repository head, and on ubuntu-latest for a fork's head.
	gateRunsOn = `${{ ((github.event_name == 'push' && github.ref == 'refs/heads/main') || (startsWith(github.event_name, 'pull_request') && github.event.pull_request.head.repo.full_name == github.repository)) && fromJSON('["self-hosted","linux","x64","bigdisk"]') || 'ubuntu-latest' }}`
	// ruling862RunsOn (DS-10476, ruling 862): the legs of
	// ruling862Jobs, which need a container engine on the pool, take preflight's balanced selection for a push to
	// main, a same-repository head and a merge group (ci-template v1.89.0),
	// and ubuntu-latest otherwise.
	ruling862RunsOn = `${{ ((github.event_name == 'push' && github.ref == 'refs/heads/main') || (startsWith(github.event_name, 'pull_request') && github.event.pull_request.head.repo.full_name == github.repository) || github.event_name == 'merge_group') && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}`
	// ruling862PlainRunsOn is the same route to the bigdisk pool, for the legs
	// that run natively there and need no container engine (ruling862PlainJobs).
	ruling862PlainRunsOn = `${{ ((github.event_name == 'push' && github.ref == 'refs/heads/main') || (startsWith(github.event_name, 'pull_request') && github.event.pull_request.head.repo.full_name == github.repository) || github.event_name == 'merge_group') && fromJSON(needs.preflight.outputs.runner) || 'ubuntu-latest' }}`
	// queueRunsOn is ci-template v1.89.0's own literal for preflight,
	// gitleaks and queue-sweep, withdrawn by v1.89.1: it has no hosted
	// overflow, so no job may carry it.
	queueRunsOn = `${{ github.event_name == 'merge_group' && vars.CI_QUEUE_RUNNER_LABEL == 'merge-queue' && fromJSON('["self-hosted","linux","x64","bigdisk","merge-queue"]') || 'ubuntu-latest' }}`
	// queueDockerRunsOn (ci-template v1.89.0): the Integration jobs take
	// preflight's docker selection in a merge_group run, the queue units
	// first and hosted as overflow, and ubuntu-latest on every other event
	// (#2228).
	queueDockerRunsOn = `${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}`
	// queuePlainRunsOn (ci-template v1.89.0): the jobs that need no docker
	// and no toolchain image take preflight's plain selection in a
	// merge_group run, only where that means the queue units.
	queuePlainRunsOn = `${{ github.event_name == 'merge_group' && vars.CI_QUEUE_RUNNER_LABEL == 'merge-queue' && fromJSON(needs.preflight.outputs.runner || '"ubuntu-latest"') || 'ubuntu-latest' }}`
	// templateHarnessRunsOn (ci-template v1.78, DS-11253): the
	// template-harness job's runs-on, verbatim: template-harness-tests.py H0
	// pins it. On github.com, the only forge ci.yml runs on, it is the hosted
	// ubuntu-latest runner (owner ruling 999), which has python3.
	templateHarnessJob    = "template-harness"
	templateHarnessRunsOn = `${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'batch' }}`
	// arm64IntegrationJob (#2155) is ci.yml's one arm64 job, the standalone
	// integration suite on GitHub's free hosted arm64 runner, arm64HostedRunner;
	// that label is allowed on this job alone, and it is not a required check.
	arm64IntegrationJob = "integration-standalone-arm64"
	arm64HostedRunner   = "ubuntu-24.04-arm"
	reviewRunsOn        = `${{ github.event.pull_request.head.repo.full_name == github.repository && fromJSON('["self-hosted","linux","x64","bigdisk"]') || 'ubuntu-latest' }}`
	// runnerSelectStep is preflight's step that writes runner and
	// runner_docker; its env names github.server_url.
	runnerSelectStep = "- name: Balanced runner pool (ruling 1137)\n"
	// holdStep is preflight's ci-template v1.67 step that holds a pull
	// request run; its env names github.server_url (the live PR is read on
	// github.com only). The strip ends at the next step, go-qrdb's guard.
	holdStep = "- name: Hold a pull request run (v1.67)\n"
	// selfHostedWaiver opens the waiver a self-hosted runs-on line carries:
	// `# self-hosted: <category>: <reason>` (owner rulings 999 and 1006).
	selfHostedWaiver = "# self-hosted: "
	// credentialCategory is the waiver category reviewJob alone may name.
	credentialCategory = "credential"
)

// waiverCategories are the categories any job's waiver may name: hardware
// no hosted runner has, or a measured hosted limit the job exceeds.
var waiverCategories = []string{"hardware", "oversize"}

// reviewRunnerLabels maps each review-only runner label to the one
// code-review.yml job that may run on it (Tenant Agent ruling 1007): codex
// carries the Codex reviewer, qwen the opencode reviewer's model.
var reviewRunnerLabels = map[string]string{"codex": reviewJob, "qwen": "review-opencode"}

// ruling862Jobs are the only ci.yml jobs ruling862RunsOn may route: the
// coverage, test-tags and fips legs, which gate sudo and the
// cache to github-hosted runners and clean up on self-hosted ones (Infra
// r2027, Tenant Agent 20:27Z 11-30: the hosted slots go to the reviews).
// localWorkflowPrefix is the uses: of a job calling a reusable workflow of
// this repository (ci-template v1.80: nightly.yml calls scans.yml).
const localWorkflowPrefix = "./.github/workflows/"

var ruling862Jobs = []string{"coverage", "test-tags", "fips"}

// ruling862PlainJobs are the only ci.yml jobs ruling862PlainRunsOn may route:
// the legs that load no toolchain image on the pool (DS-10476) and run their
// make target natively there.
var ruling862PlainJobs = []string{"coverage-merge", "test-clusterproof", "coverage-fts"}

// The only ci.yml jobs each ci-template v1.89.0 route may stand on.
var (
	integrationQueueJobs = []string{"integration-features", "integration-cluster", "integration-standalone"}
	queuePlainJobs       = []string{typescriptJob, "code-review-tests", "signatures"}
)

// releaseLabel is the release pool's runner label, which no job may name.
const releaseLabel = "release"

// hostWipeStep matches a step that frees a hosted runner's disk: a sudo rm
// of the preinstalled SDKs, scripts/ci-free-disk.sh (ci-template v1.86.0,
// which deletes them), or a docker prune that would delete the images
// other jobs on a shared self-hosted runner hold.
var hostWipeStep = regexp.MustCompile(`\bsudo\s+rm\b|\bci-free-disk\.sh\s+start\b|\bdocker\s+(image\s+|system\s+|container\s+|builder\s+)?prune\b`)

// giteaOnlyJobs speak the Gitea API (its issue queue, its merge endpoint) and
// so do not run on github.com: the server_url guard is what keeps them off.
var giteaOnlyJobs = map[string]map[string]bool{
	"nightly.yml": {"signal": true},
}

// githubOnlyJobs keep a job if: that names github.server_url only in the
// exact form pinned here. automerge v13.7's restart-held (ci-template v1.67's
// held PR runs, v1.70's held gate; Tenant 22:36Z, DS-11080; Tenant 03:47Z)
// re-runs a held CI run through the
// GitHub Actions API, so the template keeps it off other forges. Any other
// job, or another if: on this one, is refused.
//
// ci-template v1.81 adds two more, verbatim from the handbook template:
// failure-issue.yml v1's issue job files the failed-run issue through the
// GitHub issues API, and pr-closed.yml v1's cancel job cancels a closed pull
// request's runs through the GitHub Actions API. Both keep the github.com
// guard of the template.
//
// ci-budget-template v1 adds ci-budget.yml's measure and report jobs,
// verbatim from the handbook template: they read a finished CI run through
// the GitHub Actions API and post the CI Budget check through the GitHub
// checks API. Its failure-issue job calls failure-issue.yml and is held to
// the local-call rule instead.
var githubOnlyJobs = map[string]map[string]string{
	"automerge.yml":     {"restart-held": restartHeldIf},
	"ci-budget.yml":     {"measure": ciBudgetMeasureIf, "report": ciBudgetReportIf},
	"failure-issue.yml": {"issue": failureIssueWorkflowIf},
	"pr-closed.yml":     {"cancel": prClosedCancelIf},
}

// failureIssueWorkflowIf is failure-issue.yml v1's issue job if:
// (ci-template v1.81): github.com only, and never on a pull_request,
// pull_request_target or merge_group run.
const failureIssueWorkflowIf = "${{ github.server_url == 'https://github.com' && github.event_name != 'pull_request' && " +
	"github.event_name != 'pull_request_target' && github.event_name != 'merge_group' }}"

// prClosedCancelIf is pr-closed.yml v1's cancel job if: (ci-template v1.81).
const prClosedCancelIf = "${{ github.server_url == 'https://github.com' }}"

// ciBudgetMeasureIf is ci-budget.yml v1's measure job if:
// (ci-budget-template v1): github.com only, and only a green CI run of a
// pull request, the merge queue or a push to the default branch.
// ciBudgetReportIf is its report job's: the same run, whatever the measure
// job's result.
const (
	ciBudgetMeasureIf = "${{ github.server_url == 'https://github.com' && " + ciBudgetRunTerms + " }}"
	ciBudgetReportIf  = "${{ always() && github.server_url == 'https://github.com' && " + ciBudgetRunTerms + " }}"
	ciBudgetRunTerms  = "github.event.workflow_run.conclusion == 'success' && " +
		"(github.event.workflow_run.event == 'pull_request' || github.event.workflow_run.event == 'merge_group' || " +
		"(github.event.workflow_run.event == 'push' && github.event.workflow_run.head_branch == github.event.repository.default_branch))"
)

// restartHeldIf is automerge v13.7's restart-held if: (v13.6's), as the folded
// scalar reads (its more-indented lines keep their line breaks): the
// needs-owner unlabel, or (v13.6) a completed pull_request CI run, so a hold
// cleared while its run was queued or running still restarts it.
const restartHeldIf = "github.server_url == 'https://github.com' && ( " +
	"(github.event_name == 'pull_request_target' && github.event.action == 'unlabeled' &&\n" +
	" github.event.label.name == 'needs-owner'\n" +
	") || (\n" +
	" github.event_name == 'workflow_run' && github.event.workflow_run.name == 'CI' &&\n" +
	" github.event.workflow_run.event == 'pull_request' &&\n" +
	" (github.event.workflow_run.conclusion == 'success' || github.event.workflow_run.conclusion == 'failure')))"

// serverURLExemptWorkflows keep their server_url splits for now: batch.yml's
// failure-notification steps are its owner's to collapse.
var serverURLExemptWorkflows = map[string]bool{"batch.yml": true}

// bigdiskFallback is a runs-on that resolves to ubuntu-latest on github.com
// and to the persistent bigdisk pool elsewhere; no job may name it unwaived.
const bigdiskFallback = "${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'bigdisk' }}"

// serverURLRoute is code-review.yml v5.12.18's routing runs-on (#1818):
// `${{ github.server_url == 'https://github.com' && '<A>' || '<B>' }}`,
// with one quoted label on each side.
var serverURLRoute = regexp.MustCompile(`^\$\{\{ github\.server_url == 'https://github\.com' && '([^']+)' \|\| '([^']+)' \}\}$`)

// githubRunner returns the label a serverURLRoute runs-on resolves to on
// github.com, where github.server_url is https://github.com and the
// expression yields <A>. It reports false for any other runs-on.
func githubRunner(runsOn string) (string, bool) {
	m := serverURLRoute.FindStringSubmatch(runsOn)
	if m == nil {
		return "", false
	}
	return m[1], true
}

// resolvesHosted reports whether runsOn is a serverURLRoute that resolves
// to the hosted runner on github.com.
func resolvesHosted(runsOn string) bool {
	label, ok := githubRunner(runsOn)
	return ok && label == hostedRunner
}

// removedScripts are the scripts that implemented the self-hosted CI
// DS-7377 removed. ci-image-cache.sh is off the list: ci-template v1.77
// (DS-11163) brings it back as the ghcr.io toolchain image cache, tested by
// .github/workflows/testdata/toolchain-image-tests.py.
var removedScripts = []string{
	"ci-registry.sh", "trim-ci-caches.sh",
	"trim-ci-caches_test.sh", "reap-stale-ci-stacks.sh",
}

// hardcodedParallelism matches a written GOMAXPROCS or go -p count.
var hardcodedParallelism = regexp.MustCompile(`GOMAXPROCS\s*[=:]\s*['"]?[0-9]|(^|\s)-p[= ]?[0-9]`)

// runnerStep and runnerJob are the slices of a workflow this gate reads.
type runnerStep struct {
	If   string            `yaml:"if"`
	Uses string            `yaml:"uses"`
	Run  string            `yaml:"run"`
	Env  map[string]string `yaml:"env"`
	With map[string]string `yaml:"with"`
}

type runnerJob struct {
	Uses      string    `yaml:"uses"`
	RunsOn    yaml.Node `yaml:"runs-on"`
	Container yaml.Node `yaml:"container"`
	Services  yaml.Node `yaml:"services"`
	If        string    `yaml:"if"`
	Timeout   yaml.Node `yaml:"timeout-minutes"`
	Strategy  struct {
		Matrix yaml.Node `yaml:"matrix"`
	} `yaml:"strategy"`
	Env   map[string]string `yaml:"env"`
	Steps []runnerStep      `yaml:"steps"`
}

type runnerWorkflow struct {
	On   yaml.Node            `yaml:"on"`
	Env  map[string]string    `yaml:"env"`
	Jobs map[string]runnerJob `yaml:"jobs"`
}

// workflowFiles reads every workflow under .github/workflows, keyed by name.
func workflowFiles(t *testing.T) map[string][]byte {
	t.Helper()
	dir := filepath.Join(repoRoot(t), ".github", "workflows")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	out := map[string][]byte{}
	for _, e := range entries {
		if e.IsDir() || !(strings.HasSuffix(e.Name(), ".yml") || strings.HasSuffix(e.Name(), ".yaml")) {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		out[e.Name()] = b
	}
	return out
}

// runnerProblems returns every way the workflow named file breaks the runner
// rules, and the number of jobs it checked.
func runnerProblems(file string, body []byte) (problems []string, jobs int) {
	var wf runnerWorkflow
	if err := yaml.Unmarshal(body, &wf); err != nil {
		return []string{file + ": not parseable YAML: " + err.Error()}, 0
	}
	add := func(format string, a ...string) {
		problems = append(problems, file+": "+strings.Join(append([]string{format}, a...), ""))
	}
	usesCache := false
	names := slices.Sorted(func(yield func(string) bool) {
		for n := range wf.Jobs {
			if !yield(n) {
				return
			}
		}
	})
	for _, name := range names {
		job := wf.Jobs[name]
		jobs++
		if job.Uses != "" && job.RunsOn.Kind == 0 && len(job.Steps) == 0 {
			// ci-template v1.80: a job that calls a reusable workflow
			// (nightly.yml's security job calls scans.yml) takes no runs-on
			// and no timeout-minutes; the called workflow's own jobs are
			// held to these rules in their own file. Only a workflow of
			// this repository may be called.
			if !strings.HasPrefix(job.Uses, localWorkflowPrefix) {
				add("job "+name+" calls ", job.Uses, ", not a workflow of this repository ("+localWorkflowPrefix+"...); its runners and timeouts would escape these rules")
			}
			continue
		}
		runsOn := ""
		if job.RunsOn.Kind == yaml.ScalarNode {
			runsOn = job.RunsOn.Value
		}
		switch {
		case runsOn == hostedRunner:
			// Owner rulings 999 and 1006: the default.
		case file == ciFile && (name == "preflight" && runsOn == preflightRunsOn || name == "ci-gate" && runsOn == gateQueueRunsOn || runsOn == runnerDockerRunsOn || runsOn == runnerRunsOn):
			// ci-template v1.95.0 and v1.97.0: preflight's and ci-gate's own
			// expressions, each on its job alone, and the runner selection (ruling 1024; balanced, ruling 1137).
		case file == ciFile && slices.Contains(ruling862Jobs, name) && runsOn == ruling862RunsOn,
			file == ciFile && slices.Contains(ruling862PlainJobs, name) && runsOn == ruling862PlainRunsOn:
			// DS-10476 (ruling 862): the two routes to the pools for main
			// and same-repository heads, hosted otherwise.
		case file == ciFile && slices.Contains(integrationQueueJobs, name) && runsOn == queueDockerRunsOn,
			file == ciFile && slices.Contains(queuePlainJobs, name) && runsOn == queuePlainRunsOn:
			// ci-template v1.89.0: the merge queue units first in a
			// merge_group run, hosted on every other event.
		case file == ciFile && name == arm64IntegrationJob && runsOn == arm64HostedRunner:
			// #2155: GitHub-hosted arm64, the standalone suite on arm64.
		case file == ciFile && name == templateHarnessJob && runsOn == templateHarnessRunsOn:
			// ci-template v1.78 (DS-11253): hosted ubuntu-latest on github.com.
		case file == ciFile && name == "ci-gate" && runsOn == gateRunsOn,
			file == reviewWorkflow && (name == "scope" || name == "gate") && runsOn == reviewRunsOn:
			// DS-10437 (ruling 617): bigdisk for main and same-repository heads,
			// ubuntu-latest for a fork's.
		case file == reviewWorkflow && name != reviewJob && resolvesHosted(runsOn):
			// code-review.yml v5.12.18 (#1818): the routing runs-on is judged
			// by what it resolves to on github.com, which must be the hosted
			// runner (owner ruling 999).
		case runsOn == "" || strings.Contains(runsOn, "${{"):
			add("job "+name+" runs on ", nodeText(job.RunsOn), ", not the literal "+hostedRunner+" nor one self-hosted label (owner ruling 999)")
		default:
			if p := reservedLabelProblem(file, name, runsOn); p != "" {
				add("job "+name+" runs on ", nodeText(job.RunsOn), ", and "+p)
			}
			if p := waiverProblem(file, name, job.RunsOn.LineComment); p != "" {
				add("job "+name+" runs on ", nodeText(job.RunsOn), ", not the literal "+hostedRunner+", and "+p)
			}
			if p := forkProblem(onTriggers(wf.On), job.If); p != "" {
				add("job "+name+" runs on ", nodeText(job.RunsOn), ", a self-hosted runner, and "+p)
			}
		}
		if runsOn != hostedRunner {
			// A waived label or ci.yml's runner-selection expressions can
			// put the job on a pool host.
			for _, s := range job.Steps {
				if hostWipeStep.MatchString(s.Run) && !strings.Contains(s.If, hostedStepTerm) {
					add("job "+name+" has a step that wipes a hosted runner's disk under if: ", strconv.Quote(s.If), ", without "+hostedStepTerm+"; on a self-hosted runner it deletes what other jobs share")
				}
				// A CI image digest record (#1609) is the one cache a pool job
				// restores; ci_image_digest_test.go holds its condition.
				if strings.HasPrefix(s.Uses, cacheRestoreAction) && !strings.Contains(s.With["path"], "ci-image-digests") && !strings.Contains(s.If, hostedStepTerm) {
					add("job "+name+" restores a cache under if: ", strconv.Quote(s.If), ", without "+hostedStepTerm+"; a pool host keeps its caches on its own disk (#1597)")
				}
			}
		}
		if file == reviewWorkflow {
			// The code-review template keeps its own rules.
			continue
		}
		problems = append(problems, timeoutProblems(file, name, job)...)
		if !serverURLExemptWorkflows[file] && !giteaOnlyJobs[file][name] {
			pinned, githubOnly := githubOnlyJobs[file][name]
			if strings.Contains(job.If, "server_url") && (!githubOnly || job.If != pinned) {
				add("job " + name + "'s if: splits on github.server_url; every job runs on github.com")
			}
			for _, s := range job.Steps {
				if strings.Contains(s.If, "server_url") {
					add("job " + name + " has a step whose if: splits on github.server_url; every step runs on github.com")
				}
			}
		}
		for _, s := range job.Steps {
			switch {
			case strings.HasPrefix(s.Uses, cacheAction):
				add("job " + name + " uses the combined actions/cache, which saves on every event; restore and save apart, the save on CI_CACHE_SAVE alone")
			case strings.HasPrefix(s.Uses, cacheSaveAction) && strings.Contains(s.With["path"], "ci-image-digests"):
				// A CI image digest record (#1609), which only main's own
				// push writes; ci_image_digest_test.go holds its condition.
			case strings.HasPrefix(s.Uses, cacheSaveAction):
				usesCache = true
				if !strings.Contains(s.If, cachePublishTerm) || !strings.Contains(s.If, hostedStepTerm) || strings.Contains(s.If, "||") || strings.Contains(s.If, "env.CI_PUBLISH") {
					add("job "+name+" saves a cache under if: ", strconv.Quote(s.If), "; only the nightly schedule on main saves one, on a hosted runner ("+cachePublishTerm+" && "+hostedStepTerm+", nothing ORed)")
				}
			}
			if hardcodedParallelism.MatchString(s.Run) {
				add("job " + name + " writes a GOMAXPROCS or -p count; scripts/in-toolchain-image.sh derives it from the runner")
			}
			for k, v := range s.Env {
				if k == "GOMAXPROCS" || hardcodedParallelism.MatchString(k+"="+v) {
					add("job " + name + " sets " + k + " in a step's env; the stage derives its parallelism")
				}
			}
		}
		for k := range job.Env {
			if k == "GOMAXPROCS" {
				add("job " + name + " sets GOMAXPROCS; the stage derives it from the runner")
			}
		}
	}
	if usesCache && wf.Env["CI_CACHE_SAVE"] != cacheSaveExpr {
		add("env.CI_CACHE_SAVE is ", strconv.Quote(wf.Env["CI_CACHE_SAVE"]), ", not ", cacheSaveExpr)
	}
	return problems, jobs
}

// waiverProblem returns "" when comment, the line comment of job's runs-on
// in workflow, holds the waiver `# self-hosted: <category>: <reason>` with
// a category in waiverCategories, or credentialCategory on reviewJob in
// reviewWorkflow, and a non-empty reason; otherwise what is wrong with it.
// reservedLabelProblem says why a job may not run on label, or "" when it
// may: a label in reviewRunnerLabels serves only its one code-review.yml
// job, whatever the waiver category (Tenant Agent ruling 1007).
func reservedLabelProblem(workflow, job, label string) string {
	if strings.EqualFold(label, releaseLabel) {
		// This gate reads no if:, so it cannot tell a release job's guard from
		// one a pull_request satisfies (github.event.ref is '' there, #1642).
		return "the " + releaseLabel + " label is the release pool's, which no job here runs on; a waiver does not open it"
	}
	if strings.EqualFold(label, arm64HostedRunner) {
		// #2155: the hosted arm64 runner runs ci.yml's arm64 standalone
		// suite and nothing else; a waiver names a self-hosted category,
		// which this GitHub-hosted label is not.
		if workflow == ciFile && job == arm64IntegrationJob {
			return ""
		}
		return "the " + arm64HostedRunner + " label is reserved to " + ciFile + "'s " + arm64IntegrationJob + " job whatever the waiver (#2155)"
	}
	// GitHub matches runner labels case-insensitively, so QWEN is qwen (#1642).
	owner, ok := reviewRunnerLabels[strings.ToLower(label)]
	if !ok || (workflow == reviewWorkflow && job == owner) {
		return ""
	}
	return "the " + label + " label is reserved to " + reviewWorkflow + "'s " + owner + " job whatever the waiver (Tenant Agent ruling 1007)"
}

func waiverProblem(workflow, job, comment string) string {
	_, waiver, ok := strings.Cut(comment, selfHostedWaiver)
	if !ok {
		return "its runs-on line carries no `" + selfHostedWaiver + "<category>: <reason>` waiver (owner ruling 999)"
	}
	category, reason, ok := strings.Cut(waiver, ":")
	category = strings.TrimSpace(category)
	if !ok || category == "" || strings.ContainsAny(category, " \t") {
		return "its waiver names no category; it reads `" + selfHostedWaiver + "<category>: <reason>`, the category one of " + strings.Join(append(slices.Clone(waiverCategories), credentialCategory), ", ")
	}
	switch {
	case slices.Contains(waiverCategories, category):
	case category == credentialCategory:
		if workflow != reviewWorkflow || job != reviewJob {
			return "its waiver names the credential category, which only " + reviewWorkflow + "'s " + reviewJob + " job, the Codex review, may name"
		}
	default:
		return "its waiver names the unknown category " + strconv.Quote(category) + "; the categories are " + strings.Join(append(slices.Clone(waiverCategories), credentialCategory), ", ")
	}
	if strings.TrimSpace(reason) == "" {
		return "its " + category + " waiver gives no reason"
	}
	return ""
}

// forkPREvents are the triggers whose run a fork's pull request starts.
var forkPREvents = []string{"pull_request", "pull_request_target"}

// forkSafeEvent matches a top-level `github.event_name == '<event>'` conjunct.
var forkSafeEvent = regexp.MustCompile(`^github\.event_name == '([a-z_]+)'$|^'([a-z_]+)' == github\.event_name$`)

// forkProblem: a waiver does not make fork code trusted (go-qrdb #1642's
// Codex review). In a workflow a pull_request or pull_request_target event
// triggers, a self-hosted job's if: has a top-level conjunct that keeps a
// fork's pull request off the runner: the head in this repository, an event
// that is not a pull request's, or a forge that is not github.com.
func forkProblem(triggers []string, cond string) string {
	var events []string
	for _, ev := range forkPREvents {
		if slices.Contains(triggers, ev) {
			events = append(events, ev)
		}
	}
	if len(events) == 0 {
		return ""
	}
	for _, c := range topConjuncts(cond) {
		if forkSafeConjunct(c) {
			return ""
		}
	}
	return "its workflow runs on " + strings.Join(events, " and ") + ", but its if: has no top-level `&& " + forkGuardTerm +
		"`: a fork's pull request would run its code on a persistent host, and a hardware or oversize waiver does not make fork code trusted"
}

// forkGuardTerm is the conjunct that keeps a fork's head off a self-hosted runner.
const forkGuardTerm = "github.event.pull_request.head.repo.full_name == github.repository"

// forkSafeConjunct reports whether one top-level conjunct of an if: is false
// for every fork pull request.
func forkSafeConjunct(c string) bool {
	switch c {
	case forkGuardTerm, "github.repository == github.event.pull_request.head.repo.full_name",
		"github.server_url != 'https://github.com'", "'https://github.com' != github.server_url":
		return true
	}
	m := forkSafeEvent.FindStringSubmatch(c)
	if m == nil {
		return false
	}
	return !slices.Contains(forkPREvents, m[1]+m[2])
}

// topConjuncts splits an if: at its top-level && operators, outside
// parentheses and string literals, each part lower-cased with its
// whitespace collapsed. An if: with a top-level || has no conjunct every
// run satisfies: it returns none.
func topConjuncts(cond string) []string {
	s := strings.Join(strings.Fields(strings.ToLower(cond)), " ")
	if inner, ok := strings.CutPrefix(s, "${{"); ok {
		if inner, ok = strings.CutSuffix(inner, "}}"); ok {
			s = strings.TrimSpace(inner)
		}
	}
	if s == "" {
		return nil
	}
	var parts []string
	depth, quoted, start := 0, false, 0
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '\'':
			quoted = !quoted
		case quoted:
		case s[i] == '(':
			depth++
		case s[i] == ')':
			depth--
		case depth == 0 && strings.HasPrefix(s[i:], "||"):
			return nil
		case depth == 0 && strings.HasPrefix(s[i:], "&&"):
			parts = append(parts, strings.TrimSpace(s[start:i]))
			start = i + 2
			i++
		}
	}
	return append(parts, strings.TrimSpace(s[start:]))
}

// timeoutProblems checks one job's limit: a literal number, or a matrix
// variable every one of whose values is, at most jobMinutesCeiling.
func timeoutProblems(file, name string, job runnerJob) []string {
	where := file + ": job " + name
	if job.Timeout.Kind == 0 {
		return []string{where + " has no timeout-minutes; the hosted default of 360 is over the ceiling of " + strconv.Itoa(jobMinutesCeiling)}
	}
	var values []string
	v := strings.TrimSpace(job.Timeout.Value)
	if key, ok := matrixRef(v); ok {
		values = matrixValues(job.Strategy.Matrix, key)
		if len(values) == 0 {
			return []string{where + "'s timeout-minutes is " + v + ", which no matrix entry sets"}
		}
	} else {
		values = []string{v}
	}
	var out []string
	for _, s := range values {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 || n > jobMinutesCeiling {
			out = append(out, where+"'s timeout-minutes "+strconv.Quote(s)+" is not a number of minutes from 1 to "+strconv.Itoa(jobMinutesCeiling))
		}
	}
	return out
}

// matrixRef returns K for the expression `${{ matrix.K }}`.
func matrixRef(v string) (string, bool) {
	inner, ok := strings.CutPrefix(v, "${{")
	if !ok {
		return "", false
	}
	inner, ok = strings.CutSuffix(inner, "}}")
	if !ok {
		return "", false
	}
	return strings.CutPrefix(strings.TrimSpace(inner), "matrix.")
}

// matrixValues returns every value the matrix gives key: its list, or each
// include entry's.
func matrixValues(m yaml.Node, key string) []string {
	var out []string
	for i := 0; i+1 < len(m.Content); i += 2 {
		k, v := m.Content[i].Value, m.Content[i+1]
		switch {
		case k == key && v.Kind == yaml.SequenceNode:
			for _, e := range v.Content {
				out = append(out, e.Value)
			}
		case k == "include" && v.Kind == yaml.SequenceNode:
			for _, entry := range v.Content {
				for j := 0; j+1 < len(entry.Content); j += 2 {
					if entry.Content[j].Value == key {
						out = append(out, entry.Content[j+1].Value)
					}
				}
			}
		}
	}
	return out
}

// nodeText renders a runs-on node for a message.
func nodeText(n yaml.Node) string {
	if n.Kind == yaml.ScalarNode {
		return strconv.Quote(n.Value)
	}
	b, _ := yaml.Marshal(&n)
	return strconv.Quote(strings.TrimSpace(string(b)))
}

// TestCIRunners runs runnerProblems over every workflow, and holds ci.yml to
// running on ubuntu-latest (owner rulings 999 and 1006): a floor of hosted
// jobs, so that a regression of the workflow off the hosted runner fails here
// too.

func TestCIRunners(t *testing.T) {
	files := workflowFiles(t)
	if len(files) < runnerWorkflowFloor {
		t.Fatalf("found %d workflows, under the floor of %d", len(files), runnerWorkflowFloor)
	}
	total := 0
	for _, name := range slices.Sorted(func(yield func(string) bool) {
		for n := range files {
			if !yield(n) {
				return
			}
		}
	}) {
		problems, jobs := runnerProblems(name, files[name])
		total += jobs
		for _, p := range problems {
			t.Error(p)
		}
	}
	if total < runnerJobFloor {
		t.Errorf("checked %d jobs, under the floor of %d", total, runnerJobFloor)
	}
	var wf runnerWorkflow
	if err := yaml.Unmarshal(files[ciFile], &wf); err != nil {
		t.Fatalf("parse %s: %v", ciFile, err)
	}
	hosted := 0
	for _, job := range wf.Jobs {
		// The literal hosted runner, or preflight's balanced selection
		// (ruling 1137), hosted whenever it cannot count.
		switch job.RunsOn.Value {
		case hostedRunner, gateQueueRunsOn, runnerDockerRunsOn, runnerRunsOn, ruling862RunsOn, ruling862PlainRunsOn, queueDockerRunsOn, queuePlainRunsOn:
			hosted++
		}
	}
	if hosted < hostedJobFloor {
		t.Errorf("%s has %d jobs on %s, under the floor of %d (owner rulings 999 and 1006)", ciFile, hosted, hostedRunner, hostedJobFloor)
	}
}

// TestCIPreflightRunsOn pins the runs-on of preflight and ci-gate:
// preflightRunsOn and gateQueueRunsOn exactly, CI_LIGHT_RUNNER read by no
// other job, and the withdrawn
// CI_PREFLIGHT_RUNS_ON by none.
func TestCIPreflightRunsOn(t *testing.T) {
	var wf runnerWorkflow
	if err := yaml.Unmarshal(workflowFiles(t)[ciFile], &wf); err != nil {
		t.Fatalf("parse %s: %v", ciFile, err)
	}
	job, ok := wf.Jobs["preflight"]
	if !ok {
		t.Fatalf("%s has no preflight job", ciFile)
	}
	if job.RunsOn.Value != preflightRunsOn {
		t.Errorf("preflight runs on %q, want %q", job.RunsOn.Value, preflightRunsOn)
	}
	if gate := wf.Jobs["ci-gate"].RunsOn.Value; gate != gateQueueRunsOn {
		t.Errorf("ci-gate runs on %q, want %q", gate, gateQueueRunsOn)
	}
	for name, job := range wf.Jobs {
		if name != "preflight" && name != "ci-gate" && strings.Contains(nodeText(job.RunsOn), "CI_LIGHT_RUNNER") {
			t.Errorf("job %s reads CI_LIGHT_RUNNER; only preflight and ci-gate may", name)
		}
		if strings.Contains(nodeText(job.RunsOn), "CI_PREFLIGHT_RUNS_ON") {
			t.Errorf("job %s reads the withdrawn CI_PREFLIGHT_RUNS_ON", name)
		}
	}
}

// TestCIGateHasNoToken requires `permissions: {}` on the ci-gate job. The job
// reads the results of the jobs it needs and nothing else, so its token
// carries no right, whatever the workflow grants.
func TestCIGateHasNoToken(t *testing.T) {
	var wf struct {
		Jobs map[string]struct {
			Permissions *map[string]string `yaml:"permissions"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(workflowFiles(t)[ciFile], &wf); err != nil {
		t.Fatalf("parse %s: %v", ciFile, err)
	}
	gate, ok := wf.Jobs["ci-gate"]
	if !ok {
		t.Fatalf("%s has no ci-gate job", ciFile)
	}
	if gate.Permissions == nil {
		t.Fatal("ci-gate has no permissions key, so it takes the workflow's; want permissions: {}")
	}
	if len(*gate.Permissions) != 0 {
		t.Errorf("ci-gate permissions = %v, want {}", *gate.Permissions)
	}
}

func TestCIRemovedScriptsStayRemoved(t *testing.T) {
	for _, s := range removedScripts {
		if _, err := os.Stat(filepath.Join(repoRoot(t), "scripts", s)); err == nil {
			t.Errorf("scripts/%s is back; it served the self-hosted CI DS-7377 removed", s)
		}
	}
}

func TestCIServerURLAbsentFromCI(t *testing.T) {
	// The Runner labels step (ci-template v1.47, verbatim) evaluates other
	// workflows' runs-on expressions and so names github.server_url in its
	// python; that is the lint's text, not a dependency of ci.yml on the host.
	// ci-template v1.95.0 also names it in preflight's
	// runs-on (preflightRunsOn, exact), v1.97.0 in ci-gate's
	// (gateQueueRunsOn, exact), and in the env of the step Balanced
	// runner pool (ruling 1137), which selects no self-hosted runner off
	// github.com. ci-template v1.67 names it in the env of the step Hold a
	// pull request run (v1.67), which reads the live PR on github.com only.
	// ci-template v1.78 names it in template-harness's runs-on
	// (templateHarnessRunsOn, exact), which template-harness-tests.py pins.
	// ci-template v1.81 names it in the failure-issue job's `if:`
	// (failureIssueIf, exact), which keeps the issue filing on github.com.
	// Those seven are stripped; any other server_url fails.
	body := readCIBody(t)
	if i := strings.Index(body, runnerLabelsStep); i >= 0 {
		if end := strings.Index(body[i:], "\n          PY\n"); end >= 0 {
			body = body[:i] + body[i+end:]
		}
	}
	body = strings.Replace(body, "runs-on: "+preflightRunsOn, "", 1)
	body = strings.Replace(body, "runs-on: "+gateQueueRunsOn, "", 1)
	body = strings.Replace(body, "runs-on: "+templateHarnessRunsOn, "", 1)
	body = strings.Replace(body, "\n    if: "+failureIssueIf+"\n", "\n", 1)
	for _, step := range []string{holdStep, runnerSelectStep} {
		if i := strings.Index(body, step); i >= 0 {
			if end := strings.Index(body[i:], "\n      - "); end >= 0 {
				body = body[:i] + body[i+end:]
			}
		}
	}
	if strings.Contains(body, "server_url") {
		t.Error("ci.yml names github.server_url; it runs on github.com alone, so nothing in it depends on the host")
	}
}

// runnerLabelsStep is ci-template v1.47's step that checks every workflow's
// runs-on label and waiver category together (Tenant Agent ruling 1007).
const runnerLabelsStep = "- name: Runner labels (ruling 633)\n"

// runnerLabelsTestsStep runs the Python gate's own accepting and rejecting
// cases before the gate, so CI goes red when the gate stops refusing
// (go-qrdb #1642's Codex review). This and the steps below carry ci-template
// v1.67's held-run skip.
const runnerLabelsTestsStep = "- name: Runner labels tests (go-qrdb #1642)\n        if: ${{ steps.guard.outputs.verdict != 'held' }}   # v1.67\n        run: python3 -I .github/workflows/testdata/runner-labels-tests.py\n"

func TestCIRunnerLabelsStepPresent(t *testing.T) {
	body := readCIBody(t)
	if n := strings.Count(body, runnerLabelsStep); n != 1 {
		t.Errorf("ci.yml has %d %q steps, want exactly one (ci-template v1.47, ruling 1007)", n, strings.TrimSpace(runnerLabelsStep))
	}
	tests := strings.Index(body, runnerLabelsTestsStep)
	switch {
	case tests < 0 || strings.Count(body, runnerLabelsTestsStep) != 1:
		t.Errorf("ci.yml needs exactly one step %q that runs testdata/runner-labels-tests.py", runnerLabelsTestsStep)
	case tests > strings.Index(body, runnerLabelsStep):
		t.Error("ci.yml runs the Runner labels tests after the gate; they must run before it")
	}
	const review = `REVIEW = {"codex": "credential", "qwen": "hardware"}`
	if !strings.Contains(body, review) {
		t.Errorf("ci.yml's Runner labels step lacks %q: codex and qwen must be reserved to code-review.yml with their own categories (ruling 1007)", review)
	}
}

// runnerSelectTestsStep and lanMaskTestsStep run the behavioural tests of
// the step "Balanced runner pool (ruling 1137)" and of
// scripts/ci-mask-lan.sh in preflight (Codex round 1 on #1671);
// jobOutputHandoffTestsStep runs ci-template v1.54's job-output handoff
// tests (no registry address in a job output, H1 to H5); rowJobTestsStep
// runs ci-template v1.55's Row job tests (R0 to R12); codeReviewTestsStep
// runs code-review.yml v5.12.11's template tests (#1666), which load the
// expression evaluator from code-review-v51210-tests.py; supersedeTestsStep
// runs the supersede job's cancel-step tests (#1708). The last two are steps
// of the code-review-tests job, which carries the held-run skip as its own
// `if:`, so they carry none.
const (
	runnerSelectTestsStep     = "- name: Runner select tests (go-qrdb #1671)\n        if: ${{ steps.guard.outputs.verdict != 'held' }}   # v1.67\n        run: python3 -I .github/workflows/testdata/runner-select-tests.py\n"
	lanMaskTestsStep          = "- name: LAN mask tests (go-qrdb #1671)\n        if: ${{ steps.guard.outputs.verdict != 'held' }}   # v1.67\n        run: python3 -I .github/workflows/testdata/ci-mask-lan-tests.py\n"
	jobOutputHandoffTestsStep = "- name: Job output handoff tests (ci-template v1.54)\n        if: ${{ steps.guard.outputs.verdict != 'held' }}   # v1.67\n        run: python3 -I .github/workflows/testdata/job-output-handoff-tests.py\n"
	rowJobTestsStep           = "- name: Row job tests (ci-template v1.55)\n        if: ${{ steps.guard.outputs.verdict != 'held' }}   # v1.67\n        run: python3 -I .github/workflows/testdata/row-job-tests.py\n"
	specRoadmapCheckTestsStep = "- name: SPEC and ROADMAP check tests (ci-template v1.56)\n        if: ${{ steps.guard.outputs.verdict != 'held' }}   # v1.67\n        run: python3 -I .github/workflows/testdata/spec-roadmap-check-tests.py\n"
	codeReviewTestsStep       = "- name: Code review workflow tests (v5.12.11)\n        run: python3 -I .github/workflows/testdata/code-review-v51211-tests.py\n"
	supersedeTestsStep        = "- name: Supersede job tests (#1708)\n        run: python3 -I .github/workflows/testdata/code-review-supersede-tests.py\n"
)

func TestCIRunnerSelectAndMaskTestsPresent(t *testing.T) {
	body := readCIBody(t)
	for _, step := range []string{runnerSelectTestsStep, lanMaskTestsStep, jobOutputHandoffTestsStep, rowJobTestsStep, specRoadmapCheckTestsStep, codeReviewTestsStep, supersedeTestsStep} {
		if n := strings.Count(body, step); n != 1 {
			t.Errorf("ci.yml has %d %q steps, want exactly one", n, step)
		}
	}
	for _, name := range []string{"runner-select-tests.py", "ci-mask-lan-tests.py", "job-output-handoff-tests.py", "row-job-tests.py", "spec-roadmap-check-tests.py", "code-review-v51211-tests.py", "code-review-v51210-tests.py", "code-review-supersede-tests.py"} {
		p := filepath.Join(repoRoot(t), ".github", "workflows", "testdata", name)
		if _, err := os.Stat(p); err != nil {
			t.Errorf("ci.yml runs .github/workflows/testdata/%s, which is missing: %v", name, err)
		}
	}
}

// specRoadmapCheckStep is ci-template v1.56's lint step that runs the SPEC/ROADMAP agreement check.
const specRoadmapCheckStep = "- name: SPEC and ROADMAP agree (roadmap.md §2a)\n        run: python3 -I scripts/spec-roadmap-check.py\n"

// TestCISpecRoadmapCheckInLint asserts ci.yml runs scripts/spec-roadmap-check.py once and the script is executable.
func TestCISpecRoadmapCheckInLint(t *testing.T) {
	body := readCIBody(t)
	if n := strings.Count(body, specRoadmapCheckStep); n != 1 {
		t.Errorf("ci.yml has %d %q steps, want exactly one", n, specRoadmapCheckStep)
	}
	p := filepath.Join(repoRoot(t), "scripts", "spec-roadmap-check.py")
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatalf("ci.yml runs scripts/spec-roadmap-check.py, which is missing: %v", err)
	}
	if fi.Mode().Perm()&0o111 == 0 {
		t.Errorf("scripts/spec-roadmap-check.py has mode %v, want executable", fi.Mode().Perm())
	}
}

// hostedFile is the workflow name runnerFixture is checked as: one held to
// the literal ubuntu-latest.
const hostedFile = "release.yml"

// runnerFixture is a hosted workflow that passes every rule.
const runnerFixture = `env:
  CI_CACHE_SAVE: ${{ github.event_name == 'schedule' && github.ref == 'refs/heads/main' }}
jobs:
  build:
    runs-on: ubuntu-latest
    timeout-minutes: 30
    steps:
      - if: runner.environment == 'github-hosted'
        uses: actions/cache/restore@0000000000000000000000000000000000000000 # v6
      - run: make build
      - if: ${{ !cancelled() && env.CI_CACHE_SAVE == 'true' && runner.environment == 'github-hosted' }}
        uses: actions/cache/save@0000000000000000000000000000000000000000 # v6
  legs:
    runs-on: ubuntu-latest
    timeout-minutes: ${{ matrix.minutes }}
    strategy:
      matrix:
        include:
          - leg: a
            minutes: 120
          - leg: b
            minutes: 350
    steps:
      - run: make leg
`

func TestRunnerProblems_FixtureIsValid(t *testing.T) {
	problems, jobs := runnerProblems(hostedFile, []byte(runnerFixture))
	if len(problems) != 0 || jobs != 2 {
		t.Fatalf("the fixture must pass with 2 jobs, got %d jobs: %v", jobs, problems)
	}
}

// TestRunnerProblems_CanFail mutates the fixture once per rule: a gate that
// cannot go red proves nothing.
func TestRunnerProblems_CanFail(t *testing.T) {
	cases := map[string]struct {
		file, old, new, want string
	}{
		"a self-hosted label":                     {hostedFile, "  build:\n    runs-on: ubuntu-latest", "  build:\n    runs-on: bigdisk", "not the literal ubuntu-latest"},
		"a runner list":                           {hostedFile, "  build:\n    runs-on: ubuntu-latest", "  build:\n    runs-on: [self-hosted, linux]", "not the literal ubuntu-latest"},
		"an expression":                           {hostedFile, "  build:\n    runs-on: ubuntu-latest", "  build:\n    runs-on: ${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'batch' }}", "not the literal ubuntu-latest"},
		"a job server_url split":                  {hostedFile, "    timeout-minutes: 30\n", "    timeout-minutes: 30\n    if: github.server_url != 'https://github.com'\n", "splits on github.server_url"},
		"a step server_url split":                 {"nightly.yml", "      - run: make build", "      - if: github.server_url == 'https://github.com'\n        run: make build", "splits on github.server_url"},
		"no timeout":                              {hostedFile, "    timeout-minutes: 30\n", "", "has no timeout-minutes"},
		"a timeout over the ceiling":              {hostedFile, "timeout-minutes: 30", "timeout-minutes: 351", "not a number of minutes from 1 to 350"},
		"a matrix leg over the ceiling":           {hostedFile, "minutes: 350", "minutes: 360", "not a number of minutes from 1 to 350"},
		"a matrix limit nothing sets":             {hostedFile, "timeout-minutes: ${{ matrix.minutes }}", "timeout-minutes: ${{ matrix.limit }}", "which no matrix entry sets"},
		"a cache saved on every event":            {hostedFile, "${{ !cancelled() && env.CI_CACHE_SAVE == 'true' && runner.environment == 'github-hosted' }}", "${{ !cancelled() }}", "only the nightly schedule on main saves one"},
		"a cache saved on a push":                 {hostedFile, "env.CI_CACHE_SAVE == 'true' && runner", "env.CI_PUBLISH == 'true' && runner", "only the nightly schedule on main saves one"},
		"a cache saved off hosted":                {hostedFile, " && runner.environment == 'github-hosted' }}\n        uses: actions/cache/save", " }}\n        uses: actions/cache/save", "only the nightly schedule on main saves one"},
		"a cache save widened":                    {hostedFile, "env.CI_CACHE_SAVE == 'true' && runner", "(env.CI_CACHE_SAVE == 'true' || github.event_name == 'pull_request') && runner", "only the nightly schedule on main saves one"},
		"the combined cache action":               {hostedFile, "actions/cache/restore@", "actions/cache@", "combined actions/cache"},
		"a save flag on every schedule":           {hostedFile, "github.event_name == 'schedule' && github.ref == 'refs/heads/main'", "github.event_name == 'schedule'", "env.CI_CACHE_SAVE is"},
		"a save flag on a pull request":           {hostedFile, "github.event_name == 'schedule' && github.ref == 'refs/heads/main'", "github.event_name == 'pull_request'", "env.CI_CACHE_SAVE is"},
		"a written GOMAXPROCS":                    {hostedFile, "make leg", "GOMAXPROCS=4 make leg", "GOMAXPROCS or -p count"},
		"a written -p":                            {hostedFile, "make leg", "go test -p 4 ./...", "GOMAXPROCS or -p count"},
		"a GOMAXPROCS step env":                   {hostedFile, "      - run: make leg", "      - run: make leg\n        env:\n          GOMAXPROCS: \"8\"", "sets GOMAXPROCS in a step's env"},
		"the arm64 label on another job":          {ciFile, "  build:\n    runs-on: ubuntu-latest", "  build:\n    runs-on: ubuntu-24.04-arm", "carries no `# self-hosted: <category>: <reason>` waiver"},
		"the arm64 label waived in release.yml":   {"release.yml", "  build:\n    runs-on: ubuntu-latest", "  build:\n    runs-on: ubuntu-24.04-arm   # self-hosted: hardware: a fixture reason\n    if: github.event.pull_request.head.repo.full_name == github.repository", "label is reserved to ci.yml's " + arm64IntegrationJob + " job whatever the waiver"},
		"the arm64 label waived in ci.yml":        {ciFile, "  build:\n    runs-on: ubuntu-latest", "  build:\n    runs-on: ubuntu-24.04-arm   # self-hosted: hardware: a fixture reason", "label is reserved to ci.yml's " + arm64IntegrationJob + " job whatever the waiver"},
		"a self-hosted label in ci.yml":           {ciFile, "  build:\n    runs-on: ubuntu-latest", "  build:\n    runs-on: bigdisk", "carries no `# self-hosted: <category>: <reason>` waiver"},
		"an expression with a waiver":             {ciFile, "  build:\n    runs-on: ubuntu-latest", "  build:\n    runs-on: ${{ 'bigdisk' }}  # self-hosted: oversize: a fixture reason", "not the literal ubuntu-latest nor one self-hosted label"},
		"a review label in ci.yml":                {ciFile, "  build:\n    runs-on: ubuntu-latest", "  build:\n    runs-on: codex  # self-hosted: hardware: a fixture reason", "label is reserved to code-review.yml's review job"},
		"a disk wipe on a waived job":             {hostedFile, "  build:\n    runs-on: ubuntu-latest\n    timeout-minutes: 30\n    steps:\n", "  build:\n    runs-on: gpu  # self-hosted: hardware: a fixture reason\n    timeout-minutes: 30\n    steps:\n      - run: sudo rm -rf /usr/share/dotnet\n", "wipes a hosted runner's disk"},
		"a cache restore on a pool host":          {hostedFile, "  build:\n    runs-on: ubuntu-latest\n    timeout-minutes: 30\n    steps:\n      - if: runner.environment == 'github-hosted'\n", "  build:\n    runs-on: gpu  # self-hosted: hardware: a fixture reason\n    timeout-minutes: 30\n    steps:\n      - if: always()\n", "restores a cache"},
		"a disk wipe on an overflow job":          {ciFile, "  build:\n    runs-on: ubuntu-latest\n    timeout-minutes: 30\n    steps:\n", "  build:\n    runs-on: " + runnerDockerRunsOn + "\n    timeout-minutes: 30\n    steps:\n      - run: sudo rm -rf /usr/share/dotnet\n", "wipes a hosted runner's disk"},
		"a cache restore on an overflow job":      {ciFile, "  build:\n    runs-on: ubuntu-latest\n    timeout-minutes: 30\n    steps:\n      - if: runner.environment == 'github-hosted'\n", "  build:\n    runs-on: " + runnerDockerRunsOn + "\n    timeout-minutes: 30\n    steps:\n      - if: always()\n", "restores a cache"},
		"a disk wipe on a hosted-or-overflow job": {ciFile, "  build:\n    runs-on: ubuntu-latest\n    timeout-minutes: 30\n    steps:\n", "  build:\n    runs-on: " + runnerRunsOn + "\n    timeout-minutes: 30\n    steps:\n      - run: sudo rm -rf /usr/share/dotnet\n", "wipes a hosted runner's disk"},
		"a disk wipe on preflight's runner":       {ciFile, "  build:\n    runs-on: ubuntu-latest\n    timeout-minutes: 30\n    steps:\n", "  preflight:\n    runs-on: " + preflightRunsOn + "\n    timeout-minutes: 30\n    steps:\n      - run: sudo rm -rf /usr/share/dotnet\n", "wipes a hosted runner's disk"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(runnerFixture, c.old) {
				t.Fatalf("the fixture lacks %q", c.old)
			}
			body := strings.Replace(runnerFixture, c.old, c.new, 1)
			problems, _ := runnerProblems(c.file, []byte(body))
			if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, c.want) }) {
				t.Fatalf("want a problem containing %q, got %v", c.want, problems)
			}
		})
	}
}

// TestCIOverflowJobGuardsCanFail drops the hosted-runner guard from a real
// ci.yml step of an overflow job (one whose runner-selection expression can
// land it on a pool host) and wants the gate to name the job.
func TestCIOverflowJobGuardsCanFail(t *testing.T) {
	body := string(workflowFiles(t)[ciFile])
	rules := []string{"wipes a hosted runner's disk", "restores a cache"}
	problems, _ := runnerProblems(ciFile, []byte(body))
	for _, p := range problems {
		for _, r := range rules {
			if strings.Contains(p, r) {
				t.Fatalf("%s already fails the %q rule: %s", ciFile, r, p)
			}
		}
	}
	cases := map[string]struct {
		old, new, job, want string
	}{
		"toolchain's disk wipe": {"        if: runner.environment == 'github-hosted'\n", "        if: always()\n", "toolchain", rules[0]},
		"lint's cache restore":  {"        if: ${{ steps.gocache.outputs.prefix != '' && runner.environment == 'github-hosted' }}\n        uses: actions/cache/restore@", "        if: ${{ steps.gocache.outputs.prefix != '' }}\n        uses: actions/cache/restore@", "lint", rules[1]},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			at := strings.Index(body, c.old)
			if at < 0 {
				t.Fatalf("%s lacks %q", ciFile, c.old)
			}
			job := jobAtLine(t, body, strings.Count(body[:at], "\n")+1)
			if job != c.job {
				t.Fatalf("the first %q in %s is in job %s, not %s", c.old, ciFile, job, c.job)
			}
			mutated := body[:at] + c.new + body[at+len(c.old):]
			problems, _ := runnerProblems(ciFile, []byte(mutated))
			if !slices.ContainsFunc(problems, func(p string) bool {
				return strings.Contains(p, "job "+job+" ") && strings.Contains(p, c.want)
			}) {
				t.Fatalf("want a problem naming job %s and containing %q, got %v", job, c.want, problems)
			}
		})
	}
}

// jobAtLine returns the name of the workflow job whose block holds the
// 1-based line, and fails unless that job runs on one of ci.yml's
// runner-selection expressions.
func jobAtLine(t *testing.T, body string, line int) string {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(body), &doc); err != nil || len(doc.Content) == 0 {
		t.Fatalf("parse %s: %v", ciFile, err)
	}
	var jobs *yaml.Node
	root := doc.Content[0]
	for i := 0; i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value == "jobs" {
			jobs = root.Content[i+1]
		}
	}
	if jobs == nil {
		t.Fatalf("%s has no jobs", ciFile)
	}
	name, runsOn := "", ""
	for i := 0; i+1 < len(jobs.Content); i += 2 {
		if jobs.Content[i].Line > line {
			break
		}
		name, runsOn = jobs.Content[i].Value, ""
		def := jobs.Content[i+1]
		for j := 0; j+1 < len(def.Content); j += 2 {
			if def.Content[j].Value == "runs-on" {
				runsOn = def.Content[j+1].Value
			}
		}
	}
	switch runsOn {
	case preflightRunsOn, gateQueueRunsOn, runnerDockerRunsOn, runnerRunsOn, ruling862RunsOn, ruling862PlainRunsOn, queueDockerRunsOn, queuePlainRunsOn:
	default:
		t.Fatalf("line %d of %s is in job %q, which runs on %q, not a runner-selection expression", line, ciFile, name, runsOn)
	}
	return name
}

// TestRunnerProblems_Exemptions holds the exemptions to their scope: a
// waived self-hosted label (the credential category on code-review.yml's
// review job alone), a Gitea-API job's server_url guard, and batch.yml's
// splits.
func TestRunnerProblems_Exemptions(t *testing.T) {
	label := func(job, runsOn string) string {
		return strings.Replace(runnerFixture, "  build:\n    runs-on: ubuntu-latest", "  "+job+":\n    runs-on: "+runsOn, 1)
	}
	const credential = "codex  # lab-string-ok: a fixture note # self-hosted: credential: a fixture reason"
	if p, _ := runnerProblems(reviewWorkflow, []byte(label(reviewJob, credential))); len(p) != 0 {
		t.Errorf("code-review.yml's review job keeps its credential waiver, got %v", p)
	}
	for _, c := range []struct{ file, job, runsOn string }{
		{reviewWorkflow, reviewJob, "codex"},
		{reviewWorkflow, "build", credential},
		{ciFile, reviewJob, credential},
		// The server_url route is judged by what it resolves to on
		// github.com, in code-review.yml alone and off its review job
		// (owner ruling 999, #1642, #1818).
		{reviewWorkflow, reviewJob, bigdiskFallback},
		{ciFile, "gate", bigdiskFallback},
		{hostedFile, "build", bigdiskFallback},
		{reviewWorkflow, "gate", "${{ github.server_url == 'https://github.com' && 'bigdisk' || 'ubuntu-latest' }}"},
		{reviewWorkflow, "gate", "${{ github.server_url == 'https://gitea.example' && 'ubuntu-latest' || 'bigdisk' }}"},
		{reviewWorkflow, "gate", "${{ github.server_url == 'https://github.com' && fromJSON('[\"ubuntu-latest\"]') || 'bigdisk' }}"},
		{reviewWorkflow, "gate", "bigdisk"},
		{reviewWorkflow, "gate", "${{ matrix.runner }}"},
		{reviewWorkflow, "gate", "${{ 'ubuntu-latest' }}"},
		// DS-10437: the CI Gate's bigdisk route holds only for a push to main
		// and a same-repository head; a route that also takes schedule,
		// workflow_dispatch or another branch's push to bigdisk is refused,
		// and so is the gate's route on any other job.
		{ciFile, "ci-gate", "${{ (github.event_name != 'pull_request' && github.event_name != 'pull_request_target' || github.event.pull_request.head.repo.full_name == github.repository) && fromJSON('[\"self-hosted\",\"linux\",\"x64\",\"bigdisk\"]') || 'ubuntu-latest' }}"},
		{ciFile, "build", gateRunsOn},
		// DS-10476: each ruling 862 route holds only on its own jobs.
		{ciFile, "build", ruling862RunsOn},
		{ciFile, "build", ruling862PlainRunsOn},
		{ciFile, "coverage-merge", ruling862RunsOn},
		{ciFile, "coverage", ruling862PlainRunsOn},
		// ci-template v1.95.0: preflight's expression holds on preflight alone.
		{ciFile, "build", preflightRunsOn},
		// ci-template v1.97.0: ci-gate's expression holds on ci-gate alone.
		{ciFile, "build", gateQueueRunsOn},
		{ciFile, "preflight", gateQueueRunsOn},
		{ciFile, "ci-gate", preflightRunsOn},
		{reviewWorkflow, "build", gateQueueRunsOn},
		// ci-template v1.89.0: each queue route holds only on its own jobs.
		{ciFile, "build", queueRunsOn},
		{ciFile, "preflight", queueRunsOn},
		{ciFile, "gitleaks", queueRunsOn},
		{ciFile, "queue-sweep", queueRunsOn},
		{ciFile, "build", queueDockerRunsOn},
		{ciFile, "build", queuePlainRunsOn},
		{ciFile, "gitleaks", queueDockerRunsOn},
		{reviewWorkflow, "build", queueRunsOn},
		{reviewWorkflow, "build", reviewRunsOn},
	} {
		if p, _ := runnerProblems(c.file, []byte(label(c.job, c.runsOn))); len(p) == 0 {
			t.Errorf("%s job %s on %q passed", c.file, c.job, c.runsOn)
		}
	}
	for _, job := range []string{"build", "scope", "gate", "supersede"} {
		if p, _ := runnerProblems(reviewWorkflow, []byte(label(job, bigdiskFallback))); len(p) != 0 {
			t.Errorf("code-review.yml's %s on the server_url route resolves to %s on github.com, got %v", job, hostedRunner, p)
		}
	}
	for _, job := range ruling862Jobs {
		if p, _ := runnerProblems(ciFile, []byte(label(job, ruling862RunsOn))); len(p) != 0 {
			t.Errorf("ci.yml's %s keeps its DS-10476 route, got %v", job, p)
		}
	}
	for _, job := range ruling862PlainJobs {
		if p, _ := runnerProblems(ciFile, []byte(label(job, ruling862PlainRunsOn))); len(p) != 0 {
			t.Errorf("ci.yml's %s keeps its native route, got %v", job, p)
		}
	}
	for _, route := range []struct {
		jobs   []string
		runsOn string
	}{{integrationQueueJobs, queueDockerRunsOn}, {queuePlainJobs, queuePlainRunsOn}} {
		for _, job := range route.jobs {
			if p, _ := runnerProblems(ciFile, []byte(label(job, route.runsOn))); len(p) != 0 {
				t.Errorf("ci.yml's %s keeps its ci-template v1.89.0 queue route, got %v", job, p)
			}
		}
	}
	if p, _ := runnerProblems(ciFile, []byte(label("ci-gate", gateQueueRunsOn))); len(p) != 0 {
		t.Errorf("ci.yml's ci-gate keeps its ci-template v1.97.0 merge group route, got %v", p)
	}
	if p, _ := runnerProblems(ciFile, []byte(label("ci-gate", gateRunsOn))); len(p) != 0 {
		t.Errorf("ci.yml's ci-gate keeps its DS-10437 bigdisk route, got %v", p)
	}
	// ci-template v1.80: a job calling a workflow of this repository has no
	// runs-on or timeout of its own; one calling another repository's is
	// refused.
	call := func(uses string) string {
		return strings.Replace(runnerFixture, "jobs:\n", "jobs:\n  security:\n    uses: "+uses+"\n", 1)
	}
	if p, _ := runnerProblems("nightly.yml", []byte(call(localWorkflowPrefix+"scans.yml"))); len(p) != 0 {
		t.Errorf("nightly.yml's call of scans.yml takes no runs-on or timeout, got %v", p)
	}
	if p, _ := runnerProblems("nightly.yml", []byte(call("other/repo/.github/workflows/scans.yml@0000000000000000000000000000000000000000"))); len(p) == 0 {
		t.Error("a call of another repository's workflow passed")
	}
	if p, _ := runnerProblems(ciFile, []byte(label("build", "gpu  # self-hosted: hardware: a fixture reason"))); len(p) != 0 {
		t.Errorf("a hardware waiver holds in any workflow, got %v", p)
	}
	guarded := strings.Replace(runnerFixture, "  build:\n    runs-on: ubuntu-latest", "  signal:\n    if: always() && github.server_url != 'https://github.com'\n    runs-on: ubuntu-latest", 1)
	if p, _ := runnerProblems("nightly.yml", []byte(guarded)); len(p) != 0 {
		t.Errorf("nightly.yml's signal job speaks the Gitea API and keeps its guard, got %v", p)
	}
	if p, _ := runnerProblems("release.yml", []byte(guarded)); len(p) == 0 {
		t.Error("a signal job's guard in release.yml passed; the exemption is per workflow and job")
	}
	if p, _ := runnerProblems("batch.yml", []byte(guarded)); len(p) != 0 {
		t.Errorf("batch.yml keeps its splits for its owner, got %v", p)
	}
	// automerge v13.7's restart-held keeps its exact github.com guard
	// (Tenant 22:36Z); the same if: on another job or workflow, and
	// another if: on restart-held, are refused. A multi-line guard is
	// written as the folded scalar automerge.yml carries.
	held := func(job, cond string) string {
		return strings.Replace(runnerFixture, "  build:\n    runs-on: ubuntu-latest", "  "+job+":\n    if: >-\n      "+strings.ReplaceAll(cond, "\n", "\n      ")+"\n    runs-on: ubuntu-latest", 1)
	}
	if p, _ := runnerProblems("automerge.yml", []byte(held("restart-held", restartHeldIf))); len(p) != 0 {
		t.Errorf("automerge.yml's restart-held keeps its pinned guard, got %v", p)
	}
	if p, _ := runnerProblems("pr-closed.yml", []byte(held("cancel", prClosedCancelIf))); len(p) != 0 {
		t.Errorf("pr-closed.yml's cancel keeps its pinned guard (ci-template v1.81), got %v", p)
	}
	if p, _ := runnerProblems("failure-issue.yml", []byte(held("issue", failureIssueWorkflowIf))); len(p) != 0 {
		t.Errorf("failure-issue.yml's issue keeps its pinned guard (ci-template v1.81), got %v", p)
	}
	for job, cond := range githubOnlyJobs["ci-budget.yml"] {
		if p, _ := runnerProblems("ci-budget.yml", []byte(held(job, cond))); len(p) != 0 {
			t.Errorf("ci-budget.yml's %s keeps its pinned guard (ci-budget-template v1), got %v", job, p)
		}
	}
	for _, c := range []struct{ file, job, cond string }{
		{"automerge.yml", "sweep", restartHeldIf},
		{ciFile, "restart-held", restartHeldIf},
		{"nightly.yml", "restart-held", restartHeldIf},
		{"automerge.yml", "restart-held", "github.server_url == 'https://github.com'"},
		{"automerge.yml", "restart-held", "github.server_url != 'https://github.com' && " + restartHeldIf},
		// ci-template v1.81's pins hold only on their own workflow and job.
		{"pr-closed.yml", "sweep", prClosedCancelIf},
		{ciFile, "cancel", prClosedCancelIf},
		{"failure-issue.yml", "cancel", failureIssueWorkflowIf},
		{"failure-issue.yml", "issue", prClosedCancelIf},
		// ci-budget-template v1's pins hold only on their own workflow and job.
		{"ci-budget.yml", "measure", ciBudgetReportIf},
		{"ci-budget.yml", "report", ciBudgetMeasureIf},
		{"ci-budget.yml", "sweep", ciBudgetMeasureIf},
		{ciFile, "measure", ciBudgetMeasureIf},
	} {
		if p, _ := runnerProblems(c.file, []byte(held(c.job, c.cond))); len(p) == 0 {
			t.Errorf("%s job %s with if: %q passed", c.file, c.job, c.cond)
		}
	}
}

// bigdiskStepProblems reports what in typescriptJob's steps is unsafe on a
// runner that outlives the job and forbids sudo: a checkout that leaves the
// workflow token in the checkout's git config, a step that calls sudo or
// apt, and no step that runs `make test-typescript`.
func bigdiskStepProblems(job runnerJob) []string {
	var problems []string
	runs := false
	for i, s := range job.Steps {
		if strings.HasPrefix(s.Uses, "actions/checkout@") && s.With["persist-credentials"] != "false" {
			problems = append(problems, typescriptJob+": step "+strconv.Itoa(i)+" checks out without persist-credentials: false; the token stays in the checkout's git config")
		}
		for _, l := range strings.Split(s.Run, "\n") {
			l = strings.TrimSpace(l)
			if aptOrSudo(l) {
				problems = append(problems, typescriptJob+": step "+strconv.Itoa(i)+" runs "+strconv.Quote(l)+": no sudo or apt off the hosted runner")
			}
			if l == "make "+typescriptJob {
				runs = true
			}
		}
	}
	if !runs {
		problems = append(problems, typescriptJob+": no step runs make "+typescriptJob)
	}
	return problems
}

// aptOrSudo reports whether a script line calls sudo or an apt installer.
func aptOrSudo(line string) bool {
	for _, f := range strings.Fields(line) {
		switch f {
		case "sudo", "apt", "apt-get":
			return true
		}
	}
	return strings.Contains(line, "--with-deps")
}

// makeRecipe returns the recipe lines of target in a Makefile's text.
func makeRecipe(makefile, target string) []string {
	var recipe []string
	in := false
	for _, line := range strings.Split(makefile, "\n") {
		switch {
		case strings.HasPrefix(line, target+":"):
			in = true
		case in && strings.HasPrefix(line, "\t"):
			recipe = append(recipe, line)
		case in:
			return recipe
		}
	}
	return recipe
}

func TestCIBigdiskJobLeavesNoCredentialAndRunsNoApt(t *testing.T) {
	var wf struct {
		Jobs map[string]runnerJob `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(workflowFiles(t)["ci.yml"], &wf); err != nil {
		t.Fatalf("parse ci.yml: %v", err)
	}
	job, ok := wf.Jobs[typescriptJob]
	if !ok {
		t.Fatalf("ci.yml has no job %s", typescriptJob)
	}
	for _, p := range bigdiskStepProblems(job) {
		t.Error(p)
	}

	b, err := os.ReadFile(filepath.Join(repoRoot(t), "Makefile"))
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	recipe := makeRecipe(string(b), typescriptJob)
	if len(recipe) == 0 {
		t.Fatalf("Makefile has no recipe for %s", typescriptJob)
	}
	for _, line := range recipe {
		if aptOrSudo(line) {
			t.Errorf("Makefile's %s recipe calls sudo or apt: %q", typescriptJob, line)
		}
	}
}

func TestBigdiskStepProblems_CanFail(t *testing.T) {
	const checkout = "      - uses: actions/checkout@0000000000000000000000000000000000000000\n"
	const safe = "        with:\n          persist-credentials: false\n"
	runs := "      - run: make " + typescriptJob + "\n"
	cases := []struct {
		name  string
		steps string
		want  bool
	}{
		{"valid", checkout + safe + runs, false},
		{"checkout with no with", checkout + runs, true},
		{"checkout with persist-credentials: true", checkout + "        with:\n          persist-credentials: true\n" + runs, true},
		{"checkout with another with key only", checkout + "        with:\n          fetch-depth: 0\n" + runs, true},
		{"no make step", checkout + safe, true},
		{"make of another target", checkout + safe + "      - run: make test\n", true},
		{"an apt install", checkout + safe + "      - run: |\n          sudo apt-get install -y libgtk-3-dev\n" + runs, true},
		{"a browser with its deps", checkout + safe + "      - run: npx playwright install --with-deps chromium\n" + runs, true},
	}
	for _, tc := range cases {
		var job runnerJob
		if err := yaml.Unmarshal([]byte("steps:\n"+tc.steps), &job); err != nil {
			t.Fatalf("%s: parse: %v", tc.name, err)
		}
		p := bigdiskStepProblems(job)
		if got := len(p) != 0; got != tc.want {
			t.Errorf("%s: problems %v, want a problem: %v", tc.name, p, tc.want)
		}
	}
}

// TestWaiverProblem holds the waiver to its format and categories (owner
// rulings 999 and 1006).
func TestWaiverProblem(t *testing.T) {
	cases := []struct {
		name, workflow, job, comment, want string
	}{
		{"hardware", ciFile, "build", "# self-hosted: hardware: the GPU host", ""},
		{"oversize", ciFile, "build", "# self-hosted: oversize: 40 GB of disk, measured", ""},
		{"after another note", reviewWorkflow, "review-opencode", "# CUSTOMIZE: a note # self-hosted: hardware: the GPU host", ""},
		{"credential on the Codex review job", reviewWorkflow, reviewJob, "# lab-string-ok: a note # self-hosted: credential: the reviewer token", ""},
		{"credential on another job", reviewWorkflow, "review-opencode", "# self-hosted: credential: the reviewer token", "only code-review.yml's review job"},
		{"credential in another workflow", ciFile, reviewJob, "# self-hosted: credential: the reviewer token", "only code-review.yml's review job"},
		{"no category", ciFile, "build", "# self-hosted: the GPU host", "names no category"},
		{"empty category", ciFile, "build", "# self-hosted: : the GPU host", "names no category"},
		{"unknown category", ciFile, "build", "# self-hosted: speed: it is faster", "unknown category \"speed\""},
		{"empty reason", ciFile, "build", "# self-hosted: hardware:", "gives no reason"},
		{"blank reason", ciFile, "build", "# self-hosted: oversize:   ", "gives no reason"},
		{"no waiver", ciFile, "build", "", "carries no"},
		{"another comment only", reviewWorkflow, reviewJob, "# lab-string-ok: a note", "carries no"},
		{"the bare marker", ciFile, "build", "# self-hosted:", "carries no"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := waiverProblem(c.workflow, c.job, c.comment)
			switch {
			case c.want == "" && got != "":
				t.Fatalf("waiverProblem(%q, %q, %q) = %q, want none", c.workflow, c.job, c.comment, got)
			case c.want != "" && !strings.Contains(got, c.want):
				t.Fatalf("waiverProblem(%q, %q, %q) = %q, want one containing %q", c.workflow, c.job, c.comment, got, c.want)
			}
		})
	}
}

// TestReviewLabelsReserved holds the review-only runner labels to their
// code-review.yml jobs whatever the waiver category (Tenant Agent ruling
// 1007): a hardware or oversize waiver does not open codex or qwen to
// another job or workflow.
func TestReviewLabelsReserved(t *testing.T) {
	cases := []struct {
		name, file, job, runsOn string
		fail                    bool
	}{
		{"ci.yml on codex", ciFile, "build", "codex  # self-hosted: hardware: a fixture reason", true},
		{"ci.yml on qwen", ciFile, "build", "qwen  # self-hosted: hardware: a fixture reason", true},
		{"nightly.yml on qwen, oversize", "nightly.yml", "build", "qwen  # self-hosted: oversize: a fixture reason", true},
		{"another review job on codex", reviewWorkflow, "summary", "codex  # self-hosted: hardware: a fixture reason", true},
		{"review-opencode on codex", reviewWorkflow, "review-opencode", "codex  # self-hosted: hardware: a fixture reason", true},
		{"the Codex review on codex", reviewWorkflow, reviewJob, "codex  # self-hosted: credential: the reviewer token", false},
		{"review-opencode on qwen", reviewWorkflow, "review-opencode", "qwen  # self-hosted: hardware: a fixture reason", false},
		{"ci.yml on another label", ciFile, "build", "gpu  # self-hosted: hardware: a fixture reason", false},
		// GitHub matches runner labels case-insensitively (#1642).
		{"a non-review job on QWEN", reviewWorkflow, "build", "QWEN  # self-hosted: hardware: a fixture reason", true},
		{"ci.yml on Codex", ciFile, "build", "Codex  # self-hosted: hardware: a fixture reason", true},
		{"review on QWEN", reviewWorkflow, reviewJob, "QWEN  # self-hosted: hardware: a fixture reason", true},
		{"review-opencode on QWEN", reviewWorkflow, "review-opencode", "QWEN  # self-hosted: hardware: a fixture reason", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			body := "on: push\njobs:\n  " + c.job + ":\n    runs-on: " + c.runsOn + "\n    timeout-minutes: 30\n    steps:\n      - run: make build\n"
			problems, jobs := runnerProblems(c.file, []byte(body))
			if jobs != 1 {
				t.Fatalf("the fixture parsed to %d jobs, want 1: %v", jobs, problems)
			}
			reserved := slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, "reserved to") })
			runsOn := slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, "job "+c.job+" runs on ") })
			switch {
			case c.fail && !reserved:
				t.Fatalf("want a problem naming the label reserved to its review job, got %v", problems)
			case !c.fail && runsOn:
				t.Fatalf("want no runs-on problem, got %v", problems)
			}
		})
	}
}

// TestReleaseLabelRefused holds the release label shut whatever the waiver:
// this gate reads no if:, so a waived release job guarded by
// `github.event.ref == ”` would run on a pull_request, whose payload has no
// top-level ref (#1642).
func TestReleaseLabelRefused(t *testing.T) {
	cases := []struct{ name, file, on, runsOn string }{
		{"ci.yml, hardware waiver, empty event.ref guard", ciFile, "pull_request", "release  # self-hosted: hardware: a fixture reason"},
		{"release.yml, oversize waiver, pull_request_target", hostedFile, "pull_request_target", "release  # self-hosted: oversize: a fixture reason"},
		{"upper case on push", "nightly.yml", "push", "RELEASE  # self-hosted: hardware: a fixture reason"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			body := "on: " + c.on + "\njobs:\n  pub:\n    if: ${{ github.event.ref == '' }}\n    runs-on: " + c.runsOn + "\n    timeout-minutes: 30\n    steps:\n      - run: make build\n"
			problems, jobs := runnerProblems(c.file, []byte(body))
			if jobs != 1 {
				t.Fatalf("the fixture parsed to %d jobs, want 1: %v", jobs, problems)
			}
			if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, "the "+releaseLabel+" label") }) {
				t.Fatalf("want a problem refusing the %s label, got %v", releaseLabel, problems)
			}
		})
	}
}

// TestForkIsolation: a hardware or oversize waiver does not make fork code
// trusted (go-qrdb #1642's Codex review). A waived self-hosted job in a
// workflow a pull_request or pull_request_target event triggers keeps a
// fork's pull request off its runner: a top-level conjunct of its if:
// requires a head in this repository, a non-PR event, or another forge.
func TestForkIsolation(t *testing.T) {
	const steps = "    timeout-minutes: 30\n    steps:\n      - run: gh pr checkout \"$PR\" && make test\n"
	fixture := func(on, cond string) string {
		body := "on: " + on + "\njobs:\n  gpu:\n"
		if cond != "" {
			body += "    if: " + cond + "\n"
		}
		return body + "    runs-on: gpu  # self-hosted: hardware: the GPU bench\n" + steps
	}
	refused := []struct{ name, body string }{
		{"pull_request_target, no if, checks out the PR head", fixture("pull_request_target", "")},
		{"pull_request, no if", fixture("pull_request", "")},
		{"pull_request and push, no if", fixture("[pull_request, push]", "")},
		{"pull_request_target, a label guard alone", fixture("pull_request_target", "contains(github.event.pull_request.labels.*.name, 'gpu')")},
		{"pull_request, the head guard under a top-level ||", fixture("pull_request", "github.event.pull_request.head.repo.full_name == github.repository || github.event_name == 'pull_request'")},
		{"pull_request, the head guard negated", fixture("pull_request", "github.event.pull_request.head.repo.full_name != github.repository")},
		{"pull_request, an event guard naming pull_request_target", fixture("pull_request", "github.event_name == 'pull_request_target'")},
		{"pull_request, the head guard inside a parenthesised ||", fixture("pull_request", "${{ (github.event.pull_request.head.repo.full_name == github.repository || true) && true }}")},
	}
	for _, c := range refused {
		t.Run("refused/"+c.name, func(t *testing.T) {
			problems, jobs := runnerProblems("gpu.yml", []byte(c.body))
			if jobs != 1 {
				t.Fatalf("the fixture parsed to %d jobs, want 1: %v", jobs, problems)
			}
			if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, "fork") }) {
				t.Fatalf("want a fork-isolation problem, got %v", problems)
			}
		})
	}
	passed := []struct{ name, file, body string }{
		{"push only, no if", "gpu.yml", fixture("push", "")},
		{"pull_request, the head guard", "gpu.yml", fixture("pull_request", "github.event.pull_request.head.repo.full_name == github.repository")},
		{"pull_request_target, the head guard reversed, folded with another term", "gpu.yml", fixture("pull_request_target", "${{ github.event.pull_request.state == 'open'\n      && github.repository == github.event.pull_request.head.repo.full_name }}")},
		{"pull_request and push, a push guard", "gpu.yml", fixture("[pull_request, push]", "github.event_name == 'push' && github.ref == 'refs/heads/main'")},
		// code-review.yml's review-opencode job: Gitea only.
		{"pull_request, another forge only", reviewWorkflow, fixture("pull_request", "needs.x.outputs.y == 'z' && github.server_url != 'https://github.com'")},
	}
	for _, c := range passed {
		t.Run("passed/"+c.name, func(t *testing.T) {
			problems, jobs := runnerProblems(c.file, []byte(c.body))
			if jobs != 1 || len(problems) != 0 {
				t.Fatalf("want 1 job and no problem, got %d jobs: %v", jobs, problems)
			}
		})
	}
}

func TestMatrixRef(t *testing.T) {
	for in, want := range map[string]string{"${{ matrix.minutes }}": "minutes", "${{matrix.x}}": "x"} {
		if got, ok := matrixRef(in); !ok || got != want {
			t.Errorf("matrixRef(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
	for _, in := range []string{"120", "${{ env.MINUTES }}", "matrix.minutes"} {
		if _, ok := matrixRef(in); ok {
			t.Errorf("matrixRef(%q) took it for a matrix variable", in)
		}
	}
}
