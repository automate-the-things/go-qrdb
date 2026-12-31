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

// CI runs in two tiers (#674; handbook sdlc.md §5a, devops.md §1/§5/§8a; the
// pattern is go-quicraft#294), and a third for the soak. The PR tier runs on
// every event; the full tier runs on every event but a workflow_dispatch off
// main and a docs-only pull request, a non-draft pull request included
// (ci-template v1.41's CI_FULL_TIER; `ci:full` selects no tier); the
// nightly tier runs on schedule and workflow_dispatch only (v1.24); ci.yml's
// nightly schedule is the one scheduler (ruling 135, restored under ruling
// 216(1), nightly under ruling 633); m433 forbids host cron and timers, not
// this trigger. CI Gate
// stays the one required check, and it passes a skipped job only when the job
// is tagged `full` or `nightly` and the run did not select that tier. The code
// tier (DS-3160) runs on every event but a docs-only or a web-only pull
// request, and the gate passes its skip only when the preflight job said
// docs-only (DOCS_ONLY true) or web-only (WEB_ONLY true). The web tier
// (test-typescript; owner order via the Tenant Agent 20:53Z 11-30) runs on
// every event but a docs-only pull request, and the gate passes its skip
// only when DOCS_ONLY is true. A push to main whose files are all
// documentation (ci-template v1.87.0) runs only the docs checks: preflight
// says so (DOCS_PUSH true), and the gate then passes the skipped code, web and
// full jobs and the skipped toolchain, lint-gates and code-review-tests.
//
// Every property below is one edit from going false without anything else
// noticing:
//
//   - a job tagged `full` whose `if:` differs from CI_FULL_TIER, or a
//     FULL_TIER that is not CI_FULL_TIER, so the gate excuses a skip in a run
//     that should have executed it;
//   - a job tagged `nightly` whose `if:` differs from NIGHTLY, the same way;
//   - a job tagged `code` whose `if:` is not exactly codeTierIf, that does not
//     need preflight and integration-image, or a DOCS_ONLY that is not preflight' docs_only output;
//   - a job tagged `web` whose `if:` is not exactly webTierIf, a web job
//     tagged code or pr, or a WEB_ONLY that is not preflight's web_only output;
//   - a PR-tier job that gains an `if:`, so it skips on some event and either
//     fails the gate there or, if retagged, stops gating pull requests;
//   - a job missing from the gate's needs or check lines (fail-open);
//   - a PR-tier job that needs a code, full-tier or nightly one, or a code
//     job that needs a full-tier or nightly one, and so skips with it;
//   - a pull_request trigger with `labeled`, so every label change starts a
//     run that cancels the PR's run in progress (#853);
//   - ci.yml without its concurrency block (on main a group per event and
//     commit, so no main run cancels another, DS-3465; a literal
//     cancel-in-progress, Company Agent m701);
//   - any other pull_request workflow without the ref-keyed concurrency group
//     whose cancel-in-progress spares main (devops.md §9, ci-template
//     v1.22.1), or any workflow but ci.yml regaining a
//     `schedule:` (ruling 135: ci.yml's in-template trigger is the one
//     scheduler, restored under Company Agent ruling 216(1), nightly under
//     ruling 633; the owner ruling of 2026-10-11 and m433 forbid host cron
//     and timers, which stay banned).
//
// The gate's own shell is executed, not read: TestCIGateScriptHonoursTheTiers
// runs ci-gate's step under bash with each combination of results.

import (
	"context"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	// fullTierEventIf is the full tier's event condition (ci-template v1.41,
	// ruling 742 (2), #1708 item 3): every event, a non-draft pull request
	// included, but a workflow_dispatch off main. ci.yml's env evaluates it
	// into CI_FULL_TIER, which the full-tier steps read. ci-template v1.67
	// (Tenant Agent order 2026-12-01 18:17Z, replacing 742 (2)): a
	// pull_request run is the fast tier unless the PR is labelled ci:full;
	// the merge_group run is the full tier.
	fullTierEventIf = "(github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/main') && (github.event_name != 'pull_request' || contains(github.event.pull_request.labels.*.name, 'ci:full'))"

	// fullTierIf is the condition every full-tier job carries: the event
	// condition and the code tier's, so a docs-only pull request skips the
	// full jobs as it skips the code jobs. A job-level `if:` cannot read env,
	// so each full-tier job repeats it.
	fullTierIf = fullTierEventIf + " && " + codeTierIf

	// fullTierToolchainIf (mf2192a) is fullTierIf for a full-tier job that
	// runs in the toolchain image alone: code_paths for it_image.
	fullTierToolchainIf = fullTierEventIf + " && " + codeTierToolchainIf

	// integrationTierIf is the full-tier condition an integration-* job
	// carries from ci-template v1.76 (item 412): the full tier's, plus
	// preflight's integration_paths, so a ci:full pull request with no
	// changed file matching INTEGRATION_PATTERN skips the integration jobs.
	integrationTierIf = fullTierEventIf + " && needs.preflight.outputs.docs_only != 'true' && needs.preflight.outputs.web_only != 'true' && needs.preflight.outputs.integration_paths != 'false' && needs." + codeTierImageJob + ".outputs.it_image != ''"

	// integrationJobPrefix names the jobs that carry integrationTierIf.
	integrationJobPrefix = "integration-"

	// fullTierGateEnv is ci-gate's FULL_TIER: the workflow's CI_FULL_TIER on
	// every run but a docs-only or a web-only pull request, whose full-job
	// skips it excuses.
	fullTierGateEnv = "${{ env.CI_FULL_TIER == 'true' && needs.preflight.outputs.docs_only != 'true' && needs.preflight.outputs.web_only != 'true' }}"

	// fullLabelEnv is ci.yml's CI_FULL_LABEL (v1.41): `ci:full` on a pull
	// request turns off the docs-only path; it selects no tier. preflight's
	// diff step reads it, never CI_FULL_TIER, or every PR would lose the
	// docs-only path.
	fullLabelEnv = "${{ contains(github.event.pull_request.labels.*.name, 'ci:full') }}"

	// docsOnlyDiffTest is the line of preflight's diff step that opens the
	// docs-only path.
	docsOnlyDiffTest = `if [ "$EVENT" = pull_request ] && [ "$CI_FULL_LABEL" != true ]; then`

	// nightlyIf is the `if:` of every nightly job (v1.24) and ci-gate's
	// NIGHTLY, spelled as ci.yml spells both.
	nightlyIf = "${{ github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' }}"

	// nightlyOrPathIf is the `if:` of a clusterproof-tier job: one the
	// nightly events run and a pull request changing its own files also runs
	// (#1619: clusterproof-soak, selected by preflight's clusterproof
	// output). Its skip is excused only when neither the nightly events nor
	// preflight select it, and a run on the PR must succeed like any other.
	nightlyOrPathIf = "github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' || (github.event_name == 'pull_request' && needs.preflight.outputs.clusterproof == 'true')"

	// conformanceIf is the `if:` of etcd-conformance (#2209), nightlyOrPathIf
	// on preflight's conformance output; conformanceResultIf is its result
	// job's, which also runs after a failed leg, to publish the failure.
	conformanceIf       = "github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' || (github.event_name == 'pull_request' && needs.preflight.outputs.conformance == 'true')"
	conformanceResultIf = "!cancelled() && (" + conformanceIf + ")"

	// codeTierIf is the `if:` of every code-tier job (DS-3160), spelled
	// exactly so: every event but a docs-only pull request. docs_only is
	// false off pull_request and on ci:full, so a code job runs on main,
	// dispatch and ci:full. ci-template v1.29.2 (ruling 239(8)): a job gated
	// on a preflight output also tests an output the image build step sets, so
	// it also reads codeTierImageJob's it_image, empty on a docs-only PR; an
	// `if:` that read only the preflight output left such a job skipped
	// unstarted on a pull_request. A web-only pull request (owner order via
	// the Tenant Agent 20:53Z 11-30) skips the code jobs too.
	// templateHarnessIf is template-harness's `if:` (ci-template v1.78,
	// pinned by template-harness-tests.py): where the image job runs.
	templateHarnessIf = "needs.preflight.outputs.verdict == 'run' && needs.preflight.outputs.docs_only != 'true'"
	codeTierIf        = "needs.preflight.outputs.docs_only != 'true' && needs.preflight.outputs.web_only != 'true' && needs." + codeTierImageJob + ".outputs.it_image != ''"

	// webTierIf is the `if:` of every web-tier job (test-typescript): every
	// event but a docs-only pull request, a web-only one included. It tested
	// codeTierImageJob's toolchain_image, set on every run (v1.29.2), until
	// ci-template v1.85.0: a web-tier job reads no image, so it needs
	// changesJob alone and tests preflight's verdict `run`, where
	// codeTierImageJob ran (it waited 13 minutes for an
	// image it never loaded).
	// ci-template v1.86.0: it also skips a pull request under the merge queue
	// that does not touch the sdkts component (preflight's components,
	// ",all," on every other run). The web component (the console front end)
	// moved to the qrdb-console repository (#2351).
	webTierIf = "needs.preflight.outputs.docs_only != 'true' && needs.preflight.outputs.verdict == 'run' && " +
		"(contains(needs.preflight.outputs.components, ',sdkts,') || " +
		"contains(needs.preflight.outputs.components, ',all,'))"

	// webOnlyGateEnv is ci-gate's WEB_ONLY: the preflight job's web_only.
	webOnlyGateEnv = "${{ needs.preflight.outputs.web_only }}"

	// docsPushGateEnv is ci-gate's DOCS_PUSH (ci-template v1.87.0): true on a
	// push to main whose files are all documentation, which runs only the docs
	// checks. preflight decides it; an empty output reads as false.
	docsPushGateEnv = "${{ needs.preflight.outputs.docs_push == 'true' }}"

	// codeTierImageJob is the job that builds the images and whose output
	// every code-tier `if:` tests, so every code-tier job needs it.
	codeTierImageJob = "integration-image"

	// codeTierToolchainJob (mf2192a, #2192) is the job that resolves or
	// builds the toolchain image. A code-tier job that runs in the toolchain
	// image alone needs it, never codeTierImageJob, and carries
	// codeTierToolchainIf: preflight's code_paths stands in for it_image,
	// which is empty exactly when codeTierImageJob skips on code_paths
	// false, a docs-only or a web-only pull request.
	codeTierToolchainJob = "toolchain"
	codeTierToolchainIf  = "needs.preflight.outputs.docs_only != 'true' && needs.preflight.outputs.web_only != 'true' && needs.preflight.outputs.code_paths != 'false'"

	// codeTierGateEnv is ci-gate's DOCS_ONLY: the preflight job's output.
	codeTierGateEnv = "${{ needs.preflight.outputs.docs_only }}"

	// clusterproofGateEnv is ci-gate's CLUSTERPROOF (#1619): the preflight
	// job's clusterproof output, true on a PR that selects the cluster proof.
	clusterproofGateEnv = "${{ needs.preflight.outputs.clusterproof }}"

	// conformanceGateEnv is ci-gate's CONFORMANCE (#2209): preflight's
	// conformance output, true on a PR that selects the etcd conformance run.
	conformanceGateEnv = "${{ needs.preflight.outputs.conformance }}"

	// changesJob decides whether a pull request is docs-only; every code
	// job needs it, or its `if:` reads nothing.
	changesJob = "preflight"

	tierPR           = "pr"
	tierCode         = "code"
	tierWeb          = "web"
	tierFull         = "full"
	tierNightly      = "nightly"
	tierClusterproof = "clusterproof"
	tierConformance  = "conformance"
	// tierPull (ci-template v1.55) is a job that runs on a ready pull
	// request only, the Row job: CI Gate excuses its skip off pull_request.
	tierPull = "pull"

	// tierPublish (mf2192a, #2192) is the publish job's: it runs on a push
	// to main alone, so ci-gate excuses its skip on every other run and
	// fails it when it skips on one (CI_PUBLISH). publishTierIf is the
	// push-to-main term its `if:` carries.
	tierPublish   = "publish"
	publishTierIf = "github.event_name == 'push' && github.ref == 'refs/heads/main'"

	// pullTierIf is a pull job's `if:` and pullTierGateEnv ci-gate's PULL.
	// v1.67: never on a held run (preflight's verdict `held`).
	pullTierIf      = "${{ github.event_name == 'pull_request' && !github.event.pull_request.draft && needs.preflight.outputs.verdict != 'held' }}"
	pullTierGateEnv = "${{ github.event_name == 'pull_request' }}"

	// ciGateJob is the one required check.
	ciGateJob = "ci-gate"

	// depsBumpDispatchIf keeps ci.yml's deps-bump-dispatch job to the
	// nightly schedule run on main (ruling 640).
	depsBumpDispatchIf = "${{ github.event_name == 'schedule' && github.ref == 'refs/heads/main' && !github.event.pull_request.draft }}"

	// refKeyedGroup is devops.md §9b's concurrency group: per workflow and
	// per ref, so a branch supersedes only itself.
	refKeyedGroup = "${{ github.workflow }}-${{ github.ref }}"

	// cancelOffMain is ci-template v1.22.1's cancel-in-progress (devops.md
	// §9): a PR ref's newer run cancels the older, a run on main never is.
	cancelOffMain = "${{ github.ref != 'refs/heads/main' }}"

	// ciWorkflowName is the one workflow on ci-template v1.25's concurrency block
	// (Company Agent m701, m857); every other pull_request workflow keeps the
	// v1.22.1 pair above.
	ciWorkflowName = "ci.yml"

	// mainKeyedGroup is ci.yml's concurrency group (ci-template v1.53, ruling
	// 1087, with v1.61's main-push group): a PR ref is one group, so a newer
	// push to a PR cancels that PR's older run. A push to main is grouped by its
	// sha, main-push-{sha} (v1.61, adopted with v1.62 by the Tenant Agent's
	// order of 2026-11-27 18:13Z), so no main push cancels another; any other
	// event on main keeps main-{event} with no sha. A schedule run is tested
	// first and keeps schedule-{repository} (ci-template v1.29.3, ruling
	// 255(10)/(11)(c)), so a repository has one schedule run at a time.
	mainKeyedGroup = "${{ github.workflow }}-${{ github.event_name == 'schedule' && format('schedule-{0}', github.repository) || github.ref == 'refs/heads/main' && github.event_name == 'push' && format('main-push-{0}', github.sha) || github.ref == 'refs/heads/main' && format('main-{0}', github.event_name) || github.ref }}"

	// cancelPROnly is ci-template v1.81's cancel-in-progress: true on a pull
	// request only, false on a push, merge_group and schedule, so none of
	// those is ever cancelled (a cancelled schedule run would open no failure
	// issue). It replaces v1.23's literal `true`, kept only for Gitea 1.27.1,
	// which never released go-qrdb main runs 57063 and 57200 under an
	// expression; Gitea is retired (ruling 688).
	cancelPROnly = "${{ github.event_name != 'push' && github.event_name != 'merge_group' && github.event_name != 'schedule' }}"

	// failureIssueJob is ci-template v1.81's failure-issue job: it calls
	// failure-issue.yml after CI Gate, outside it, on a schedule run only.
	failureIssueJob = "failure-issue"

	// failureIssueIf is that job's `if:`, verbatim from the handbook
	// template: always() so it sees a failed run, github.com only, and the
	// schedule event alone (never pull_request, merge_group, push or
	// dispatch).
	failureIssueIf = "${{ always() && github.server_url == 'https://github.com' && github.event_name == 'schedule' }}"
)

// outsideGate names the ci.yml jobs ci-gate does not require, each with
// the exact `if:` that confines it. deps-bump-dispatch (ruling 640) checks
// nothing: it dispatches deps-bump.yml from the nightly schedule run on
// main. It cannot be a nightly-tier job: that tier also runs on
// workflow_dispatch, and deps-bump.yml dispatches ci.yml on row/1708-maintenance,
// so the two would dispatch each other.
//
// failure-issue (ci-template v1.81) needs every job, CI Gate included, and
// only reports a failed schedule run as an issue; it gates nothing, and a
// job that needs ci-gate cannot be in ci-gate's needs.
//
// ci-template v1.86.0: queue-sweep cancels a merge_group run's superseded
// group runs and checks nothing; affected-audit judges the day's
// selections on the nightly schedule, not this run.
var outsideGate = map[string]string{
	"deps-bump-dispatch": depsBumpDispatchIf,
	failureIssueJob:      failureIssueIf,
	queueSweepJob:        queueSweepIf,
	affectedAuditJob:     affectedAuditIf,
	// #2155: the standalone suite on arm64 is not a required check; it
	// runs on the full tier, under integration-standalone's own if:.
	arm64IntegrationJob: arm64IntegrationIf,
}

// arm64IntegrationIf is integration-standalone-arm64's if:, integration-standalone's
// full-tier trigger (#2155).
const arm64IntegrationIf = "${{ ((github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/main') && " +
	"(github.event_name != 'pull_request' || contains(github.event.pull_request.labels.*.name, 'ci:full')) && " +
	"needs.preflight.outputs.docs_only != 'true' && needs.preflight.outputs.web_only != 'true' && " +
	"needs.preflight.outputs.integration_paths != 'false' && needs.integration-image.outputs.it_image != '') && " +
	"!github.event.pull_request.draft }}"

// queueSweepJob and affectedAuditJob are ci-template v1.86.0's jobs outside
// the gate; queueSweepIf and affectedAuditIf are their `if:`s: the
// merge_group event alone, and the schedule event alone under the merge
// queue. Neither ever runs on a pull request.
const (
	queueSweepJob    = "queue-sweep"
	affectedAuditJob = "affected-audit"
	queueSweepIf     = "${{ github.event_name == 'merge_group' }}"
	affectedAuditIf  = "${{ !cancelled() && github.event_name == 'schedule' && needs.preflight.result == 'success' && " +
		"needs.preflight.outputs.verdict == 'run' && vars.CI_MERGE_QUEUE == 'true' && " +
		"(needs.coverage.result == 'success' || needs.coverage.result == 'failure') }}"
)

// scheduleAllowed names the workflows allowed a `schedule:`. ci.yml carries
// ci-template v1.27.0's cron, nightly here (ciSchedule), the one scheduler under ruling 135,
// restored under Company Agent ruling 216(1) (Software DS-3913) and nightly
// under ruling 633 (owner decision 219(a): GitHub Actions schedule triggers
// are allowed for CI soak and fuzz); the owner ruling of 2026-10-11 and m433
// forbid host cron and timers, which stay banned, not this trigger.
// nightly.yml runs on its own 04:45 UTC schedule by owner order
// (go-qrdb#1683), which supersedes the 2026-10-11 rule for Nightly only.
// codeql.yml runs its weekly scan on schedule by the handbook's
// codeql-template (v1.1 under ci-template v1.81; v1.2 under ruling 1878),
// whose failure-issue job runs on that schedule alone.
var scheduleAllowed = map[string]bool{
	ciWorkflowName: true,
	"nightly.yml":  true,
	"codeql.yml":   true,
}

// prTierJobs, codeTierJobs, fullTierJobs, nightlyTierJobs and fullTierJob pin
// the split itself, not just its consistency: moving a job between tiers is a
// deliberate edit to this file. integration-features (featureJob) is one job
// with a matrix leg per feature; ci-gate reads its aggregate result. preflight
// (v1.24) is PR tier: it decides whether a pull request is docs-only, and lint
// and image need it. lint, lint-gates (v1.27.0) and preflight stay PR tier
// because make lint-gates and make check-public-releasable read docs too; image (#1046),
// the unit-suite jobs (coverage, test-clusterproof, test-etcdconformance, coverage-fts and
// test-tags, ruling 211) build and test nothing a docs-only or web-only
// pull request changes (DS-3160; owner order via the Tenant Agent 20:53Z
// 11-30). test-typescript is the web tier: it tests what a web-only pull
// request changes and skips only on a docs-only one. clusterproof-soak
// (#1619) is its own clusterproof tier: the nightly events run it, and so
// does a pull request preflight selects, whose skip the gate must not excuse.
// The etcd conformance jobs (#2209) are the conformance tier, selected the
// same way by their own preflight output.
var (
	prTierJobs           = []string{changesJob, "lint", "lint-gates", "code-review-tests"}
	webTierJobs          = []string{"test-typescript"}
	codeTierJobs         = []string{"image", "lint-sweeps", "coverage", "coverage-merge", "test-clusterproof", "test-etcdconformance", "coverage-fts", "test-tags", featureClusterJob, templateHarnessJob}
	fullTierJobs         = []string{"integration-standalone", featureJob, fipsJob}
	nightlyTierJobs      = []string{"soak"}
	clusterproofTierJobs = []string{"clusterproof-soak"}
	conformanceTierJobs  = []string{conformanceImageJob, conformanceJob, conformanceResultJob}
)

// conformanceJob is the etcd conformance matrix (#2209), conformanceResultJob
// the job that publishes its verdicts and conformanceImageJob the one that
// builds the image every leg loads.
const (
	conformanceImageJob  = "etcd-conformance-image"
	conformanceJob       = "etcd-conformance"
	conformanceResultJob = "etcd-conformance-result"
)

// fipsJob runs the unit suites under GODEBUG=fips140=only (#20,
// docs/seal/fips140-mode.md).
const fipsJob = "fips"

// fullTierJob reports whether a job must be in the full tier. Every
// integration job is, however the Integration stage is split, and so is trivy
// (devops.md §8a: `trivy fs` runs in the full tier or nightly, not per PR),
// and so is fips: it reruns both unit suites under the FIPS module, which no
// pull request's budget holds.
func fullTierJob(name string) bool {
	// integration-cluster (#1749) is the one integration job in the code
	// tier: every pull request forms a Raft cluster before it merges.
	if name == featureClusterJob {
		return false
	}
	// integration-image (mf2192a) builds the image the integration jobs
	// load; it is a code-tier job, not an integration suite.
	if name == codeTierImageJob {
		return false
	}
	return strings.HasPrefix(name, "integration") || name == "trivy" || name == fipsJob
}

// prTriggerTypes are the pull_request activity types ci.yml must declare.
// `labeled` is deliberately absent (#853): Gitea maps every label change to it,
// so each `task:*` or `code-review` change started a run that cancelled the
// PR's run in progress. `ready_for_review` starts the run when a draft, which
// runs no CI, is marked ready (ci-template v1.35.3).
var prTriggerTypes = []string{"opened", "synchronize", "reopened", "ready_for_review"}

// checkLine matches one call of ci-gate's check function:
// `check <job> "$RESULT_X" <tier>`.
var checkLine = regexp.MustCompile(`(?m)^\s*check\s+(\S+)\s+"\$(\w+)"\s*([^\s#]*)\s*(?:#.*)?$`)

// needsResult matches the expression a RESULT_ variable must carry.
var needsResult = regexp.MustCompile(`^\$\{\{\s*needs\.([A-Za-z0-9_-]+)\.result\s*\}\}$`)

// gateCheck is one parsed check line of ci-gate.
type gateCheck struct {
	envVar string
	tier   string
}

// gateScript returns ci-gate's checking step: the one whose run defines the
// check function.
func gateScript(wf ciWorkflow) (run string, env map[string]string, ok bool) {
	gate, found := wf.Jobs[ciGateJob]
	if !found {
		return "", nil, false
	}
	for _, s := range gate.Steps {
		if strings.Contains(s.Run, "check()") {
			return s.Run, s.Env, true
		}
	}
	return "", nil, false
}

// gateChecks parses the check lines of ci-gate's script, keyed by job.
func gateChecks(run string) map[string]gateCheck {
	out := map[string]gateCheck{}
	for _, m := range checkLine.FindAllStringSubmatch(run, -1) {
		out[m[1]] = gateCheck{envVar: m[2], tier: m[3]}
	}
	return out
}

// ciWorkflow is the slice of ci.yml the tier rules read.
type ciWorkflow struct {
	Jobs map[string]struct {
		If    string    `yaml:"if"`
		Uses  string    `yaml:"uses"`
		Needs yaml.Node `yaml:"needs"`
		Steps []struct {
			If  string            `yaml:"if"`
			Run string            `yaml:"run"`
			Env map[string]string `yaml:"env"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
	On  yaml.Node         `yaml:"on"`
	Env map[string]string `yaml:"env"`
}

// tierCondition is a job's `if:` as the tier checks read it: without the
// draft skip, which is not a tier.
func tierCondition(cond string) string {
	c, _ := withoutPRProvenSkip(withoutDraftSkip(cond))
	if c == "("+heldSkipCondition+")" || c == heldSkipCondition ||
		c == "("+proofSkipCondition+")" || c == proofSkipCondition ||
		c == "("+prProvenRunCondition+")" || c == prProvenRunCondition {
		return ""
	}
	return c
}

// docsPushIfs is the `if:` (as tierCondition returns it) of each PR-tier job a
// docs-only push to main changes (ci-template v1.87.0). Three jobs skip there,
// and ci-gate excuses exactly those three by name; lint runs without the
// toolchain image, for its docs steps. Every other PR-tier job carries no
// tier condition at all.
var docsPushIfs = map[string]string{
	"toolchain":         "(" + prProvenRunCondition + ") && !github.event.pull_request.draft && needs.preflight.outputs.docs_push != 'true'",
	"lint-gates":        prProvenSkipCondition + " && !github.event.pull_request.draft && needs.preflight.outputs.docs_push != 'true'",
	"code-review-tests": "(" + heldSkipCondition + ") && !github.event.pull_request.draft && needs.preflight.outputs.docs_push != 'true'",
	"lint":              "!cancelled() && needs.preflight.result == 'success' && (needs.toolchain.result == 'success' || needs.preflight.outputs.docs_push == 'true')",
}

// prProvenSkipCondition is ci-template v1.80's merge_group skip: a fast-tier
// job does not run again on a merge_group run whose tree the queued pull
// request's own run already proved green (verdict `pr-proven`). It selects
// no tier; ci-gate excuses the skip only for the jobs it names in
// PR_PROVEN_JOBS (prProvenProblems).
const prProvenSkipCondition = "needs.preflight.outputs.verdict != 'pr-proven'"

// prProvenRunCondition is docker-build's v1.80 form of proofSkipCondition: it
// also runs on verdict `pr-proven`, since the full tier still needs its
// images there.
const prProvenRunCondition = "needs.preflight.outputs.verdict == 'run' || needs.preflight.outputs.verdict == 'pr-proven'"

// withoutPRProvenSkip strips the v1.80 pr-proven skip from a condition the
// draft skip is already off, in the two forms ci.yml writes it:
// `(<tier>) && <skip>` and, on a PR-tier job, `<skip> && <draft skip>`. It
// reports whether the skip was there.
func withoutPRProvenSkip(c string) (string, bool) {
	if c == prProvenSkipCondition || c == prProvenSkipCondition+" && "+draftSkipCondition {
		return "", true
	}
	// withoutDraftSkip leaves `(X) && <skip> && <draft skip>` whole: its
	// parenthesised form wants `(X) && <draft skip>`.
	s, ok := strings.CutSuffix(strings.TrimSuffix(c, " && "+draftSkipCondition), " && "+prProvenSkipCondition)
	if !ok {
		return c, false
	}
	if inner, ok := strings.CutPrefix(s, "("); ok {
		if inner, ok := strings.CutSuffix(inner, ")"); ok {
			return inner, true
		}
	}
	return s, true
}

// prProvenProblems holds ci-template v1.80's pr-proven skip to the fast
// tier: a job that carries the skip must be one ci-gate excuses by name in
// PR_PROVEN_JOBS, every name there must be a pr-, code- or web-tier job of
// ci.yml, and no full, pull, nightly or clusterproof job may carry the skip
// or be named (the merge_group run is the only run of the full tier).
func prProvenProblems(wf ciWorkflow, env map[string]string, checks map[string]gateCheck) []string {
	var problems []string
	excused := strings.Fields(env["PR_PROVEN_JOBS"])
	fast := []string{tierPR, tierCode, tierWeb}
	for _, name := range excused {
		if _, found := wf.Jobs[name]; !found {
			problems = append(problems, ciGateJob+"'s PR_PROVEN_JOBS names "+name+", which is not a job in ci.yml")
			continue
		}
		if c, found := checks[name]; !found || !slices.Contains(fast, c.tier) {
			problems = append(problems, ciGateJob+"'s PR_PROVEN_JOBS names "+name+", tagged "+strconv.Quote(checks[name].tier)+
				": only a pr-, code- or web-tier job may skip on a pr-proven merge_group run")
		}
	}
	names := slices.Sorted(maps.Keys(wf.Jobs))
	for _, name := range names {
		_, skips := withoutPRProvenSkip(withoutDraftSkip(wf.Jobs[name].If))
		if !skips {
			continue
		}
		if !slices.Contains(excused, name) {
			problems = append(problems, "job "+name+" skips on verdict pr-proven but "+ciGateJob+
				"'s PR_PROVEN_JOBS does not name it: the gate would fail every pr-proven merge_group run")
		}
		if c, found := checks[name]; found && !slices.Contains(fast, c.tier) {
			problems = append(problems, "job "+name+" is tagged "+c.tier+" and skips on verdict pr-proven: "+
				"the merge_group run is the only run of that tier")
		}
	}
	return problems
}

// heldSkipCondition is ci-template v1.67's held-run skip: like the draft
// skip, it selects no tier (a held pull request run skips every job).
const heldSkipCondition = "needs.preflight.outputs.verdict != 'held'"

// proofSkipCondition is docker-build's ci-template v1.72 skip: it runs only
// on verdict `run`, so a held run and a push to main proven by a green
// merge_group run skip it. It selects no tier either.
const proofSkipCondition = "needs.preflight.outputs.verdict == 'run'"

// readCIBody reads ci.yml.
func readCIBody(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", ciWorkflowName))
	if err != nil {
		t.Fatalf("read ci.yml: %v", err)
	}
	return string(b)
}

func parseWorkflow(t *testing.T, body string) ciWorkflow {
	t.Helper()
	var wf ciWorkflow
	if err := yaml.Unmarshal([]byte(body), &wf); err != nil {
		t.Fatalf("parse workflow fixture: %v", err)
	}
	return wf
}

// needsList returns the job names a `needs:` declares, in either the
// scalar or the sequence spelling.
func needsList(n yaml.Node) []string {
	switch n.Kind {
	case yaml.ScalarNode:
		return []string{n.Value}
	case yaml.SequenceNode:
		out := make([]string, 0, len(n.Content))
		for _, c := range n.Content {
			out = append(out, c.Value)
		}
		return out
	default:
		return nil
	}
}

// onTriggers returns the event names a workflow's top-level `on:` declares,
// whichever of the three shapes the workflow spells it in: a mapping
// (`on: {push: ..., pull_request: ...}`), a sequence (`on: [push,
// pull_request]`), or a single scalar (`on: push`).
func onTriggers(n yaml.Node) []string {
	switch n.Kind {
	case yaml.ScalarNode:
		return []string{n.Value}
	case yaml.SequenceNode:
		out := make([]string, 0, len(n.Content))
		for _, c := range n.Content {
			out = append(out, c.Value)
		}
		return out
	case yaml.MappingNode:
		out := make([]string, 0, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			out = append(out, n.Content[i].Value)
		}
		return out
	default:
		return nil
	}
}

// prTypes returns the activity types ci.yml's pull_request trigger declares.
func prTypes(on yaml.Node) []string {
	if on.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(on.Content); i += 2 {
		if on.Content[i].Value != "pull_request" {
			continue
		}
		pr := on.Content[i+1]
		for j := 0; pr.Kind == yaml.MappingNode && j+1 < len(pr.Content); j += 2 {
			if pr.Content[j].Value == "types" {
				return needsList(*pr.Content[j+1])
			}
		}
	}
	return nil
}

// ciTierProblems validates wf's tiers against ci-gate and returns one message
// per violation, so the real gate can report them all and the self-test can
// prove each one reddens.
func ciTierProblems(wf ciWorkflow) []string {
	var problems []string

	types := prTypes(wf.On)
	for _, want := range prTriggerTypes {
		if !slices.Contains(types, want) {
			problems = append(problems, "ci.yml's pull_request trigger does not list type "+want+
				" (has "+strings.Join(types, ",")+")")
		}
	}
	if slices.Contains(types, "labeled") {
		problems = append(problems, "ci.yml's pull_request trigger lists type labeled (has "+
			strings.Join(types, ",")+"): every label change would start a run that cancels the PR's run in progress (#853)")
	}

	run, env, ok := gateScript(wf)
	if !ok {
		return append(problems, "ci.yml has no "+ciGateJob+" step defining check(): the tiers have no gate")
	}
	if got := wf.Env["CI_FULL_LABEL"]; got != fullLabelEnv {
		problems = append(problems, "ci.yml's CI_FULL_LABEL is "+strconv.Quote(got)+", not "+fullLabelEnv+
			": preflight's diff step would read no ci:full label")
	}
	diffStep := false
	for _, s := range wf.Jobs[changesJob].Steps {
		// ci-template v1.67's guard step (guardStepName, env HOLD) also tests
		// `[ "$EVENT" = pull_request ]`, to hold a run; it is not the diff step.
		if !strings.Contains(s.Run, `[ "$EVENT" = pull_request ]`) || s.Env["HOLD"] != "" {
			continue
		}
		diffStep = true
		if !strings.Contains(s.Run, docsOnlyDiffTest) || strings.Contains(s.Run, "CI_FULL_TIER") {
			problems = append(problems, changesJob+"'s diff step does not read CI_FULL_LABEL alone ("+
				strconv.Quote(docsOnlyDiffTest)+"): on CI_FULL_TIER every pull request would lose the docs-only path")
		}
	}
	if !diffStep {
		problems = append(problems, changesJob+" has no diff step testing "+strconv.Quote(`[ "$EVENT" = pull_request ]`)+
			": docs_only would never be true")
	}
	if got := wf.Env["CI_FULL_TIER"]; got != "${{ "+fullTierEventIf+" }}" {
		problems = append(problems, "ci.yml's CI_FULL_TIER is "+strconv.Quote(got)+
			", not the full-tier condition: the steps it gates and the gate's FULL_TIER would disagree with the jobs' `if:`")
	}
	if got := env["FULL_TIER"]; got != fullTierGateEnv {
		problems = append(problems, ciGateJob+"'s FULL_TIER is "+strconv.Quote(got)+", not "+fullTierGateEnv+
			": the gate would excuse skips the jobs' `if:` does not produce")
	}
	if got := env["NIGHTLY"]; got != nightlyIf {
		problems = append(problems, ciGateJob+"'s NIGHTLY is "+strconv.Quote(got)+
			", not the nightly condition: the gate would excuse skips the nightly jobs' `if:` does not produce")
	}
	if got := env["CLUSTERPROOF"]; got != clusterproofGateEnv {
		problems = append(problems, ciGateJob+"'s CLUSTERPROOF is "+strconv.Quote(got)+", not "+clusterproofGateEnv+
			": the gate would excuse a skipped clusterproof soak preflight selected")
	}
	if got := env["CONFORMANCE"]; got != conformanceGateEnv {
		problems = append(problems, ciGateJob+"'s CONFORMANCE is "+strconv.Quote(got)+", not "+conformanceGateEnv+
			": the gate would excuse a skipped etcd conformance run preflight selected")
	}
	if got := env["DOCS_ONLY"]; got != codeTierGateEnv {
		problems = append(problems, ciGateJob+"'s DOCS_ONLY is "+strconv.Quote(got)+", not "+codeTierGateEnv+
			": the gate would excuse skips the code jobs' `if:` does not produce")
	}
	if got := env["WEB_ONLY"]; got != webOnlyGateEnv {
		problems = append(problems, ciGateJob+"'s WEB_ONLY is "+strconv.Quote(got)+", not "+webOnlyGateEnv+
			": the gate would excuse skips the code jobs' `if:` does not produce on a web-only pull request")
	}
	if got := env["DOCS_PUSH"]; got != docsPushGateEnv {
		problems = append(problems, ciGateJob+"'s DOCS_PUSH is "+strconv.Quote(got)+", not "+docsPushGateEnv+
			": the gate would excuse skips preflight did not select")
	}

	checks := gateChecks(run)
	gateNeeds := needsList(wf.Jobs[ciGateJob].Needs)
	tierOf := map[string]string{}
	problems = append(problems, prProvenProblems(wf, env, checks)...)

	names := make([]string, 0, len(wf.Jobs))
	for name := range wf.Jobs {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		if name == ciGateJob {
			continue
		}
		job := wf.Jobs[name]
		if want, outside := outsideGate[name]; outside {
			if job.If != want {
				problems = append(problems, "job "+name+" is outside "+ciGateJob+" but its `if:` is "+
					strconv.Quote(job.If)+", not "+strconv.Quote(want))
			}
			continue
		}
		if !slices.Contains(gateNeeds, name) {
			problems = append(problems, ciGateJob+" does not list "+name+
				" in needs: a job that can pass and is not required is a fail-open gate")
		}
		c, found := checks[name]
		if !found {
			problems = append(problems, ciGateJob+" has no check line for "+name+
				": its result would never fail the gate")
			continue
		}
		if m := needsResult.FindStringSubmatch(env[c.envVar]); m == nil || m[1] != name {
			problems = append(problems, ciGateJob+" checks "+name+" through $"+c.envVar+
				", which is "+strconv.Quote(env[c.envVar])+", not ${{ needs."+name+".result }}")
		}
		tierOf[name] = c.tier
		switch c.tier {
		case tierFull:
			wantIf := fullTierIf
			imageJob := codeTierImageJob
			if strings.HasPrefix(name, integrationJobPrefix) {
				wantIf = integrationTierIf
			} else if tierCondition(job.If) == fullTierToolchainIf {
				// mf2192a: a full-tier job that runs in the toolchain image
				// alone (fips) needs toolchain, never the integration build.
				wantIf, imageJob = fullTierToolchainIf, codeTierToolchainJob
				if slices.Contains(needsList(job.Needs), codeTierImageJob) {
					problems = append(problems, "full-tier job "+name+" reads code_paths but needs "+codeTierImageJob+
						": a toolchain-only job would wait for the integration image build (mf2192a)")
				}
			}
			if tierCondition(job.If) != wantIf {
				problems = append(problems, "job "+name+" is tagged full in "+ciGateJob+
					" but its `if:` is "+strconv.Quote(tierCondition(job.If))+", not the full-tier condition")
			}
			for _, dep := range []string{changesJob, imageJob} {
				if !slices.Contains(needsList(job.Needs), dep) {
					problems = append(problems, "full-tier job "+name+" does not need "+dep+
						": its `if:` would read none of its outputs")
				}
			}
			if slices.Contains(prTierJobs, name) {
				problems = append(problems, "job "+name+" is a PR-tier job tagged full: it would stop "+
					"gating pull requests")
			}
		case tierPR:
			if want, ok := docsPushIfs[name]; ok {
				if got := tierCondition(job.If); got != want {
					problems = append(problems, "job "+name+" is PR tier but its `if:` is "+strconv.Quote(got)+
						", not ci-template v1.87.0's "+strconv.Quote(want))
				}
			} else if tierCondition(job.If) != "" {
				problems = append(problems, "job "+name+" is PR tier but carries `if: "+tierCondition(job.If)+
					"`: a PR-tier job must run on every event, and "+ciGateJob+" fails it when skipped")
			}
			if fullTierJob(name) {
				problems = append(problems, "job "+name+" is tagged pr but belongs to the full tier "+
					"(every integration job, trivy and fips, devops.md §8a)")
			}
			if slices.Contains(codeTierJobs, name) {
				problems = append(problems, "job "+name+" is a code-tier job tagged pr: "+ciGateJob+
					" would fail every docs-only pull request that skips it")
			}
			if slices.Contains(webTierJobs, name) {
				problems = append(problems, "job "+name+" is a web-tier job tagged pr: "+ciGateJob+
					" would fail every docs-only pull request that skips it")
			}
		case tierCode:
			if name == templateHarnessJob {
				// ci-template v1.78 (DS-11253): template-harness-tests.py H0
				// pins this job's `if:` and needs verbatim (it runs where the
				// image job runs, verdict run and not docs-only) and its gate
				// line as code. It skips on a docs-only pull request, which
				// the code tier excuses, and runs on a web-only one, which the
				// code tier would excuse but which never skips it.
				if tierCondition(job.If) != templateHarnessIf {
					problems = append(problems, "job "+name+" is tagged code in "+ciGateJob+
						" but its `if:` is "+strconv.Quote(tierCondition(job.If))+", not ci-template v1.78's "+strconv.Quote(templateHarnessIf))
				}
				if needs := needsList(job.Needs); len(needs) != 1 || needs[0] != changesJob {
					problems = append(problems, "job "+name+" needs "+strings.Join(needs, ",")+
						", not "+changesJob+" alone (ci-template v1.78)")
				}
				break
			}
			cond := tierCondition(job.If)
			switch {
			case name == codeTierImageJob:
				// mf2192a: the integration image build itself skips where
				// the code tier does, on preflight's outputs alone.
				if want := "(" + prProvenRunCondition + ") && " + codeTierToolchainIf; cond != want &&
					cond != want+" && "+draftSkipCondition {
					problems = append(problems, "job "+name+" is the integration image build but its `if:` is "+
						strconv.Quote(cond)+", not ("+prProvenRunCondition+") && "+codeTierToolchainIf)
				}
			case cond == codeTierToolchainIf:
				if !slices.Contains(needsList(job.Needs), codeTierToolchainJob) {
					problems = append(problems, "code-tier job "+name+" does not need "+codeTierToolchainJob+
						": it would load no toolchain image")
				}
				if slices.Contains(needsList(job.Needs), codeTierImageJob) {
					problems = append(problems, "code-tier job "+name+" reads code_paths but needs "+codeTierImageJob+
						": a toolchain-only job would wait for the integration image build (mf2192a)")
				}
			case cond == codeTierIf:
				if !slices.Contains(needsList(job.Needs), codeTierImageJob) {
					problems = append(problems, "code-tier job "+name+" does not need "+codeTierImageJob+
						": its `if:` would read no it_image output")
				}
			default:
				problems = append(problems, "job "+name+" is tagged code in "+ciGateJob+
					" but its `if:` is "+strconv.Quote(cond)+", not the code-tier condition "+strconv.Quote(codeTierIf)+
					" or the toolchain-only one "+strconv.Quote(codeTierToolchainIf))
			}
			if !slices.Contains(needsList(job.Needs), changesJob) {
				problems = append(problems, "code-tier job "+name+" does not need "+changesJob+
					": its `if:` would read no docs_only output")
			}
			if slices.Contains(prTierJobs, name) || fullTierJob(name) {
				problems = append(problems, "job "+name+" is a PR-tier or full-tier job tagged code: it would "+
					"stop gating docs-only pull requests or main")
			}
			if slices.Contains(webTierJobs, name) {
				problems = append(problems, "job "+name+" is a web-tier job tagged code: "+ciGateJob+
					" would excuse its skip on a web-only pull request, which it must test")
			}
		case tierWeb:
			if tierCondition(job.If) != webTierIf {
				problems = append(problems, "job "+name+" is tagged web in "+ciGateJob+
					" but its `if:` is "+strconv.Quote(tierCondition(job.If))+", not the web-tier condition "+strconv.Quote(webTierIf))
			}
			if !slices.Contains(needsList(job.Needs), changesJob) {
				problems = append(problems, "web-tier job "+name+" does not need "+changesJob+
					": its `if:` would read no docs_only output")
			}
			for _, img := range []string{codeTierImageJob, codeTierToolchainJob} {
				if slices.Contains(needsList(job.Needs), img) {
					problems = append(problems, "web-tier job "+name+" needs "+img+
						": it reads no image, so it would wait for the image build for nothing (ci-template v1.85.0)")
				}
			}
			if slices.Contains(prTierJobs, name) || fullTierJob(name) {
				problems = append(problems, "job "+name+" is a PR-tier or full-tier job tagged web: it would "+
					"stop gating docs-only pull requests or main")
			}
		case tierNightly:
			if tierCondition(job.If) != withoutDraftSkip(nightlyIf) {
				problems = append(problems, "job "+name+" is tagged nightly in "+ciGateJob+
					" but its `if:` is "+strconv.Quote(tierCondition(job.If))+", not the nightly condition")
			}
			if slices.Contains(prTierJobs, name) || fullTierJob(name) {
				problems = append(problems, "job "+name+" is a PR-tier or full-tier job tagged nightly: it would "+
					"stop gating pull requests or main")
			}
		case tierPull:
			if job.If != pullTierIf {
				problems = append(problems, "job "+name+" is tagged pull in "+ciGateJob+
					" but its `if:` is "+strconv.Quote(job.If)+", not "+strconv.Quote(pullTierIf))
			}
			if got := env["PULL"]; got != pullTierGateEnv {
				problems = append(problems, ciGateJob+"'s PULL is "+strconv.Quote(got)+", not "+pullTierGateEnv+
					": the gate would excuse skips the pull jobs' `if:` does not produce")
			}
			if slices.Contains(prTierJobs, name) || slices.Contains(codeTierJobs, name) || fullTierJob(name) {
				problems = append(problems, "job "+name+" is a PR-, code- or full-tier job tagged pull: it would "+
					"stop gating main")
			}
		case tierClusterproof:
			if tierCondition(job.If) != nightlyOrPathIf {
				problems = append(problems, "job "+name+" is tagged clusterproof in "+ciGateJob+
					" but its `if:` is "+strconv.Quote(tierCondition(job.If))+", not the nightly-or-preflight condition")
			}
			if !slices.Contains(needsList(job.Needs), changesJob) {
				problems = append(problems, "clusterproof-tier job "+name+" does not need "+changesJob+
					": its `if:` would read no clusterproof output")
			}
			if slices.Contains(prTierJobs, name) || fullTierJob(name) {
				problems = append(problems, "job "+name+" is a PR-tier or full-tier job tagged clusterproof: it would "+
					"stop gating pull requests or main")
			}
		case tierConformance:
			want := conformanceIf
			if name == conformanceResultJob {
				want = conformanceResultIf
			}
			if got := tierCondition(job.If); got != want {
				problems = append(problems, "job "+name+" is tagged conformance in "+ciGateJob+
					" but its `if:` is "+strconv.Quote(got)+", not "+strconv.Quote(want))
			}
			if !slices.Contains(needsList(job.Needs), changesJob) {
				problems = append(problems, "conformance-tier job "+name+" does not need "+changesJob+
					": its `if:` would read no conformance output")
			}
			if name == conformanceResultJob && !slices.Contains(needsList(job.Needs), conformanceJob) {
				problems = append(problems, "job "+name+" does not need "+conformanceJob+": it would publish before the legs report")
			}
			if slices.Contains(prTierJobs, name) || fullTierJob(name) {
				problems = append(problems, "job "+name+" is a PR-tier or full-tier job tagged conformance: it would "+
					"stop gating pull requests or main")
			}
		case tierPublish:
			if !strings.Contains(job.If, publishTierIf) {
				problems = append(problems, "job "+name+" is tagged publish in "+ciGateJob+
					" but its `if:` lacks "+strconv.Quote(publishTierIf)+": it would push off main")
			}
			for _, dep := range []string{codeTierToolchainJob, codeTierImageJob} {
				if !slices.Contains(needsList(job.Needs), dep) {
					problems = append(problems, "publish-tier job "+name+" does not need "+dep+
						": it would push no image that job built")
				}
			}
		default:
			problems = append(problems, "job "+name+"'s check line in "+ciGateJob+" has tier "+
				strconv.Quote(c.tier)+"; want pr, code, web, full, pull, nightly, clusterproof, conformance or publish")
		}
	}

	for name := range checks {
		if _, found := wf.Jobs[name]; !found {
			problems = append(problems, ciGateJob+" checks "+name+", which is not a job in ci.yml")
		}
	}

	// A job may need one that runs on every run it does; never one that can
	// skip where it must run, or it skips with it and the gate fails. A PR-tier
	// job runs on every run, a web-tier job on every run but a docs-only pull
	// request, a code-tier job on every run but a docs-only or web-only pull
	// request, so a PR-tier job needs no web, code, full or nightly job, a
	// web-tier job no code, full or nightly one and a code-tier job no full
	// or nightly one.
	narrower := map[string][]string{
		tierPR:   {tierWeb, tierCode, tierFull, tierPull, tierNightly, tierClusterproof, tierConformance, tierPublish},
		tierWeb:  {tierCode, tierFull, tierPull, tierNightly, tierClusterproof, tierConformance, tierPublish},
		tierCode: {tierFull, tierPull, tierNightly, tierClusterproof, tierConformance, tierPublish},
	}
	for _, name := range names {
		for _, dep := range needsList(wf.Jobs[name].Needs) {
			if t := tierOf[dep]; slices.Contains(narrower[tierOf[name]], t) {
				problems = append(problems, tierOf[name]+"-tier job "+name+" needs "+t+"-tier job "+dep)
			}
		}
	}
	// #1860: the integration jobs (one feature group per integration-features job,
	// integration-cluster, integration-standalone) start on the image alone;
	// none waits on a web-tier job, which a web-only pull request runs and
	// they skip.
	for _, name := range names {
		if !strings.HasPrefix(name, "integration-") {
			continue
		}
		for _, dep := range needsList(wf.Jobs[name].Needs) {
			if tierOf[dep] == tierWeb {
				problems = append(problems, "integration job "+name+" needs web-tier job "+dep+
					": the per-feature integration jobs wait on nothing but the image (#1860)")
			}
		}
	}
	return problems
}

func readCIWorkflow(t *testing.T) ciWorkflow {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatalf("read ci.yml: %v", err)
	}
	return parseWorkflow(t, string(b))
}

// TestCIGateTiersMatchTheJobs pins the two tiers to the gate.
func TestCIGateTiersMatchTheJobs(t *testing.T) {
	wf := readCIWorkflow(t)
	for _, p := range ciTierProblems(wf) {
		t.Error(p)
	}
	// Discovery floor: every assertion above is inside a loop, and a loop
	// over nothing reports success.
	run, _, ok := gateScript(wf)
	if !ok {
		t.Fatalf("ci.yml has no %s step defining check()", ciGateJob)
	}
	checks := gateChecks(run)
	tiers := map[string]int{}
	for _, c := range checks {
		tiers[c.tier]++
	}
	if tiers[tierPR] < len(prTierJobs) || tiers[tierCode] < len(codeTierJobs) || tiers[tierWeb] < len(webTierJobs) ||
		tiers[tierFull] < len(fullTierJobs) || tiers[tierNightly] < len(nightlyTierJobs) ||
		tiers[tierClusterproof] < len(clusterproofTierJobs) {
		t.Fatalf("%s tags %d jobs pr, %d code, %d web, %d full, %d nightly and %d clusterproof; want at least %d, %d, %d, %d, %d and %d: either "+
			"the parse found too little to check or a pinned job left its tier", ciGateJob, tiers[tierPR],
			tiers[tierCode], tiers[tierWeb], tiers[tierFull], tiers[tierNightly], tiers[tierClusterproof], len(prTierJobs), len(codeTierJobs),
			len(webTierJobs), len(fullTierJobs), len(nightlyTierJobs), len(clusterproofTierJobs))
	}
	for tier, names := range map[string][]string{tierPR: prTierJobs, tierCode: codeTierJobs, tierWeb: webTierJobs, tierFull: fullTierJobs,
		tierNightly: nightlyTierJobs, tierClusterproof: clusterproofTierJobs, tierConformance: conformanceTierJobs} {
		for _, name := range names {
			if _, found := wf.Jobs[name]; !found {
				t.Errorf("%s-tier job %s is not in ci.yml", tier, name)
			}
			if got := checks[name].tier; got != tier {
				t.Errorf("job %s is tagged %q in %s, want %q", name, got, ciGateJob, tier)
			}
		}
	}
}

// TestConformanceSuitesAreRunAndReported holds etcd-conformance (#2209) to the
// suites the workflow names: each but `versions`, which is the pin check
// alone, has a step of its own that runs its make target, and the report step
// reads that step's outcome. A suite without them would be a leg that runs no
// test.
func TestConformanceSuitesAreRunAndReported(t *testing.T) {
	wf := readCIWorkflow(t)
	var suites []string
	for suite := range strings.SplitSeq(wf.Env["CONFORMANCE_SUITES"], ",") {
		if suite != "versions" {
			suites = append(suites, suite)
		}
	}
	for _, want := range []string{"cluster", "storage", "compaction"} {
		if !slices.Contains(suites, want) {
			t.Errorf("CONFORMANCE_SUITES %q lacks %s", wf.Env["CONFORMANCE_SUITES"], want)
		}
	}
	steps := wf.Jobs[conformanceJob].Steps
	for _, suite := range suites {
		ran, reported := false, false
		outcome := "${{ steps." + suite + ".outcome }}"
		for _, s := range steps {
			if s.If == "matrix.suite == '"+suite+"'" && strings.Contains(s.Run, "make etcd-conformance-"+suite+" ") {
				ran = true
			}
			if name := strings.ToUpper(suite); s.Env[name] == outcome && strings.Contains(s.Run, suite+") ran=$"+name+";") {
				reported = true
			}
		}
		if !ran {
			t.Errorf("no step of %s runs make etcd-conformance-%s for suite %s", conformanceJob, suite, suite)
		}
		if !reported {
			t.Errorf("the report step of %s does not read the outcome of suite %s", conformanceJob, suite)
		}
	}
}

// tierFixture is a minimal ci.yml with one job per tier, wired correctly.
// Each case of TestCITierProblems_CanFail breaks exactly one property.
const tierFixture = `
on:
  push:
    branches: [main]
  pull_request:
    branches: [main]
    types: [opened, synchronize, reopened, ready_for_review]
  workflow_dispatch:
env:
  CI_FULL_TIER: ${{ ` + fullTierEventIf + ` }}
  CI_FULL_LABEL: ` + fullLabelEnv + `
jobs:
  build:
    steps:
      - run: make build
  preflight:
    steps:
      - run: |
          docs_only=false
          ` + docsOnlyDiffTest + `
            docs_only=true
          fi
          echo "docs_only=$docs_only"
          echo "web_only=$web_only"
  test-tags:
    if: ` + codeTierIf + `
    needs: [preflight, integration-image]
    steps:
      - run: make test-tags
  test-typescript:
    if: ` + webTierIf + `
    needs: [preflight]
    steps:
      - run: make test-typescript
  integration-x:
    if: ` + integrationTierIf + `
    needs: [preflight, integration-image]
    steps:
      - run: make integration-test-x
  fips:
    if: ` + fullTierIf + `
    needs: [preflight, integration-image]
    steps:
      - run: make test
  soak-x:
    if: ` + nightlyIf + `
    needs: [build]
    steps:
      - run: make soak-x
  cp-x:
    if: ` + nightlyOrPathIf + `
    needs: [preflight]
    steps:
      - run: make cp-x
  etcd-conformance:
    if: ` + conformanceIf + `
    needs: [preflight]
    steps:
      - run: make cf-x
  etcd-conformance-result:
    if: ${{ ` + conformanceResultIf + ` }}
    needs: [preflight, etcd-conformance]
    steps:
      - run: make cf-result
  ci-gate:
    if: always()
    needs: [test-typescript, cp-x, etcd-conformance, etcd-conformance-result, build, fips, preflight, test-tags, integration-x, soak-x]
    steps:
      - env:
          RESULT_BUILD: ${{ needs.build.result }}
          RESULT_FIPS: ${{ needs.fips.result }}
          RESULT_PREFLIGHT: ${{ needs.preflight.result }}
          RESULT_TEST_TAGS: ${{ needs.test-tags.result }}
          RESULT_TEST_TYPESCRIPT: ${{ needs.test-typescript.result }}
          RESULT_INTEGRATION_X: ${{ needs.integration-x.result }}
          RESULT_SOAK_X: ${{ needs.soak-x.result }}
          RESULT_CP_X: ${{ needs.cp-x.result }}
          RESULT_CF: ${{ needs.etcd-conformance.result }}
          RESULT_CF_RESULT: ${{ needs.etcd-conformance-result.result }}
          FULL_TIER: ` + fullTierGateEnv + `
          NIGHTLY: ` + nightlyIf + `
          DOCS_ONLY: ` + codeTierGateEnv + `
          WEB_ONLY: ` + webOnlyGateEnv + `
          DOCS_PUSH: ` + docsPushGateEnv + `
          CLUSTERPROOF: ` + clusterproofGateEnv + `
          CONFORMANCE: ` + conformanceGateEnv + `
        run: |
          check() { :; }
          check build "$RESULT_BUILD" pr
          check preflight "$RESULT_PREFLIGHT" pr
          check test-tags "$RESULT_TEST_TAGS" code
          check test-typescript "$RESULT_TEST_TYPESCRIPT" web
          check integration-x "$RESULT_INTEGRATION_X" full
          check fips "$RESULT_FIPS" full
          check soak-x "$RESULT_SOAK_X" nightly
          check cp-x "$RESULT_CP_X" clusterproof
          check etcd-conformance "$RESULT_CF" conformance
          check etcd-conformance-result "$RESULT_CF_RESULT" conformance
`

// TestCITierProblems_CanFail proves each check in ciTierProblems reddens on
// the defect it names (go-qrdb#500: a guard that cannot go red is not a gate).
func TestCITierProblems_CanFail(t *testing.T) {
	if p := ciTierProblems(parseWorkflow(t, tierFixture)); len(p) != 0 {
		t.Fatalf("the valid fixture must have no problems, got %v", p)
	}
	replace := func(old, new string) string {
		if !strings.Contains(tierFixture, old) {
			t.Fatalf("fixture has no %q; the case would test nothing", old)
		}
		return strings.Replace(tierFixture, old, new, 1)
	}
	cases := map[string]string{
		"pull_request with labeled":             replace("ready_for_review]", "ready_for_review, labeled]"),
		"pull_request without reopened":         replace("reopened, ready_for_review]", "ready_for_review]"),
		"pull_request without ready_for_review": replace("reopened, ready_for_review]", "reopened]"),
		"full job with a different if": replace("    if: "+integrationTierIf+"\n    needs: [preflight, integration-image]",
			"    if: github.event_name == 'push'\n    needs: [preflight, integration-image]"),
		"full job with no if": replace("    if: "+integrationTierIf+"\n    needs: [preflight, integration-image]", "    needs: [preflight, integration-image]"),
		"full job on the v1.23 label if": replace("    if: "+fullTierIf+"\n",
			"    if: (github.event_name != 'pull_request' && ("+fullTierEventIf+")) || contains(github.event.pull_request.labels.*.name, 'ci:full')\n"),
		"pr job with an if":    replace("  build:\n    steps:", "  build:\n    if: github.event_name == 'push'\n    steps:"),
		"full job tagged pr":   replace(`"$RESULT_INTEGRATION_X" full`, `"$RESULT_INTEGRATION_X" pr`),
		"pr job tagged full":   replace(`"$RESULT_BUILD" pr`, `"$RESULT_BUILD" full`),
		"untagged check line":  replace(`"$RESULT_BUILD" pr`, `"$RESULT_BUILD"`),
		"FULL_TIER differs":    replace("FULL_TIER: "+fullTierGateEnv, "FULL_TIER: ${{ github.event_name == 'push' }}"),
		"CI_FULL_TIER differs": replace("CI_FULL_TIER: ${{ "+fullTierEventIf, "CI_FULL_TIER: ${{ github.event_name == 'push'"),
		"CI_FULL_TIER missing": replace("  CI_FULL_TIER: ${{ "+fullTierEventIf+" }}\n", ""),
		"CI_FULL_TIER on the v1.23 label condition": replace("CI_FULL_TIER: ${{ "+fullTierEventIf+" }}",
			"CI_FULL_TIER: ${{ (github.event_name != 'pull_request' && ("+fullTierEventIf+")) || contains(github.event.pull_request.labels.*.name, 'ci:full') }}"),
		"FULL_TIER without the docs-only term": replace("FULL_TIER: "+fullTierGateEnv, "FULL_TIER: ${{ env.CI_FULL_TIER }}"),
		"NIGHTLY differs":                      replace("NIGHTLY: "+nightlyIf, "NIGHTLY: ${{ github.event_name == 'workflow_dispatch' }}"),
		"NIGHTLY missing":                      replace("          NIGHTLY: "+nightlyIf+"\n", ""),
		"nightly job with a different if": replace("    if: "+nightlyIf+"\n    needs: [build]",
			"    if: ${{ github.event_name == 'push' }}\n    needs: [build]"),
		"nightly job with no if":         replace("    if: "+nightlyIf+"\n    needs: [build]", "    needs: [build]"),
		"nightly job tagged full":        replace(`"$RESULT_SOAK_X" nightly`, `"$RESULT_SOAK_X" full`),
		"nightly job tagged pr":          replace(`"$RESULT_SOAK_X" nightly`, `"$RESULT_SOAK_X" pr`),
		"full job tagged nightly":        replace(`"$RESULT_INTEGRATION_X" full`, `"$RESULT_INTEGRATION_X" nightly`),
		"pr job tagged nightly":          replace(`"$RESULT_BUILD" pr`, `"$RESULT_BUILD" nightly`),
		"pr job needs a nightly job":     replace("  build:\n    steps:", "  build:\n    needs: [soak-x]\n    steps:"),
		"nightly job missing from needs": replace("test-tags, integration-x, soak-x]", "test-tags, integration-x]"),
		"job missing from needs":         replace("test-tags, integration-x, soak-x]", "test-tags, soak-x]"),
		"job missing a check line":       replace("          check integration-x \"$RESULT_INTEGRATION_X\" full\n", ""),
		"check reads the wrong job":      replace("RESULT_INTEGRATION_X: ${{ needs.integration-x.result }}", "RESULT_INTEGRATION_X: ${{ needs.build.result }}"),
		"pr job needs a full job":        replace("  build:\n    steps:", "  build:\n    needs: [integration-x]\n    steps:"),
		"check names no job":             replace("          check build", "          check ghost \"$RESULT_BUILD\" pr\n          check build"),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if p := ciTierProblems(parseWorkflow(t, body)); len(p) == 0 {
				t.Fatal("expected at least one problem, got none")
			}
		})
	}

	// The code tier (DS-3160): each case names the problem its own guard
	// reports, so a case another guard happens to catch does not stand in for
	// a guard that has gone missing.
	codeJob := "  test-tags:\n    if: " + codeTierIf + "\n    needs: [preflight, integration-image]\n"
	codeCases := map[string]struct{ body, want string }{
		"code job with a different if": {replace(codeJob,
			"  test-tags:\n    if: github.event_name == 'push'\n    needs: [preflight, integration-image]\n"),
			"is tagged code in " + ciGateJob + " but its `if:`"},
		"code job with no if": {replace(codeJob, "  test-tags:\n    needs: [preflight, integration-image]\n"),
			"is tagged code in " + ciGateJob + " but its `if:` is \"\""},
		"code job without preflight in needs": {replace(codeJob,
			"  test-tags:\n    if: "+codeTierIf+"\n    needs: [build]\n"),
			"code-tier job test-tags does not need preflight"},
		"code job without integration-image in needs": {replace(codeJob,
			"  test-tags:\n    if: "+codeTierIf+"\n    needs: [preflight]\n"),
			"code-tier job test-tags does not need integration-image"},
		// mf2192a: a toolchain-only code job needs toolchain and never
		// waits for the integration image build.
		"toolchain-only code job without toolchain in needs": {replace(codeJob,
			"  test-tags:\n    if: "+codeTierToolchainIf+"\n    needs: [preflight]\n"),
			"code-tier job test-tags does not need toolchain"},
		"toolchain-only code job waits for the integration image": {replace(codeJob,
			"  test-tags:\n    if: "+codeTierToolchainIf+"\n    needs: [preflight, toolchain, integration-image]\n"),
			"code-tier job test-tags reads code_paths but needs integration-image"},
		"code job with no needs": {replace(codeJob, "  test-tags:\n    if: "+codeTierIf+"\n"),
			"code-tier job test-tags does not need preflight"},
		"DOCS_ONLY missing": {replace("          DOCS_ONLY: "+codeTierGateEnv+"\n", ""),
			"'s DOCS_ONLY is \"\""},
		"DOCS_ONLY differs": {replace("DOCS_ONLY: "+codeTierGateEnv, "DOCS_ONLY: ${{ github.event_name == 'pull_request' }}"),
			"'s DOCS_ONLY is "},
		"pr job needs a code job": {replace("  build:\n    steps:", "  build:\n    needs: [test-tags]\n    steps:"),
			"pr-tier job build needs code-tier job test-tags"},
		"code job needs a full job": {replace("    needs: [preflight, integration-image]\n", "    needs: [preflight, integration-image, integration-x]\n"),
			"code-tier job test-tags needs full-tier job integration-x"},
		"code job needs a nightly job": {replace("    needs: [preflight, integration-image]\n", "    needs: [preflight, integration-image, soak-x]\n"),
			"code-tier job test-tags needs nightly-tier job soak-x"},
		// The full tier on every non-draft PR (v1.41, #1708 item 3).
		"CI_FULL_LABEL missing": {replace("  CI_FULL_LABEL: "+fullLabelEnv+"\n", ""),
			"ci.yml's CI_FULL_LABEL is \"\""},
		"preflight's diff step reads CI_FULL_TIER": {replace(docsOnlyDiffTest,
			`if [ "$EVENT" = pull_request ] && [ "$CI_FULL_TIER" != true ]; then`),
			changesJob + "'s diff step does not read CI_FULL_LABEL alone"},
		"preflight has no diff step": {replace("          "+docsOnlyDiffTest+"\n            docs_only=true\n          fi\n", ""),
			changesJob + " has no diff step"},
		"full job without preflight in needs": {replace("    if: "+integrationTierIf+"\n    needs: [preflight, integration-image]",
			"    if: "+integrationTierIf+"\n    needs: [integration-image]"),
			"full-tier job integration-x does not need preflight"},
		"full job without docker-build in needs": {replace("    if: "+integrationTierIf+"\n    needs: [preflight, integration-image]",
			"    if: "+integrationTierIf+"\n    needs: [preflight]"),
			"full-tier job integration-x does not need integration-image"},
		// The clusterproof tier (#1619).
		"CLUSTERPROOF differs": {replace("CLUSTERPROOF: "+clusterproofGateEnv, "CLUSTERPROOF: ${{ github.event_name == 'pull_request' }}"),
			"'s CLUSTERPROOF is "},
		"CLUSTERPROOF missing": {replace("          CLUSTERPROOF: "+clusterproofGateEnv+"\n", ""),
			"'s CLUSTERPROOF is \"\""},
		"clusterproof job tagged nightly": {replace(`"$RESULT_CP_X" clusterproof`, `"$RESULT_CP_X" nightly`),
			"job cp-x is tagged nightly in " + ciGateJob + " but its `if:`"},
		"nightly job with the path if": {replace("    if: "+nightlyIf+"\n    needs: [build]",
			"    if: "+nightlyOrPathIf+"\n    needs: [build, preflight]"),
			"job soak-x is tagged nightly in " + ciGateJob + " but its `if:`"},
		"clusterproof job with the nightly if": {replace("    if: "+nightlyOrPathIf+"\n    needs: [preflight]",
			"    if: "+nightlyIf+"\n    needs: [preflight]"),
			"job cp-x is tagged clusterproof in " + ciGateJob + " but its `if:`"},
		"clusterproof job not needing preflight": {replace("    if: "+nightlyOrPathIf+"\n    needs: [preflight]",
			"    if: "+nightlyOrPathIf+"\n    needs: [build]"),
			"clusterproof-tier job cp-x does not need preflight"},
		"pr job needs a clusterproof job": {replace("  build:\n    steps:", "  build:\n    needs: [cp-x]\n    steps:"),
			"pr-tier job build needs clusterproof-tier job cp-x"},
		// The conformance tier (#2209).
		"CONFORMANCE differs": {replace("CONFORMANCE: "+conformanceGateEnv, "CONFORMANCE: "+clusterproofGateEnv),
			"'s CONFORMANCE is "},
		"CONFORMANCE missing": {replace("          CONFORMANCE: "+conformanceGateEnv+"\n", ""),
			"'s CONFORMANCE is \"\""},
		"conformance job tagged nightly": {replace(`"$RESULT_CF" conformance`, `"$RESULT_CF" nightly`),
			"job etcd-conformance is tagged nightly in " + ciGateJob + " but its `if:`"},
		"conformance job with the cluster proof if": {replace("    if: "+conformanceIf+"\n", "    if: "+nightlyOrPathIf+"\n"),
			"job etcd-conformance is tagged conformance in " + ciGateJob + " but its `if:`"},
		"conformance result that a failed leg skips": {replace("    if: ${{ "+conformanceResultIf+" }}\n", "    if: "+conformanceIf+"\n"),
			"job etcd-conformance-result is tagged conformance in " + ciGateJob + " but its `if:`"},
		"conformance job not needing preflight": {replace("    if: "+conformanceIf+"\n    needs: [preflight]",
			"    if: "+conformanceIf+"\n    needs: [build]"),
			"conformance-tier job etcd-conformance does not need preflight"},
		"conformance result not needing the legs": {replace("    needs: [preflight, etcd-conformance]", "    needs: [preflight]"),
			"job etcd-conformance-result does not need etcd-conformance"},
		"pr job needs a conformance job": {replace("  build:\n    steps:", "  build:\n    needs: [etcd-conformance]\n    steps:"),
			"pr-tier job build needs conformance-tier job etcd-conformance"},
		"code job tagged pr": {replace(`"$RESULT_TEST_TAGS" code`, `"$RESULT_TEST_TAGS" pr`),
			"is a code-tier job tagged pr"},
		"pr job tagged code": {replace(`"$RESULT_PREFLIGHT" pr`, `"$RESULT_PREFLIGHT" code`),
			"job preflight is a PR-tier or full-tier job tagged code"},
		"full job tagged code": {replace(`"$RESULT_INTEGRATION_X" full`, `"$RESULT_INTEGRATION_X" code`),
			"job integration-x is a PR-tier or full-tier job tagged code"},
		"code job missing from needs": {replace("preflight, test-tags, integration-x", "preflight, integration-x"),
			ciGateJob + " does not list test-tags in needs"},
		// The web tier (owner order via the Tenant Agent 20:53Z 11-30).
		"DOCS_PUSH missing": {replace("          DOCS_PUSH: "+docsPushGateEnv+"\n", ""),
			"'s DOCS_PUSH is \"\""},
		"DOCS_PUSH differs": {replace("DOCS_PUSH: "+docsPushGateEnv, "DOCS_PUSH: "+codeTierGateEnv),
			"'s DOCS_PUSH is "},
		"WEB_ONLY missing": {replace("          WEB_ONLY: "+webOnlyGateEnv+"\n", ""),
			"'s WEB_ONLY is \"\""},
		"WEB_ONLY differs": {replace("WEB_ONLY: "+webOnlyGateEnv, "WEB_ONLY: "+codeTierGateEnv),
			"'s WEB_ONLY is "},
		"web job with the code if": {replace("    if: "+webTierIf+"\n", "    if: "+codeTierIf+"\n"),
			"job test-typescript is tagged web in " + ciGateJob + " but its `if:`"},
		"web job tagged code": {replace(`"$RESULT_TEST_TYPESCRIPT" web`, `"$RESULT_TEST_TYPESCRIPT" code`),
			"job test-typescript is a web-tier job tagged code"},
		"web job tagged pr": {replace(`"$RESULT_TEST_TYPESCRIPT" web`, `"$RESULT_TEST_TYPESCRIPT" pr`),
			"job test-typescript is a web-tier job tagged pr"},
		"web job waits for integration-image": {replace("    if: "+webTierIf+"\n    needs: [preflight]\n",
			"    if: "+webTierIf+"\n    needs: [preflight, integration-image]\n"),
			"web-tier job test-typescript needs integration-image"},
		"pr job needs a web job": {replace("  build:\n    steps:", "  build:\n    needs: [test-typescript]\n    steps:"),
			"pr-tier job build needs web-tier job test-typescript"},
		"integration job needs a web job": {replace("  integration-x:\n    if: "+integrationTierIf+"\n    needs: [preflight, integration-image]\n",
			"  integration-x:\n    if: "+integrationTierIf+"\n    needs: [preflight, integration-image, test-typescript]\n"),
			"integration job integration-x needs web-tier job test-typescript"},
		"web job needs a code job": {replace("    if: "+webTierIf+"\n    needs: [preflight]\n",
			"    if: "+webTierIf+"\n    needs: [preflight, test-tags]\n"),
			"web-tier job test-typescript needs code-tier job test-tags"},
	}
	// ci-template v1.80's pr-proven skip: fast tier only, and excused by
	// name in the gate's PR_PROVEN_JOBS.
	provenCode := "  test-tags:\n    if: (" + codeTierIf + ") && " + prProvenSkipCondition + "\n    needs: [preflight, integration-image]\n"
	provenFull := "    if: (" + integrationTierIf + ") && " + prProvenSkipCondition + "\n    needs: [preflight, integration-image]"
	excuse := func(body, jobs string) string {
		return strings.Replace(body, "          WEB_ONLY: "+webOnlyGateEnv+"\n",
			"          WEB_ONLY: "+webOnlyGateEnv+"\n          PR_PROVEN_JOBS: "+jobs+"\n", 1)
	}
	codeCases["code job skips on pr-proven, not excused"] = struct{ body, want string }{replace(codeJob, provenCode),
		"job test-tags skips on verdict pr-proven but " + ciGateJob + "'s PR_PROVEN_JOBS does not name it"}
	codeCases["full job skips on pr-proven"] = struct{ body, want string }{
		excuse(replace("    if: "+integrationTierIf+"\n    needs: [preflight, integration-image]", provenFull), "integration-x"),
		"job integration-x is tagged full and skips on verdict pr-proven"}
	codeCases["PR_PROVEN_JOBS names a full job"] = struct{ body, want string }{excuse(tierFixture, "integration-x"),
		"PR_PROVEN_JOBS names integration-x, tagged \"full\""}
	codeCases["PR_PROVEN_JOBS names no job"] = struct{ body, want string }{excuse(tierFixture, "ghost"),
		"PR_PROVEN_JOBS names ghost, which is not a job in ci.yml"}
	for name, tc := range codeCases {
		t.Run(name, func(t *testing.T) {
			p := ciTierProblems(parseWorkflow(t, tc.body))
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, tc.want) }) {
				t.Fatalf("want a problem containing %q, got %q", tc.want, p)
			}
		})
	}
	if p := ciTierProblems(parseWorkflow(t, excuse(replace(codeJob, provenCode), "test-tags"))); len(p) != 0 {
		t.Fatalf("a code job's pr-proven skip the gate excuses must have no problems, got %v", p)
	}

	// fips (#20) on the PR tier: no `if:` and tagged pr is self-consistent to
	// every other guard, so only fullTierJob's name rule can catch it.
	fipsOnPR := strings.Replace(replace("  fips:\n    if: "+fullTierIf+"\n", "  fips:\n"),
		`"$RESULT_FIPS" full`, `"$RESULT_FIPS" pr`, 1)
	want := "job " + fipsJob + " is tagged pr but belongs to the full tier"
	if p := ciTierProblems(parseWorkflow(t, fipsOnPR)); !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, want) }) {
		t.Fatalf("fips job on the PR tier: want a problem containing %q, got %q", want, p)
	}

	// deps-bump-dispatch (ruling 640) stays outside ci-gate only under its
	// schedule-on-main `if:`; on the nightly tier's `if:` a workflow_dispatch
	// run would dispatch deps-bump.yml, which dispatches ci.yml again.
	dispatchJob := func(cond string) string {
		return replace("  build:\n    steps:", "  deps-bump-dispatch:\n    if: "+cond+
			"\n    steps:\n      - run: gh workflow run deps-bump.yml\n  build:\n    steps:")
	}
	if p := ciTierProblems(parseWorkflow(t, dispatchJob(depsBumpDispatchIf))); len(p) != 0 {
		t.Fatalf("deps-bump-dispatch on its own `if:` must have no problems, got %v", p)
	}
	want = "job deps-bump-dispatch is outside " + ciGateJob + " but its `if:`"
	if p := ciTierProblems(parseWorkflow(t, dispatchJob(nightlyIf))); !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, want) }) {
		t.Fatalf("deps-bump-dispatch on the nightly `if:`: want a problem containing %q, got %q", want, p)
	}
}

// runGate executes ci-gate's script under bash the way a runner does, with
// every RESULT_ variable set from results (default success), FULL_TIER,
// NIGHTLY and DOCS_ONLY.
func runGate(t *testing.T, run string, env map[string]string, results map[string]string, fullTier, nightly, docsOnly, clusterproof string, extra ...string) int {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Fatalf("bash is required to execute %s's script: %v", ciGateJob, err)
	}
	// PULL (v1.55) defaults to a pull request run, WEB_ONLY to a PR that is
	// not web-only and DOCS_PUSH (v1.87.0) to a run that is no docs-only push;
	// an extra PULL=..., WEB_ONLY=... or DOCS_PUSH=... after them wins, as exec
	// keeps the last value of a duplicate key. INTEGRATION_SEL (v1.76) defaults
	// to a run whose diff matches INTEGRATION_PATTERN, CONFORMANCE (#2209) to
	// one that does not select the etcd conformance run.
	vars := []string{"PATH=" + os.Getenv("PATH"), "FULL_TIER=" + fullTier, "NIGHTLY=" + nightly, "DOCS_ONLY=" + docsOnly,
		"CLUSTERPROOF=" + clusterproof, "CONFORMANCE=false", "PULL=true", "INTEGRATION_SEL=true", "WEB_ONLY=false", "DOCS_PUSH=false"}
	vars = append(vars, extra...)
	for k, v := range env {
		m := needsResult.FindStringSubmatch(v)
		if m == nil {
			continue
		}
		result, set := results[m[1]]
		if !set {
			result = "success"
		}
		vars = append(vars, k+"="+result)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bash, "--noprofile", "--norc", "-eo", "pipefail", "-c", run) // #nosec G204 -- the script is ci.yml's own gate step
	cmd.Env = vars
	out, err := cmd.CombinedOutput()
	if err == nil {
		return 0
	}
	if ee, ok := err.(*exec.ExitError); ok {
		return ee.ExitCode()
	}
	t.Fatalf("run %s's script: %v\n%s", ciGateJob, err, out)
	return -1
}

// TestCIGateScriptHonoursTheTiers runs ci-gate's real script: a skip passes
// only for a full-tier job outside a full-tier run or a nightly job outside a
// nightly run; everything else that is not success fails, cancelled included.
func TestCIGateScriptHonoursTheTiers(t *testing.T) {
	wf := readCIWorkflow(t)
	run, env, ok := gateScript(wf)
	if !ok {
		t.Fatalf("ci.yml has no %s step defining check()", ciGateJob)
	}
	checks := gateChecks(run)
	var full, pr, code, web, nightly, selected, conformance []string
	for name, c := range checks {
		switch c.tier {
		case tierFull:
			full = append(full, name)
		case tierPR:
			pr = append(pr, name)
		case tierCode:
			code = append(code, name)
		case tierWeb:
			web = append(web, name)
		case tierNightly:
			nightly = append(nightly, name)
		case tierClusterproof:
			selected = append(selected, name)
		case tierConformance:
			conformance = append(conformance, name)
		}
	}
	if len(full) == 0 || len(pr) == 0 || len(code) == 0 || len(web) == 0 || len(nightly) == 0 || len(selected) == 0 || len(conformance) == 0 {
		t.Fatalf("%s has %d full, %d pr, %d code, %d web, %d nightly, %d clusterproof and %d conformance check lines; this test needs all seven",
			ciGateJob, len(full), len(pr), len(code), len(web), len(nightly), len(selected), len(conformance))
	}
	sort.Strings(full)
	sort.Strings(pr)
	sort.Strings(code)
	sort.Strings(web)
	sort.Strings(nightly)
	sort.Strings(selected)
	sort.Strings(conformance)
	// The per-feature matrix reaches the gate as one result: the runner
	// aggregates its legs into needs.<job>.result, which is failure when any
	// leg fails and cancelled when a leg is cancelled. The cases below that
	// name featureJob are one red leg as the gate sees it.
	if c, found := checks[featureJob]; !found || c.tier != tierFull {
		t.Fatalf("%s has no full-tier check line for %s; the per-feature legs would not gate", ciGateJob, featureJob)
	}
	// fips (#20) is a required full-tier gate: its cases below name it rather
	// than full[0], which is whichever full job sorts first.
	if c, found := checks[fipsJob]; !found || c.tier != tierFull {
		t.Fatalf("%s has no full-tier check line for %s; a FIPS 140-3 failure would not gate", ciGateJob, fipsJob)
	}
	all := func(jobs []string, result string) map[string]string {
		m := map[string]string{}
		for _, j := range jobs {
			m[j] = result
		}
		return m
	}
	// A docs-only PR selects neither tier (a code PR the full tier since
	// v1.41), a push to main the full tier alone,
	// and a schedule or workflow_dispatch both (FULL_TIER and NIGHTLY true).
	allFull := func(result string) map[string]string { return all(full, result) }
	allNightly := func(result string) map[string]string { return all(nightly, result) }
	offTier := func(result string) map[string]string {
		m := allFull(result)
		for j, r := range allNightly(result) {
			m[j] = r
		}
		for j, r := range all(selected, result) {
			m[j] = r
		}
		for j, r := range all(conformance, result) {
			m[j] = r
		}
		return m
	}

	cases := []struct {
		name     string
		results  map[string]string
		fullTier string
		nightly  string
		wantExit bool
	}{
		{"everything succeeded, dispatch", nil, "true", "true", false},
		{"everything succeeded, full tier", nil, "true", "false", false},
		{"everything succeeded, PR tier", nil, "false", "false", false},
		{"full and nightly skipped on a PR-tier run", offTier("skipped"), "false", "false", false},
		{"full tier skipped on a full-tier run", allFull("skipped"), "true", "false", true},
		{"one full job skipped on a full-tier run", map[string]string{full[0]: "skipped"}, "true", "false", true},
		{"full job failed on a PR-tier run", map[string]string{full[0]: "failure"}, "false", "false", true},
		{"full job cancelled on a PR-tier run", map[string]string{full[0]: "cancelled"}, "false", "false", true},
		{"full job cancelled on a full-tier run", map[string]string{full[0]: "cancelled"}, "true", "false", true},
		{"one feature leg failed on a full-tier run", map[string]string{featureJob: "failure"}, "true", "false", true},
		{"one feature leg cancelled", map[string]string{featureJob: "cancelled"}, "true", "false", true},
		{"feature legs skipped on a full-tier run", map[string]string{featureJob: "skipped"}, "true", "false", true},
		{"feature legs skipped on a PR-tier run", map[string]string{featureJob: "skipped"}, "false", "false", false},
		{"fips failed on a full-tier run", map[string]string{fipsJob: "failure"}, "true", "false", true},
		{"fips cancelled on a full-tier run", map[string]string{fipsJob: "cancelled"}, "true", "false", true},
		{"fips skipped on a full-tier run", map[string]string{fipsJob: "skipped"}, "true", "false", true},
		{"fips skipped on a PR-tier run", map[string]string{fipsJob: "skipped"}, "false", "false", false},
		{"nightly skipped on a main push", allNightly("skipped"), "true", "false", false},
		{"nightly skipped on a dispatch", allNightly("skipped"), "true", "true", true},
		{"nightly failed on a dispatch", map[string]string{nightly[0]: "failure"}, "true", "true", true},
		{"nightly cancelled on a dispatch", map[string]string{nightly[0]: "cancelled"}, "true", "true", true},
		{"nightly failed off the nightly tier", map[string]string{nightly[0]: "failure"}, "true", "false", true},
		{"nightly skip is not a full-tier skip", allNightly("skipped"), "false", "true", true},
		{"full skip is not a nightly skip", allFull("skipped"), "true", "true", true},
		{"PR job skipped on a PR-tier run", map[string]string{pr[0]: "skipped"}, "false", "false", true},
		{"PR job cancelled", map[string]string{pr[0]: "cancelled"}, "false", "false", true},
		{"PR job failed", map[string]string{pr[0]: "failure"}, "true", "false", true},
		{"PR job result unreadable", map[string]string{pr[0]: ""}, "false", "false", true},
		{"FULL_TIER unreadable", nil, "", "false", true},
		{"FULL_TIER not a boolean", allFull("skipped"), "maybe", "false", true},
		{"NIGHTLY unreadable", nil, "false", "", true},
		{"NIGHTLY not a boolean", allNightly("skipped"), "false", "maybe", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exit := runGate(t, run, env, tc.results, tc.fullTier, tc.nightly, "false", "false")
			if tc.wantExit && exit == 0 {
				t.Fatalf("%s passed; want it to fail", ciGateJob)
			}
			if !tc.wantExit && exit != 0 {
				t.Fatalf("%s failed with exit %d; want it to pass", ciGateJob, exit)
			}
		})
	}

	// The clusterproof tier (#1619): the nightly events run it, and so does
	// a pull request preflight selects (CLUSTERPROOF true). A skip is
	// excused only when neither selects it, and a selection excuses nothing
	// else.
	allSelected := func(result string) map[string]string { return all(selected, result) }
	cpCases := []struct {
		name         string
		results      map[string]string
		fullTier     string
		nightly      string
		clusterproof string
		wantExit     bool
	}{
		{"clusterproof soak skipped on a plain PR", allSelected("skipped"), "false", "false", "false", false},
		// The finding (Codex P1): a PR preflight selects must not pass on a skipped soak.
		{"clusterproof soak skipped on a PR that selects it", allSelected("skipped"), "false", "false", "true", true},
		{"clusterproof soak succeeded on a PR that selects it", nil, "false", "false", "true", false},
		{"clusterproof soak failed on a PR that selects it", allSelected("failure"), "false", "false", "true", true},
		{"clusterproof soak cancelled on a PR that selects it", allSelected("cancelled"), "false", "false", "true", true},
		{"clusterproof soak failed on a plain PR", allSelected("failure"), "false", "false", "false", true},
		{"clusterproof soak skipped on a main push", allSelected("skipped"), "true", "false", "false", false},
		{"clusterproof soak skipped on a dispatch", allSelected("skipped"), "true", "true", "false", true},
		{"CLUSTERPROOF unreadable", nil, "false", "false", "", true},
		{"CLUSTERPROOF not a boolean", allSelected("skipped"), "false", "false", "maybe", true},
		{"a clusterproof selection leaves the plain nightly skip excused", allNightly("skipped"), "false", "false", "true", false},
		{"a clusterproof selection excuses no full-tier skip", allFull("skipped"), "true", "false", "true", true},
	}
	for _, tc := range cpCases {
		t.Run(tc.name, func(t *testing.T) {
			exit := runGate(t, run, env, tc.results, tc.fullTier, tc.nightly, "false", tc.clusterproof)
			if tc.wantExit && exit == 0 {
				t.Fatalf("%s passed; want it to fail", ciGateJob)
			}
			if !tc.wantExit && exit != 0 {
				t.Fatalf("%s failed with exit %d; want it to pass", ciGateJob, exit)
			}
		})
	}

	// The conformance tier (#2209) is selected the same way, by CONFORMANCE.
	allConformance := func(result string) map[string]string { return all(conformance, result) }
	cfCases := []struct {
		name        string
		results     map[string]string
		nightly     string
		conformance string
		wantExit    bool
	}{
		{"conformance skipped on a plain PR", allConformance("skipped"), "false", "false", false},
		{"conformance skipped on a PR that selects it", allConformance("skipped"), "false", "true", true},
		{"conformance succeeded on a PR that selects it", nil, "false", "true", false},
		{"conformance skipped on a dispatch", allConformance("skipped"), "true", "false", true},
		{"only the result skipped on a dispatch", map[string]string{conformanceResultJob: "skipped"}, "true", "false", true},
		{"a conformance leg failed on a dispatch", map[string]string{conformanceJob: "failure"}, "true", "false", true},
		{"the conformance result failed on a dispatch", map[string]string{conformanceResultJob: "failure"}, "true", "false", true},
		{"conformance cancelled on a PR that selects it", allConformance("cancelled"), "false", "true", true},
		{"conformance failed on a plain PR", allConformance("failure"), "false", "false", true},
		{"CONFORMANCE unreadable", nil, "false", "", true},
		{"CONFORMANCE not a boolean", allConformance("skipped"), "false", "maybe", true},
		{"a conformance selection excuses the cluster proof's skip", allSelected("skipped"), "false", "true", false},
		{"a conformance selection excuses no code skip", all(code, "skipped"), "false", "true", true},
	}
	for _, tc := range cfCases {
		t.Run(tc.name, func(t *testing.T) {
			exit := runGate(t, run, env, tc.results, "true", tc.nightly, "false", "false", "CONFORMANCE="+tc.conformance)
			if (exit != 0) != tc.wantExit {
				t.Fatalf("%s exits %d; want a failure = %v", ciGateJob, exit, tc.wantExit)
			}
		})
	}

	// The code tier (DS-3160): a docs-only pull request selects neither the
	// full nor the nightly tier and skips every code job. Only DOCS_ONLY=true
	// excuses a code skip, and it excuses nothing else.
	allCode := func(result string) map[string]string { return all(code, result) }
	allWeb := func(result string) map[string]string { return all(web, result) }
	docsOnlyRun := func() map[string]string {
		m := offTier("skipped")
		for j, r := range allCode("skipped") {
			m[j] = r
		}
		for j, r := range allWeb("skipped") {
			m[j] = r
		}
		return m
	}
	codeCases := []struct {
		name     string
		results  map[string]string
		fullTier string
		docsOnly string
		wantExit bool
	}{
		{"code jobs skipped on a docs-only PR", allCode("skipped"), "false", "true", false},
		// v1.41 (#1708 item 3): FULL_TIER is false on a docs-only PR only.
		{"full jobs skipped on a docs-only PR (FULL_TIER false)", allFull("skipped"), "false", "true", false},
		{"full jobs skipped on a non-draft code PR", allFull("skipped"), "true", "false", true},
		{"a docs-only PR as the runner sees it", docsOnlyRun(), "false", "true", false},
		{"everything succeeded on a docs-only PR", nil, "false", "true", false},
		{"code jobs skipped on a code PR", allCode("skipped"), "false", "false", true},
		{"one code job skipped on a code PR", map[string]string{code[0]: "skipped"}, "false", "false", true},
		{"code jobs skipped on a full-tier run", allCode("skipped"), "true", "false", true},
		{"code job failed on a docs-only PR", map[string]string{code[0]: "failure"}, "false", "true", true},
		{"code job cancelled on a docs-only PR", map[string]string{code[0]: "cancelled"}, "false", "true", true},
		{"PR job skipped on a docs-only PR", map[string]string{pr[0]: "skipped"}, "false", "true", true},
		{"docs-only does not excuse a full-tier skip", allFull("skipped"), "true", "true", true},
		{"code jobs skipped, DOCS_ONLY unreadable", allCode("skipped"), "false", "", true},
		{"DOCS_ONLY unreadable", nil, "false", "", true},
		{"DOCS_ONLY not a boolean", allCode("skipped"), "false", "maybe", true},
	}
	for _, tc := range codeCases {
		t.Run(tc.name, func(t *testing.T) {
			exit := runGate(t, run, env, tc.results, tc.fullTier, "false", tc.docsOnly, "false")
			if tc.wantExit && exit == 0 {
				t.Fatalf("%s passed; want it to fail", ciGateJob)
			}
			if !tc.wantExit && exit != 0 {
				t.Fatalf("%s failed with exit %d; want it to pass", ciGateJob, exit)
			}
		})
	}

	// The web tier (owner order via the Tenant Agent 20:53Z 11-30): a
	// web-only pull request skips the code and full jobs and must run the
	// web jobs; a docs-only one skips the web jobs too. WEB_ONLY=true
	// excuses a code skip and nothing else.
	webOnlyRun := func() map[string]string {
		m := offTier("skipped")
		for j, r := range allCode("skipped") {
			m[j] = r
		}
		return m
	}
	webCases := []struct {
		name     string
		results  map[string]string
		fullTier string
		docsOnly string
		webOnly  string
		wantExit bool
	}{
		{"code jobs skipped on a web-only PR", allCode("skipped"), "false", "false", "true", false},
		{"full jobs skipped on a web-only PR (FULL_TIER false)", allFull("skipped"), "false", "false", "true", false},
		{"a web-only PR as the runner sees it", webOnlyRun(), "false", "false", "true", false},
		{"web jobs skipped on a web-only PR", allWeb("skipped"), "false", "false", "true", true},
		{"web jobs skipped on a docs-only PR", allWeb("skipped"), "false", "true", "false", false},
		{"web jobs skipped on a code PR", allWeb("skipped"), "false", "false", "false", true},
		{"web jobs skipped on a full-tier run", allWeb("skipped"), "true", "false", "false", true},
		{"web job failed on a web-only PR", map[string]string{web[0]: "failure"}, "false", "false", "true", true},
		{"code job failed on a web-only PR", map[string]string{code[0]: "failure"}, "false", "false", "true", true},
		{"PR job skipped on a web-only PR", map[string]string{pr[0]: "skipped"}, "false", "false", "true", true},
		{"web-only does not excuse a full-tier skip", allFull("skipped"), "true", "false", "true", true},
		{"WEB_ONLY unreadable", nil, "false", "false", "", true},
		{"code jobs skipped, WEB_ONLY not a boolean", allCode("skipped"), "false", "false", "maybe", true},
	}
	for _, tc := range webCases {
		t.Run(tc.name, func(t *testing.T) {
			exit := runGate(t, run, env, tc.results, tc.fullTier, "false", tc.docsOnly, "false", "WEB_ONLY="+tc.webOnly)
			if tc.wantExit && exit == 0 {
				t.Fatalf("%s passed; want it to fail", ciGateJob)
			}
			if !tc.wantExit && exit != 0 {
				t.Fatalf("%s failed with exit %d; want it to pass", ciGateJob, exit)
			}
		})
	}

	// A docs-only push to main (ci-template v1.87.0) runs the docs checks
	// alone. DOCS_PUSH=true excuses a skip of the code, web and full tiers and
	// of the three PR-tier jobs docsPushIfs skips; a job that ran and failed,
	// and any other skipped PR-tier job, still fails the gate.
	docsPushJobs := []string{"toolchain", "lint-gates", "code-review-tests"}
	docsPushRun := func() map[string]string {
		m := all(docsPushJobs, "skipped")
		for _, jobs := range [][]string{full, code, web, nightly, selected} {
			for _, j := range jobs {
				m[j] = "skipped"
			}
		}
		return m
	}
	docsPushCases := []struct {
		name     string
		results  map[string]string
		docsPush string
		wantExit bool
	}{
		{"a docs-only push as the runner sees it", docsPushRun(), "true", false},
		{"the same skips on a code push", docsPushRun(), "false", true},
		{"code jobs skipped on a code push", allCode("skipped"), "false", true},
		{"full jobs skipped on a code push", allFull("skipped"), "false", true},
		{"lint gates skipped on a code push", all([]string{"lint-gates"}, "skipped"), "false", true},
		{"lint skipped on a docs-only push", all([]string{"lint"}, "skipped"), "true", true},
		{"preflight skipped on a docs-only push", all([]string{changesJob}, "skipped"), "true", true},
		{"lint failed on a docs-only push", all([]string{"lint"}, "failure"), "true", true},
		{"lint gates failed on a docs-only push", all([]string{"lint-gates"}, "failure"), "true", true},
		{"full job failed on a docs-only push", map[string]string{full[0]: "failure"}, "true", true},
		{"code job cancelled on a docs-only push", map[string]string{code[0]: "cancelled"}, "true", true},
		{"DOCS_PUSH unreadable", nil, "", true},
		{"DOCS_PUSH not a boolean", docsPushRun(), "maybe", true},
	}
	for _, tc := range docsPushCases {
		t.Run(tc.name, func(t *testing.T) {
			exit := runGate(t, run, env, tc.results, "true", "false", "false", "false", "PULL=false", "DOCS_PUSH="+tc.docsPush)
			if tc.wantExit && exit == 0 {
				t.Fatalf("%s passed; want it to fail", ciGateJob)
			}
			if !tc.wantExit && exit != 0 {
				t.Fatalf("%s failed with exit %d; want it to pass", ciGateJob, exit)
			}
		})
	}

	// The pull tier (ci-template v1.55, the Row job): only PULL=false, a run
	// off pull_request, excuses a pull skip, and it excuses nothing else.
	var pull []string
	for name, c := range checks {
		if c.tier == tierPull {
			pull = append(pull, name)
		}
	}
	if len(pull) == 0 {
		t.Fatalf("%s has no pull check line; the Row job (ci-template v1.55) would not gate", ciGateJob)
	}
	sort.Strings(pull)
	allPull := func(result string) map[string]string { return all(pull, result) }
	pullCases := []struct {
		name     string
		results  map[string]string
		fullTier string
		pull     string
		wantExit bool
	}{
		{"pull jobs skipped on a main push", allPull("skipped"), "true", "false", false},
		{"pull jobs skipped on a pull request", allPull("skipped"), "false", "true", true},
		{"pull job failed on a pull request", map[string]string{pull[0]: "failure"}, "false", "true", true},
		{"pull job cancelled on a pull request", map[string]string{pull[0]: "cancelled"}, "false", "true", true},
		{"pull job failed off pull_request", map[string]string{pull[0]: "failure"}, "true", "false", true},
		{"off pull_request does not excuse a PR-tier skip", map[string]string{pr[0]: "skipped"}, "true", "false", true},
		{"pull jobs skipped, PULL unreadable", allPull("skipped"), "true", "", true},
		{"PULL unreadable", nil, "false", "", true},
		{"PULL not a boolean", allPull("skipped"), "true", "maybe", true},
	}
	for _, tc := range pullCases {
		t.Run(tc.name, func(t *testing.T) {
			exit := runGate(t, run, env, tc.results, tc.fullTier, "false", "false", "false", "PULL="+tc.pull)
			if tc.wantExit && exit == 0 {
				t.Fatalf("%s passed; want it to fail", ciGateJob)
			}
			if !tc.wantExit && exit != 0 {
				t.Fatalf("%s failed with exit %d; want it to pass", ciGateJob, exit)
			}
		})
	}

	// ci-template v1.72: a push to main proven by a green merge_group run
	// (VERDICT proven, PROOF its id) skips docker-build and every job that
	// needs it; the gate excuses those skips only with a proof, and never a
	// nightly one.
	provenRun := func() map[string]string {
		m := map[string]string{}
		for _, jobs := range [][]string{pr, code, full} {
			for j, r := range all(jobs, "skipped") {
				if j != "preflight" {
					m[j] = r
				}
			}
		}
		return m
	}
	proofCases := []struct {
		name     string
		results  map[string]string
		nightly  string
		proof    []string
		wantExit bool
	}{
		{"pr, code and full jobs skipped on a proven main push", provenRun(), "false", []string{"VERDICT=proven", "PROOF=7"}, false},
		{"proven without a proof run id", provenRun(), "false", []string{"VERDICT=proven", "PROOF="}, true},
		{"the same skips on a run verdict", provenRun(), "false", []string{"VERDICT=run", "PROOF=7"}, true},
		{"a proof excuses no nightly skip on a dispatch", allNightly("skipped"), "true", []string{"VERDICT=proven", "PROOF=7"}, true},
		{"a proof excuses no failure", map[string]string{pr[0]: "failure"}, "false", []string{"VERDICT=proven", "PROOF=7"}, true},
	}
	for _, tc := range proofCases {
		t.Run(tc.name, func(t *testing.T) {
			extra := append([]string{"PULL=false"}, tc.proof...)
			exit := runGate(t, run, env, tc.results, "true", tc.nightly, "false", "false", extra...)
			if tc.wantExit && exit == 0 {
				t.Fatalf("%s passed; want it to fail", ciGateJob)
			}
			if !tc.wantExit && exit != 0 {
				t.Fatalf("%s failed with exit %d; want it to pass", ciGateJob, exit)
			}
		})
	}
}

// workflowFile is the part of any workflow the trigger rules read.
type workflowFile struct {
	On          yaml.Node `yaml:"on"`
	Concurrency yaml.Node `yaml:"concurrency"`
}

// workflowTriggerProblems checks one workflow file against devops.md §9b and
// the schedule rule (rulings 135, 216(1) and 633).
func workflowTriggerProblems(name string, wf workflowFile) []string {
	var problems []string
	triggers := onTriggers(wf.On)
	if slices.Contains(triggers, "schedule") && !scheduleAllowed[name] {
		problems = append(problems, name+":"+strconv.Itoa(workflowKeyLine(wf.On, "schedule"))+" runs on `schedule:` and "+name+
			" is not in scheduleAllowed (test/buildgates/ci_tiers_test.go): only ci.yml's in-template nightly, nightly.yml (#1683) and codeql.yml's weekly scan are schedulers (rulings "+
			"135, 216(1) and 633; host cron and timers stay banned); keep workflow_dispatch and dispatch it by hand")
	}
	if !slices.Contains(triggers, "pull_request") {
		return problems
	}
	var group, cancel string
	groupLine, cancelLine := wf.Concurrency.Line, wf.Concurrency.Line
	if wf.Concurrency.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(wf.Concurrency.Content); i += 2 {
			switch wf.Concurrency.Content[i].Value {
			case "group":
				group = wf.Concurrency.Content[i+1].Value
				groupLine = wf.Concurrency.Content[i].Line
			case "cancel-in-progress":
				cancel = wf.Concurrency.Content[i+1].Value
				cancelLine = wf.Concurrency.Content[i].Line
			}
		}
	}
	// A workflow with no concurrency block points at its pull_request trigger.
	prLine := workflowKeyLine(wf.On, "pull_request")
	if groupLine == 0 {
		groupLine = prLine
	}
	if cancelLine == 0 {
		cancelLine = prLine
	}
	// ci.yml takes ci-template v1.25's group (Company Agent m701, m857) with
	// v1.81's pull-request-only cancel; the other
	// pull_request workflows keep v1.22.1's: a PR ref's newer run cancels
	// the older, and a run on main is never cancelled.
	wantGroup, wantCancel := refKeyedGroup, cancelOffMain
	if name == ciWorkflowName {
		wantGroup, wantCancel = mainKeyedGroup, cancelPROnly
	}
	if group != wantGroup {
		problems = append(problems, name+":"+strconv.Itoa(groupLine)+" runs on pull_request but its concurrency group is "+
			strconv.Quote(group)+", not "+wantGroup+" (devops.md §9)")
	}
	if cancel != wantCancel {
		problems = append(problems, name+":"+strconv.Itoa(cancelLine)+" runs on pull_request but cancel-in-progress is "+
			strconv.Quote(cancel)+", not "+wantCancel+" (devops.md §9)")
	}
	return problems
}

// workflowKeyLine is the 1-based line of trigger key in a workflow's on:
// node (a mapping key, a sequence item or the scalar itself), or the on:
// node's own line when the key is not there, so a problem names the line to
// read.
func workflowKeyLine(on yaml.Node, key string) int {
	switch on.Kind {
	case yaml.MappingNode:
		for i := 0; i < len(on.Content); i += 2 {
			if on.Content[i].Value == key {
				return on.Content[i].Line
			}
		}
	case yaml.SequenceNode:
		for _, c := range on.Content {
			if c.Value == key {
				return c.Line
			}
		}
	}
	return on.Line
}

// ciSchedule is the one cron ci.yml may carry: 04:00 UTC every night, the
// nightly soak and fuzz run (ruling 633, owner decision 219(a)).
const ciSchedule = "0 4 * * *"

// ciScheduleProblems checks that ci.yml's `on.schedule` is exactly one entry
// whose cron is ciSchedule (ruling 633): another hour, a weekly cron or a
// second entry reddens it.
func ciScheduleProblems(wf workflowFile) []string {
	if wf.On.Kind != yaml.MappingNode {
		return []string{"on: has no schedule key; want one cron, " + strconv.Quote(ciSchedule)}
	}
	var schedule *yaml.Node
	for i := 0; i+1 < len(wf.On.Content); i += 2 {
		if wf.On.Content[i].Value == "schedule" {
			schedule = wf.On.Content[i+1]
			break
		}
	}
	if schedule == nil {
		return []string{"on: has no schedule key; want one cron, " + strconv.Quote(ciSchedule)}
	}
	if schedule.Kind != yaml.SequenceNode || len(schedule.Content) != 1 {
		return []string{"on.schedule must be a sequence of exactly one entry, the cron " + strconv.Quote(ciSchedule) +
			"; found " + strconv.Itoa(len(schedule.Content))}
	}
	entry := schedule.Content[0]
	cron, found := "", false
	if entry.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(entry.Content); i += 2 {
			if entry.Content[i].Value == "cron" {
				cron, found = entry.Content[i+1].Value, true
				break
			}
		}
	}
	if !found {
		return []string{"on.schedule's entry has no cron key; want " + strconv.Quote(ciSchedule)}
	}
	if cron != ciSchedule {
		return []string{"on.schedule cron is " + strconv.Quote(cron) + "; want " + strconv.Quote(ciSchedule) +
			", the nightly run alone (ruling 633)"}
	}
	return nil
}

// TestCIScheduleIsThisProjectsNight holds ci.yml's one schedule to the
// nightly cron (ruling 633).
func TestCIScheduleIsThisProjectsNight(t *testing.T) {
	var wf workflowFile
	if err := yaml.Unmarshal([]byte(readCIBody(t)), &wf); err != nil {
		t.Fatalf("parse %s: %v", ciWorkflowName, err)
	}
	for _, p := range ciScheduleProblems(wf) {
		t.Errorf("%s: %s", ciWorkflowName, p)
	}
}

// TestCIScheduleProblems_CanFail proves the schedule gate reddens on a weekly
// cron, another hour, a second entry and a missing schedule.
func TestCIScheduleProblems_CanFail(t *testing.T) {
	const good = "on:\n  workflow_dispatch:\n  schedule:\n    - cron: '0 4 * * *'\n"
	parse := func(body string) workflowFile {
		var wf workflowFile
		if err := yaml.Unmarshal([]byte(body), &wf); err != nil {
			t.Fatalf("parse fixture: %v", err)
		}
		return wf
	}
	if p := ciScheduleProblems(parse(good)); len(p) != 0 {
		t.Fatalf("the valid fixture must have no problems, got %v", p)
	}
	cases := map[string]string{
		"weekly cron":  strings.Replace(good, "'0 4 * * *'", "'0 4 * * 1'", 1),
		"another hour": strings.Replace(good, "'0 4 * * *'", "'0 3 * * *'", 1),
		"two entries":  good + "    - cron: '0 4 * * 3'\n",
		"no schedule":  "on:\n  workflow_dispatch:\n",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if body == good {
				t.Fatal("the mutation left the valid fixture unchanged")
			}
			if p := ciScheduleProblems(parse(body)); len(p) == 0 {
				t.Fatal("expected at least one problem, got none")
			}
		})
	}
}

// TestPullRequestWorkflowsCancelSupersededRuns scans every workflow file on
// both planes.
func TestPullRequestWorkflowsCancelSupersededRuns(t *testing.T) {
	root := repoRoot(t)
	scanned, withPR := 0, 0
	for _, dir := range workflowDirs {
		entries, err := os.ReadDir(filepath.Join(root, dir))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s: %v", dir, err)
		}
		for _, e := range entries {
			if e.IsDir() || !isWorkflowFile(e.Name()) {
				continue
			}
			b, err := os.ReadFile(filepath.Join(root, dir, e.Name()))
			if err != nil {
				t.Fatalf("read %s: %v", e.Name(), err)
			}
			var wf workflowFile
			if err := yaml.Unmarshal(b, &wf); err != nil {
				t.Fatalf("parse %s: %v", e.Name(), err)
			}
			scanned++
			if slices.Contains(onTriggers(wf.On), "pull_request") {
				withPR++
			}
			for _, p := range workflowTriggerProblems(e.Name(), wf) {
				t.Error(dir + "/" + p)
			}
		}
	}
	// ci.yml and release-lockstep.yml, at least.
	if scanned < minWorkflowFiles || withPR < 2 {
		t.Fatalf("scanned %d workflows, %d on pull_request; below the floors of %d and 2", scanned, withPR, minWorkflowFiles)
	}
}

// TestWorkflowTriggerProblems_CanFail proves each trigger rule reddens.
func TestWorkflowTriggerProblems_CanFail(t *testing.T) {
	const good = "on:\n  pull_request:\n  workflow_dispatch:\nconcurrency:\n  group: " + refKeyedGroup + "\n  cancel-in-progress: " + cancelOffMain + "\n"
	parse := func(body string) workflowFile {
		var wf workflowFile
		if err := yaml.Unmarshal([]byte(body), &wf); err != nil {
			t.Fatalf("parse fixture: %v", err)
		}
		return wf
	}
	if p := workflowTriggerProblems("x.yml", parse(good)); len(p) != 0 {
		t.Fatalf("the valid fixture must have no problems, got %v", p)
	}
	const ciGood = "on:\n  pull_request:\n  workflow_dispatch:\nconcurrency:\n  group: " + mainKeyedGroup + "\n  cancel-in-progress: " + cancelPROnly + "\n"
	if p := workflowTriggerProblems(ciWorkflowName, parse(ciGood)); len(p) != 0 {
		t.Fatalf("the valid %s fixture must have no problems, got %v", ciWorkflowName, p)
	}
	// Rulings 216(1) and 633: ci.yml carries one nightly cron and nightly.yml its own (#1683); any other
	// workflow's schedule still reddens (the "schedule" case below).
	ciScheduled := strings.Replace(ciGood, "  workflow_dispatch:\n", "  workflow_dispatch:\n  schedule:\n    - cron: '0 4 * * *'\n", 1)
	if p := workflowTriggerProblems(ciWorkflowName, parse(ciScheduled)); len(p) != 0 {
		t.Fatalf("%s may run on schedule, got %v", ciWorkflowName, p)
	}
	// Owner order #1683: nightly.yml runs on its own schedule.
	if p := workflowTriggerProblems("nightly.yml", parse("on:\n  schedule:\n    - cron: '45 4 * * *'\n  workflow_dispatch:\n")); len(p) != 0 {
		t.Fatalf("nightly.yml may run on schedule (#1683), got %v", p)
	}
	// codeql-template v1.1+: codeql.yml runs its weekly scan on schedule.
	if p := workflowTriggerProblems("codeql.yml", parse("on:\n  push:\n    branches: [main]\n  schedule:\n    - cron: '41 5 * * 1'\n  workflow_dispatch:\n")); len(p) != 0 {
		t.Fatalf("codeql.yml may run on schedule (codeql-template v1.1), got %v", p)
	}
	// automerge v13.7 removed v13.6's 30-minute sweep: it runs on events
	// only, so automerge.yml, like every workflow but ci.yml and
	// nightly.yml, is refused a schedule.
	const sweep = "on:\n  pull_request_target:\n    types: [unlabeled]\n  schedule:\n    - cron: '*/30 * * * *'\n"
	for _, c := range []struct{ file, on string }{
		{"automerge.yml", sweep},
		{"automerge.yml", strings.Replace(sweep, "*/30", "*/10", 1)},
		{"release.yml", sweep},
		{"code-review.yml", sweep},
	} {
		if p := workflowTriggerProblems(c.file, parse(c.on)); len(p) == 0 {
			t.Errorf("%s with %q passed the schedule rule", c.file, c.on)
		}
	}
	// A problem names the file and the line that disagree (#2374: the next
	// eviction is read in one line). sweep's schedule: key is line 4; a
	// missing concurrency block points at the pull_request: key, line 2.
	if p := workflowTriggerProblems("release.yml", parse(sweep)); len(p) != 1 || !strings.HasPrefix(p[0], "release.yml:4 ") || !strings.Contains(p[0], "scheduleAllowed") {
		t.Errorf("the schedule problem must start release.yml:4 and name scheduleAllowed, got %q", p)
	}
	for _, q := range workflowTriggerProblems("x.yml", parse("on:\n  pull_request:\n")) {
		if !strings.HasPrefix(q, "x.yml:2 ") {
			t.Errorf("a concurrency problem must start x.yml:2, got %q", q)
		}
	}
	type fixture struct{ file, body string }
	cases := map[string]fixture{
		"schedule":                {"x.yml", "on:\n  schedule:\n    - cron: '0 3 * * *'\n  workflow_dispatch:\n"},
		"no concurrency":          {"x.yml", "on:\n  pull_request:\n"},
		"group not ref-keyed":     {"x.yml", strings.Replace(good, refKeyedGroup, "${{ github.workflow }}", 1)},
		"cancel-in-progress off":  {"x.yml", strings.Replace(good, cancelOffMain, "false", 1)},
		"cancels on main too":     {"x.yml", strings.Replace(good, cancelOffMain, "true", 1)},
		"cancel-in-progress gone": {"x.yml", strings.Replace(good, "  cancel-in-progress: "+cancelOffMain+"\n", "", 1)},
		"other workflow on v1.81": {"x.yml", ciGood},
		"ci.yml v1.22.1 cancel": {ciWorkflowName,
			strings.Replace(ciGood, "cancel-in-progress: "+cancelPROnly, "cancel-in-progress: "+cancelOffMain, 1)},
		"ci.yml main group per sha": {ciWorkflowName,
			strings.Replace(ciGood, "format('main-{0}', github.event_name)", "format('main-{0}-{1}', github.event_name, github.sha)", 1)},
		"ci.yml schedule group per sha": {ciWorkflowName,
			strings.Replace(ciGood, "format('schedule-{0}', github.repository)", "format('schedule-{0}-{1}', github.repository, github.sha)", 1)},
		"ci.yml v1.22.1 group":  {ciWorkflowName, strings.Replace(ciGood, mainKeyedGroup, refKeyedGroup, 1)},
		"ci.yml v1.22.1 block":  {ciWorkflowName, good},
		"ci.yml no concurrency": {ciWorkflowName, "on:\n  pull_request:\n"},
		"ci.yml cancel false":   {ciWorkflowName, strings.Replace(ciGood, "cancel-in-progress: "+cancelPROnly, "cancel-in-progress: false", 1)},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if c.file == ciWorkflowName && c.body == ciGood {
				t.Fatal("the mutation left the valid fixture unchanged")
			}
			if p := workflowTriggerProblems(c.file, parse(c.body)); len(p) == 0 {
				t.Fatal("expected at least one problem, got none")
			}
		})
	}
}
