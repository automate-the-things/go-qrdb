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

// CI runs the self-spawned integration suites (test/integration) in feature
// groups: ci.yml's integration-features job is a matrix whose include
// entries each name a group and list its features, and each job runs
// `make integration-test-features IT_FEATURES_IN=image` over that list
// -- `make integration-test IT_FEATURE=<feature>`, the selection
// `make integration-test-<feature>` runs on a host, in the integration image,
// each feature under its own compose project, to its end whatever an
// earlier one did -- under its own limit, in parallel (owner ruling 10,
// 2026-10-14; one feature per job from the Tenant 15:39Z order, 2026-12-02;
// the short features grouped by measured time since #2180, so the run pays
// each job's setup about 11 times, not 40). The jobs together must run every
// feature test/integration/features.mk maps at least one file to, each in
// exactly one matrix entry or in integration-cluster;
// `make -s print-integration-features` prints them.
//
// The features are literal in ci.yml (handbook devops.md §1), so each job's
// feature reads in the workflow itself, and this gate is what keeps their
// union equal to the Makefile's. Each property below is one edit from going
// false without anything else noticing:
//
//   - a feature mapped in features.mk but in no job: its tests never run
//     in CI, and feature_integration_coverage_test.go still passes, because
//     it checks the mapping, not the jobs;
//   - a feature split into legs by test name (#2418, feature_legs_gate_test.go)
//     listed whole, or one of its legs in no entry, the rest leg included,
//     which drops the tests that leg runs;
//   - a feature in two entries, or twice in one, which runs twice; two
//     entries of one name, which share a job name and a compose project; or
//     a listed name whose features.mk entry is empty or absent, which runs
//     zero tests;
//   - a limit above featureJobLimit minutes, or none at all (GitHub's default is 360);
//   - fail-fast left at its default, true, so one red job cancels the
//     others and hides whether they would have passed;
//   - a job that runs something other than the multi-feature target, or a job
//     that leaves the full tier or stops running on push;
//   - a job with no always() teardown, so a cancelled job leaves its compose
//     project on the runner;
//   - a job whose project name another job or run shares;
//   - a job that runs any image but the one integration-image built (#813,
//     DS-3516, DS-7377): every job of a run downloads integration-image's
//     it-image artifact, loads it against integration-image's it_id, and runs the
//     tests with IT_PREBUILT=1, so make refuses to build an image of its own.
//     ci_image_digest_test.go holds every consumer to the hand-off; this gate
//     holds the job's steps to it exactly.
//
// That a job fails when its feature fails is the Makefile's
// integration-test-features; that the gate goes red when one job fails is
// ci_tiers_test.go's TestCIGateScriptHonoursTheTiers: a matrix is one needs
// entry, and its result is failure when any of its jobs fails.

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const (
	// featureJob is ci.yml's per-feature integration job, one feature per
	// matrix entry.
	featureJob = "integration-features"

	// featureClusterJob is ci.yml's code-tier job for the multi-node suites
	// (#1749): a pull request must form a Raft cluster before it merges, so
	// these features run there, one matrix leg each, and in no job of
	// featureJob.
	featureClusterJob = "integration-cluster"

	// featureClusterProjectSuffix ends featureClusterJob's compose project,
	// so it shares no stack with a feature job or the other cluster leg of
	// the same run.
	featureClusterProjectSuffix = "-cluster-" + featureGroupPart

	// featureJobLimit is each job's timeout-minutes ceiling. Hosted
	// runners have 4 vCPUs (DS-7377), and every CI estimate is planned at a 4x
	// slowdown over the measured self-hosted time: the longest feature,
	// barrier-seal, measures about 580 s, under 40 minutes at 4x, and the
	// limit leaves room above it while staying far under the hosted
	// runner's 360.
	featureJobLimit = 120

	// featureGroupKey and featureListKey are the two keys of each of the
	// matrix's include entries (#2180): the group names the job and its
	// compose project; the features are the literal, space-separated list
	// the job runs, one after another. An entry of one feature is named
	// for it; an entry of several is named for none of them.
	featureGroupKey = "group"
	featureListKey  = "features"

	// featureListEnv is the job env entry that hands the job's features to
	// featureStep through the shell, never a ${{ }} spliced into the command.
	featureListEnv = "${{ matrix." + featureListKey + " }}"

	// featureGroupPart is what each job's IT_PROJECT carries so no other
	// job of the run shares it.
	featureGroupPart = "${{ matrix." + featureGroupKey + " }}"

	// featureProjectPrefix is the name prefix every job's compose project
	// carries.
	featureProjectPrefix = "qrdb-ci-"

	// freeDiskStepName is the step a hosted job whose disk need is near the
	// runner's free space opens with (ci_free_disk_test.go names the jobs):
	// it deletes the runner's preinstalled SDKs when free space is under the
	// job's need plus a margin. Like the credential mask, it runs no make
	// target.
	freeDiskStepName = "Free the runner's disk"

	// lanMaskStepName and lanMaskRun are ci-template v1.53's LAN mask (ruling
	// 887): it follows the credential mask in every job that builds on a pool
	// host and runs scripts/ci-mask-lan.sh alone, no make target.
	lanMaskStepName = "Mask the LAN addresses"
	lanMaskRun      = "scripts/ci-mask-lan.sh"

	// downloadRecordStepName and downloadRecordRun are ci-template v1.86.3's
	// download record: it follows the image download and its one retry and
	// writes to the job summary which try the image came from, no make
	// target. Only that exact run is passed over, so the name cannot carry a
	// narrowed run past this gate.
	downloadRecordStepName = "Record the download path (v1.86.3)"
	downloadRecordRun      = `# The repository's own retry fails the job when it fails, so this
# step runs after a failed first try only when the retry succeeded.
case "$FIRST" in
  success) took='the artifact, on the first try' ;;
  *) took='the artifact, on the retry' ;;
esac
echo "- $WHAT: $took" >> "$GITHUB_STEP_SUMMARY"`

	// featureLoad is each job's first step after the artifact download: it
	// loads the integration-image job's image, checks it against
	// integration-image's image ID, and hands that verified ID, never the shared
	// content-hash tag another run on the daemon can move, to the tests as
	// IT_IMAGE.
	featureLoad = "[ \"$PULLED\" = true ] || scripts/ci-image.sh load \"$RUNNER_TEMP/it-image\" \"$IMAGE\" \"$ID\"\necho \"IT_IMAGE=$ID\" >> \"$GITHUB_ENV\""

	// featureStep is the one test command each job runs: every feature in
	// its list, each the feature's features.mk selection in the integration
	// image, under the job's project, past a failing one. The image is the
	// job's IT_IMAGE, which the load step set; IT_PREBUILT=1 makes the
	// Makefile refuse to build one in its place.
	featureStep = `make integration-test-features IT_FEATURES="$IT_FEATURES" IT_FEATURES_IN=image IT_PROJECT="$IT_PROJECT" IT_PREBUILT=1`

	// featureTeardown is the job's last step, run under always(): it removes
	// the compose project featureStep ran under, so a cancelled job's
	// containers stop before the runner is recycled.
	featureTeardown = `make docker-down-it IT_PROJECT="$IT_PROJECT"`

	// featureImageRepo is the repository of `make -s it-image`, the family
	// scripts/ci-image.sh hands on.
	featureImageRepo = "qrdb-ci-it"

	// featureLoadImage and featureLoadID are the load step's env:
	// the integration-image job's image and its ID, one image for every job
	// of the run.
	featureLoadImage = "${{ needs.integration-image.outputs.it_image }}"
	featureLoadID    = "${{ needs.integration-image.outputs.it_id }}"

	// featureLegFloor is a discovery floor: 40 features map files today, and
	// a parse that finds fewer than this has found too little to check.
	featureLegFloor = 30
)

// featureWorkflow is the slice of ci.yml this gate reads.
type featureWorkflow struct {
	On   yaml.Node                 `yaml:"on"`
	Jobs map[string]featureJobSpec `yaml:"jobs"`
}

// featureJobSpec is the part of a ci.yml job the feature gate reads: the
// per-feature integration-features job and the per-suite integration-cluster
// job.
type featureJobSpec struct {
	If             string            `yaml:"if"`
	RunsOn         yaml.Node         `yaml:"runs-on"`
	Needs          []string          `yaml:"needs"`
	TimeoutMinutes *string           `yaml:"timeout-minutes"`
	Env            map[string]string `yaml:"env"`
	Strategy       struct {
		FailFast *bool     `yaml:"fail-fast"`
		Matrix   yaml.Node `yaml:"matrix"`
	} `yaml:"strategy"`
	Steps []struct {
		Name string            `yaml:"name"`
		If   string            `yaml:"if"`
		Uses string            `yaml:"uses"`
		Run  string            `yaml:"run"`
		With map[string]string `yaml:"with"`
		Env  map[string]string `yaml:"env"`
	} `yaml:"steps"`
}

// ci-template v1.89.0: in a merge_group run the Integration jobs take
// preflight's runner_docker, the merge queue units first and hosted as
// overflow. On every other event they run GitHub-hosted (#2228). A
// self-hosted leg pulls the image from the LAN registry; a hosted one cannot
// reach it and takes the it-image artifact integration-image uploads.
const (
	featureRunsOn          = queueDockerRunsOn
	featureStandaloneJob   = "integration-standalone"
	featureRunsOnWantProse = "; want " + featureRunsOn + " (#2228): the Integration jobs take the queue units first in a merge group and run GitHub-hosted on every other event, " +
		"the image handed over by integration-image's it-image artifact"
)

// featureRunsOnProblems holds one Integration job to featureRunsOn.
func featureRunsOnProblems(name string, runsOn yaml.Node) []string {
	if runsOn.Kind == yaml.ScalarNode && strings.TrimSpace(runsOn.Value) == featureRunsOn {
		return nil
	}
	got := "no runs-on"
	switch {
	case runsOn.Kind == yaml.ScalarNode:
		got = "runs-on " + strconv.Quote(runsOn.Value)
	case runsOn.Kind != 0:
		got = "a runs-on that is not one label"
	}
	return []string{name + " has " + got + featureRunsOnWantProse}
}

// featureLimitInRange reports whether a job's timeout-minutes is a literal
// whole number in 1..featureJobLimit. The field is read as a string because
// another job's limit may be an expression (the fips legs' is
// `${{ matrix.minutes }}`), which would fail an int decode of the whole file.
func featureLimitInRange(tm string) bool {
	n, err := strconv.Atoi(tm)
	return err == nil && n > 0 && n <= featureJobLimit
}

// featureMatrixFix is the fix the gate prints for a feature no job runs.
const featureMatrixFix = "add it to the " + featureListKey + " of one include entry of the matrix of " + featureJob +
	" (docs/release/engineering.md, \"Per-feature integration jobs\")"

// featureJobProblems checks ci.yml's integration-features and
// integration-cluster jobs against want, the features that must each run in
// exactly one leg across the feature jobs and the cluster job.
func featureJobProblems(body []byte, want []string, legs map[string][]string) []string {
	var wf featureWorkflow
	if err := yaml.Unmarshal(body, &wf); err != nil {
		return []string{"ci.yml is not a workflow this gate can read: " + err.Error()}
	}
	var problems []string
	triggers := onTriggers(wf.On)
	for _, ev := range []string{"push", "pull_request"} {
		if !slices.Contains(triggers, ev) {
			problems = append(problems, "ci.yml does not run on "+ev+": "+featureJob+" would not gate it")
		}
	}
	job, ok := wf.Jobs[featureJob]
	if !ok {
		return append(problems, "ci.yml has no "+featureJob+" job: no feature's integration tests run in CI")
	}
	if strings.TrimSpace(withoutDraftSkip(job.If)) != integrationTierIf {
		problems = append(problems, featureJob+"'s if: is "+strconv.Quote(withoutDraftSkip(job.If))+"; want the full-tier condition")
	}
	if ff := job.Strategy.FailFast; ff == nil || *ff {
		problems = append(problems, featureJob+" does not set fail-fast: false: one red job would cancel the rest")
	}
	matrixProblems, legOf, listed := featureMatrixProblems(job.Strategy.Matrix, want, legs)
	problems = append(problems, matrixProblems...)
	if v := job.Env["IT_FEATURES"]; v != featureListEnv {
		problems = append(problems, featureJob+"'s IT_FEATURES is "+strconv.Quote(v)+
			"; want "+strconv.Quote(featureListEnv)+", the list featureStep runs")
	}
	problems = append(problems, featureLegProblems(featureJob, job, featureGroupPart)...)

	// #1749: the multi-node suites run on every pull request, in code-tier
	// legs of their own, and still once per run.
	cluster, ok := wf.Jobs[featureClusterJob]
	if !ok {
		problems = append(problems, "ci.yml has no "+featureClusterJob+
			" job: no pull request forms a Raft cluster before it merges")
	} else {
		problems = append(problems, featureClusterProblems(cluster, want, legs, legOf)...)
	}
	// #2228: the standalone stack takes the same route. The fixtures may leave
	// it out; the real workflow must have it (EveryFeatureInOneJob).
	if sa, ok := wf.Jobs[featureStandaloneJob]; ok {
		problems = append(problems, featureRunsOnProblems(featureStandaloneJob, sa.RunsOn)...)
	}
	// A matrix this gate cannot read lists no job; the problem says so
	// once, not once per feature.
	if listed {
		for _, f := range featureUnits(want, legs) {
			if _, ok := legOf[f]; ok {
				continue
			}
			if base := featureLegBase(f); base != f {
				problems = append(problems, featureJob+" runs no job for the leg "+f+" of the split feature "+base+
					", which `make -s print-integration-legs` prints; its tests would never run; fix: "+featureMatrixFix)
				continue
			}
			problems = append(problems, featureJob+" runs no job for "+f+
				", which `make -s print-integration-features` prints; fix: "+featureMatrixFix)
		}
	}
	return problems
}

// featureClusterFeatures is exactly the feature set featureClusterJob runs
// (#1752): the suites that form a multi-node Raft cluster. Any other
// feature belongs in a job of featureJob, and each of these in none.
var featureClusterFeatures = []string{"clustering", "cluster-verification"}

// featureClusterProblems checks the integration-cluster job: the code tier,
// fail-fast off, a matrix of include entries (featureMatrixEntry's rules)
// whose literal features together are exactly featureClusterFeatures, each in
// one entry and no job of integration-features, handed to the tests through
// featureListEnv, and the job's step layout, image hand-off, teardown and
// project-name rules. It records each feature it runs in legOf.
func featureClusterProblems(job featureJobSpec, want []string, legs map[string][]string, legOf map[string]string) []string {
	var problems []string
	// tierCondition also strips ci-template v1.80's pr-proven skip, which
	// ci_tiers_test.go holds to the jobs ci-gate excuses by name.
	if got := strings.TrimSpace(tierCondition(job.If)); got != codeTierIf {
		problems = append(problems, featureClusterJob+"'s if: is "+strconv.Quote(got)+
			"; want the code-tier condition "+strconv.Quote(codeTierIf)+": the cluster suites gate every pull request")
	}
	if ff := job.Strategy.FailFast; ff == nil || *ff {
		problems = append(problems, featureClusterJob+" does not set fail-fast: false: one red leg would cancel the other")
	}
	if v := job.Env["IT_FEATURES"]; v != featureListEnv {
		problems = append(problems, featureClusterJob+"'s IT_FEATURES is "+strconv.Quote(v)+
			"; want "+strconv.Quote(featureListEnv)+", the list featureStep runs")
	}
	var listed []string
	units := featureUnits(want, legs)
	m := job.Strategy.Matrix
	switch {
	case m.Kind != yaml.MappingNode || len(m.Content) != 2 || m.Content[0].Value != "include":
		problems = append(problems, featureClusterJob+"'s matrix is not one include: list of "+
			featureGroupKey+"/"+featureListKey+" entries, one leg per cluster suite")
	case m.Content[1].Kind != yaml.SequenceNode:
		problems = append(problems, featureClusterJob+"'s matrix include is not a literal list")
	default:
		groups := map[string]bool{}
		for _, e := range m.Content[1].Content {
			group, features, p := featureMatrixEntry(featureClusterJob, e)
			if p != "" {
				problems = append(problems, p)
				continue
			}
			if groups[group] {
				problems = append(problems, featureClusterJob+" has two entries named "+strconv.Quote(group)+
					"; fix: rename one: the group names the leg and its compose project")
			}
			groups[group] = true
			listed = append(listed, features...)
		}
	}
	for _, f := range listed {
		if prev, dup := legOf[f]; dup {
			if prev == featureClusterJob {
				problems = append(problems, featureClusterJob+" lists "+f+" twice; fix: delete one")
			} else {
				problems = append(problems, featureJob+" runs "+f+" in an entry and again in "+featureClusterJob+
					"; fix: delete it from its entry of "+featureJob)
			}
			continue
		}
		legOf[f] = featureClusterJob
		sp := featureSplitProblem(featureClusterJob, f, legs)
		switch {
		case sp != "":
			problems = append(problems, sp)
		case !slices.Contains(units, f):
			problems = append(problems, featureClusterJob+" lists "+strconv.Quote(f)+
				", which `make -s print-integration-features` does not print; fix: delete it from "+featureClusterJob)
		case !slices.Contains(featureClusterFeatures, featureLegBase(f)):
			problems = append(problems, featureClusterJob+" runs "+f+", which is not a cluster feature (want exactly "+
				strings.Join(featureClusterFeatures, " ")+"); fix: move it to an entry of "+featureJob)
		}
	}
	// #2418: a split cluster feature runs every leg here, the rest leg too.
	for _, f := range featureClusterFeatures {
		for _, u := range featureUnits([]string{f}, legs) {
			switch {
			case slices.Contains(listed, u):
			case u == f:
				problems = append(problems, featureClusterJob+" does not run the cluster feature "+f+
					"; fix: add an entry for it to "+featureClusterJob+"'s matrix and delete it from its entry of "+featureJob)
			default:
				problems = append(problems, featureClusterJob+" does not run "+u+", a leg of the cluster feature "+f+
					"; fix: add an entry for it to "+featureClusterJob+"'s matrix and delete it from its entry of "+featureJob)
			}
		}
	}
	return append(problems, featureLegProblems(featureClusterJob, job, featureClusterProjectSuffix)...)
}

// featureLegProblems checks what every integration leg shares: the time
// limit, the steps (mask, disk, pull, download, load, tests, teardown,
// prune), the one image integration-image built, and a compose project that
// carries the run, the attempt and legPart, so no other leg or run shares it.
func featureLegProblems(name string, job featureJobSpec, legPart string) []string {
	var problems []string
	switch tm := job.TimeoutMinutes; {
	case tm == nil:
		problems = append(problems, name+" has no timeout-minutes: a leg would get the runner's default, not its own limit")
	case !featureLimitInRange(*tm):
		problems = append(problems, name+"'s timeout-minutes is "+*tm+
			"; want 1.."+strconv.Itoa(featureJobLimit)+": the per-job ceiling, derived in featureJobLimit's comment")
	}
	problems = append(problems, featureRunsOnProblems(name, job.RunsOn)...)
	// #2228: a hosted runner cannot reach the LAN CI registry, so the pull
	// must skip it rather than spend its timeout on every leg.
	for _, s := range job.Steps {
		if strings.TrimSpace(s.Run) == lanPullRunFor(imageFamilies["it"]) && !strings.Contains(s.If, lanSelfHosted) {
			problems = append(problems, name+"'s LAN CI registry pull runs under if: "+strconv.Quote(s.If)+
				"; want it to carry "+lanSelfHosted+" (#2228): a GitHub-hosted leg cannot reach the LAN registry "+
				"and would spend the pull's timeout before it loads the artifact")
		}
	}
	var runs, conds []string
	var downloaded bool
	for _, s := range job.Steps {
		// The credential mask (ci-template v1.21.1) and the disk cleanup lead
		// the leg; the mask's shape is ci_logs_test.go's to check. Only a run
		// step before any other that runs no make target is taken for one, so
		// the name cannot carry a narrowed run past this gate.
		if len(runs) == 0 && (s.Name == maskStepName || s.Name == freeDiskStepName) && !strings.Contains(s.Run, "make ") {
			continue
		}
		// The LAN mask (ci-template v1.53) leads the leg in its exact shape
		// alone, so its name cannot carry a narrowed run past this gate.
		if len(runs) == 0 && s.Name == lanMaskStepName && strings.TrimSpace(s.Run) == lanMaskRun {
			continue
		}
		// The download record (ci-template v1.86.3) sits between the
		// download and the load in its exact shape alone.
		if len(runs) == 0 && s.Name == downloadRecordStepName && strings.TrimSpace(s.Run) == downloadRecordRun {
			continue
		}
		// The self-hosted image prune trails the teardown; its shape and
		// place are ci_image_id_handoff_test.go's pruneProblems to check.
		if len(runs) == 3 && pruneRun.MatchString(strings.TrimSpace(s.Run)) && strings.TrimSpace(s.If) == pruneIf {
			continue
		}
		// The LAN CI registry's pull (#1593) leads the load in its exact
		// shape alone; ci_image_digest_test.go checks the pull's binding.
		if len(runs) == 0 && strings.TrimSpace(s.Run) == lanPullRunFor(imageFamilies["it"]) {
			continue
		}
		if strings.HasPrefix(s.Uses, downloadArtifactAction) && len(runs) == 0 {
			downloaded = s.With["name"] == "it-image"
		}
		if s.Run != "" {
			runs = append(runs, strings.TrimSpace(s.Run))
			conds = append(conds, strings.TrimSpace(s.If))
		}
	}
	if !downloaded {
		problems = append(problems, name+" downloads no it-image artifact before its first step: "+
			"the load would find no image to load")
	}
	if !slices.Equal(runs, []string{featureLoad, featureStep, featureTeardown}) {
		problems = append(problems, name+" runs "+strconv.Quote(strings.Join(runs, "; "))+
			"; want exactly `"+featureLoad+"`, `"+featureStep+"`, then `"+featureTeardown+"`")
	} else if !slices.Equal(conds, []string{"", "", "always()"}) {
		problems = append(problems, name+"'s steps run under if: "+strconv.Quote(strings.Join(conds, ", "))+
			"; want the load and the tests unconditional and the teardown under always(), "+
			"so a failed or cancelled leg still removes its stack")
	}
	for _, s := range job.Steps {
		if strings.TrimSpace(s.Run) != featureLoad {
			continue
		}
		if s.Env["IMAGE"] != featureLoadImage || s.Env["ID"] != featureLoadID {
			problems = append(problems, name+"'s load step sets IMAGE "+strconv.Quote(s.Env["IMAGE"])+" and ID "+
				strconv.Quote(s.Env["ID"])+"; want "+featureLoadImage+" and "+featureLoadID+
				": every leg runs the one image integration-image built, checked by its ID")
		}
	}
	// The project the steps pass must be this leg's alone: legs of one run,
	// and runs sharing a daemon, would otherwise share a stack.
	v := job.Env["IT_PROJECT"]
	if !strings.HasPrefix(v, featureProjectPrefix) {
		problems = append(problems, name+"'s IT_PROJECT is "+strconv.Quote(v)+
			"; want it under "+strconv.Quote(featureProjectPrefix))
	}
	for _, part := range []string{"${{ github.run_id }}", "${{ github.run_attempt }}", legPart} {
		if !strings.Contains(v, part) {
			problems = append(problems, name+"'s IT_PROJECT is "+strconv.Quote(v)+
				"; want it to carry "+part+", so no other leg or run shares it")
		}
	}
	// The image is the opposite: one image for every leg of the run (#813).
	// The load step sets IT_IMAGE through GITHUB_ENV; a job-level value would
	// name an image before any is loaded and, being defined, would override
	// the Makefile's content-hash default.
	if img, set := job.Env["IT_IMAGE"]; set {
		problems = append(problems, name+" sets IT_IMAGE "+strconv.Quote(img)+
			" at job level; want it set by the load step alone, which knows the image this leg loaded")
	}
	if !slices.Contains(job.Needs, "integration-image") {
		problems = append(problems, name+" does not need integration-image: its IT_IMAGE output would be empty")
	}
	return problems
}

// featureMatrixProblems checks that the matrix is an include list of jobs,
// each a uniquely named group of one or more features (#2180), with every
// feature in exactly one entry and none not in want; an entry of several
// features is named for none of want. Each problem prints its fix. It returns the leg of each
// listed feature, and whether it found a job list at all, for
// featureJobProblems to report the features no job runs.
func featureMatrixProblems(m yaml.Node, want []string, legs map[string][]string) ([]string, map[string]string, bool) {
	legOf := map[string]string{}
	if m.Kind != yaml.MappingNode {
		return []string{featureJob + " has no matrix mapping; want an include: list of " +
			featureGroupKey + "/" + featureListKey + " entries"}, legOf, false
	}
	var problems []string
	found := false
	groups := map[string]bool{}
	units := featureUnits(want, legs)
	for i := 0; i+1 < len(m.Content); i += 2 {
		key, val := m.Content[i].Value, m.Content[i+1]
		if key != "include" {
			problems = append(problems, featureJob+"'s matrix has key "+strconv.Quote(key)+
				"; want only include: any axis multiplies or edits the jobs")
			continue
		}
		found = true
		if val.Kind != yaml.SequenceNode {
			problems = append(problems, featureJob+"'s matrix include is not a literal list")
			continue
		}
		for _, e := range val.Content {
			group, features, p := featureMatrixEntry(featureJob, e)
			if p != "" {
				problems = append(problems, p)
				continue
			}
			if groups[group] {
				problems = append(problems, featureJob+" has two entries named "+strconv.Quote(group)+
					"; fix: rename one: the group names the job and its compose project")
			}
			groups[group] = true
			if len(features) > 1 && (slices.Contains(want, group) || slices.Contains(featureUnitProjects(units), group)) {
				problems = append(problems, featureJob+"'s entry "+group+" runs "+strings.Join(features, " ")+
					"; fix: name it for none of the features `make -s print-integration-features` prints")
			}
			for _, f := range features {
				if _, dup := legOf[f]; dup {
					problems = append(problems, featureJob+" runs "+f+" in two jobs"+
						"; fix: delete one of its entries: each feature runs in exactly one entry")
					continue
				}
				legOf[f] = featureJob
				if sp := featureSplitProblem(featureJob, f, legs); sp != "" {
					problems = append(problems, sp)
				} else if !slices.Contains(units, f) {
					problems = append(problems, featureJob+" lists "+strconv.Quote(f)+
						", which `make -s print-integration-features` does not print; fix: delete its entry"+
						" (features.mk maps no test file to it)")
				}
			}
		}
	}
	if !found {
		return append(problems, featureJob+"'s matrix has no include: list of jobs"), legOf, false
	}
	return problems, legOf, true
}

// featureMatrixEntry reads one include entry of job's matrix: exactly the keys
// featureGroupKey, a literal name fit for a compose project, and
// featureListKey, a literal list of feature names, none twice. A
// one-feature entry is named for its feature.
func featureMatrixEntry(job string, e *yaml.Node) (group string, features []string, problem string) {
	if e.Kind != yaml.MappingNode {
		return "", nil, job + "'s matrix include has an entry that is not a mapping"
	}
	vals := map[string]*yaml.Node{}
	for i := 0; i+1 < len(e.Content); i += 2 {
		k := e.Content[i].Value
		if k != featureGroupKey && k != featureListKey {
			return "", nil, job + "'s matrix entry has key " + strconv.Quote(k) +
				"; want only " + featureGroupKey + " and " + featureListKey
		}
		vals[k] = e.Content[i+1]
	}
	for _, k := range []string{featureGroupKey, featureListKey} {
		v := vals[k]
		if v == nil || v.Kind != yaml.ScalarNode || strings.TrimSpace(v.Value) == "" {
			return "", nil, job + "'s matrix entry has no literal " + k
		}
		if strings.Contains(v.Value, "${{") {
			return "", nil, job + "'s matrix entry " + k + " " + strconv.Quote(v.Value) +
				" is an expression; want it literal in ci.yml"
		}
	}
	group = strings.TrimSpace(vals[featureGroupKey].Value)
	if !composeProjectName.MatchString(group) || strings.ContainsAny(group, "_.") {
		return "", nil, job + "'s matrix entry " + featureGroupKey + " " + strconv.Quote(group) +
			" is not one lowercase name of letters, digits and dashes; it names the job and its compose project"
	}
	features = strings.Fields(vals[featureListKey].Value)
	seen := map[string]bool{}
	for _, f := range features {
		if seen[f] {
			return "", nil, job + "'s entry " + group + " lists " + f + " twice; fix: delete one"
		}
		seen[f] = true
	}
	// The group names the job's log: a one-feature entry is named for its
	// feature (a one-leg entry <feature>:<leg> for <feature>-<leg>), an entry
	// of several for none of them, so no job's name claims a feature another
	// job runs.
	if len(features) == 1 && group != featureLegProject(features[0]) {
		return "", nil, job + "'s entry " + group + " runs only " + features[0] +
			"; fix: name the entry " + featureLegProject(features[0])
	}
	return group, features, ""
}

// makefileFeatures returns `make -s print-integration-features`, the one
// source of the features the jobs must run.
func makefileFeatures(t *testing.T, root string) []string {
	t.Helper()
	cmd := exec.Command("make", "-s", "print-integration-features")
	cmd.Dir = root
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("make -s print-integration-features: %v\n%s", err, errOut.String())
	}
	return strings.Fields(out.String())
}

func TestIntegrationFeatureCoverage_EveryFeatureInOneJob(t *testing.T) {
	root := repoRoot(t)
	want := makefileFeatures(t, root)

	// The Makefile's list must be the features.mk entries that map a file,
	// read independently, so a broken INT_FEATURES cannot agree with itself.
	files, _ := featureMapping(t, root)
	mapped := make([]string, 0, len(files))
	for v := range files {
		mapped = append(mapped, strings.ReplaceAll(strings.TrimPrefix(v, intTestVarPrefix), "_", "-"))
	}
	sort.Strings(mapped)
	if !slices.Equal(want, mapped) {
		t.Fatalf("make -s print-integration-features printed %v; features.mk maps files for %v", want, mapped)
	}
	if len(want) < featureLegFloor {
		t.Fatalf("found %d features with integration tests, below the floor of %d: a gate that finds "+
			"nothing to check reports the same green as one that checked everything", len(want), featureLegFloor)
	}

	body, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatalf("read ci.yml: %v", err)
	}
	legs, _ := makefileLegs(t, root)
	for _, p := range featureJobProblems(body, want, legs) {
		t.Error(p)
	}
	var wf featureWorkflow
	if err := yaml.Unmarshal(body, &wf); err != nil {
		t.Fatalf("parse ci.yml: %v", err)
	}
	if _, ok := wf.Jobs[featureStandaloneJob]; !ok {
		t.Errorf("ci.yml has no %s job: the multi-protocol CLI suites do not run in CI", featureStandaloneJob)
	}
}

// makeOutput runs `make -s args...` at root and returns its trimmed stdout.
func makeOutput(t *testing.T, root string, args ...string) string {
	t.Helper()
	return strings.TrimSpace(makeRawOutput(t, root, nil, args...))
}

// makeRawOutput runs `make -s args...` at root, without the variables named in
// unset in its environment, and returns its stdout as printed.
func makeRawOutput(t *testing.T, root string, unset []string, args ...string) string {
	t.Helper()
	cmd := exec.Command("make", append([]string{"-s"}, args...)...) // #nosec G204 -- args are this file's own make target and variable names
	cmd.Dir = root
	if len(unset) > 0 {
		cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool {
			name, _, _ := strings.Cut(kv, "=")
			return slices.Contains(unset, name)
		})
	}
	return cmdStdout(t, cmd)
}

// cmdStdout runs cmd and returns its stdout alone. When cmd fails, the test
// fails with both its streams.
func cmdStdout(t *testing.T, cmd *exec.Cmd) string {
	t.Helper()
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("%s: %v\n%s%s", strings.Join(cmd.Args, " "), err, out.String(), errOut.String())
	}
	return out.String()
}

// The legs name no image, so the Makefile's name is the one they share: it
// must be content-addressed (the same on every call for one tree) and sit
// under the prefix the reap step removes images under (#813).
func TestIntegrationFeatureCoverage_ImageIsContentAddressed(t *testing.T) {
	root := repoRoot(t)
	first := makeOutput(t, root, "it-image")
	tag, ok := strings.CutPrefix(first, featureImageRepo+":")
	if !ok {
		t.Fatalf("make -s it-image = %q; want %s:<hash>, under the reap step's prefix", first, featureImageRepo)
	}
	if len(tag) != 16 || strings.Trim(tag, "0123456789abcdef") != "" {
		t.Fatalf("make -s it-image tag = %q; want the 16-hex content hash", tag)
	}
	if again := makeOutput(t, root, "it-image"); again != first {
		t.Fatalf("make -s it-image printed %q, then %q: legs of one run would name different images", first, again)
	}
	if got := makeOutput(t, root, "it-image", "IT_IMAGE=qrdb-ci-it:override"); got != "qrdb-ci-it:override" {
		t.Fatalf("make -s it-image IT_IMAGE=... = %q; want the caller's name", got)
	}
}

// docker-down-it removes a job's stack and never the shared image: a job that
// removed it would make every later leg on the runner rebuild it.
func TestIntegrationFeatureCoverage_DownKeepsTheImage(t *testing.T) {
	root := repoRoot(t)
	recipe := makeOutput(t, root, "-n", "docker-down-it", "IT_PROJECT=qrdb-ci-x")
	if !strings.Contains(recipe, "-p 'qrdb-ci-x'") || !strings.Contains(recipe, "down --volumes") {
		t.Fatalf("make -n docker-down-it = %q; want the job's compose project downed", recipe)
	}
	if strings.Contains(recipe, "image rm") || strings.Contains(recipe, "rmi") {
		t.Fatalf("make -n docker-down-it = %q; want no image removal: the legs share the image", recipe)
	}
}

// TestIntegrationFeatureCoverage_DownDownsEveryFeatureProject holds the
// teardown of a grouped job (#2180): with IT_FEATURES from the job's env,
// docker-down-it downs the compose project of each feature of the group as
// well as the job's own, so a cancelled job leaves no feature's stack behind.
func TestIntegrationFeatureCoverage_DownDownsEveryFeatureProject(t *testing.T) {
	root := repoRoot(t)
	recipe := makeOutput(t, root, "-n", "docker-down-it", "IT_PROJECT=qrdb-ci-x", "IT_FEATURES=audit sql")
	for _, want := range []string{
		"-p 'qrdb-ci-x' down --volumes",
		"for f in audit sql; do",
		"p='qrdb-ci-x'-$f;",
		`-p "$p" down --volumes --remove-orphans`,
		`IT_PROJECT="$p" scripts/ci-sweep-volumes.sh --own`,
	} {
		if !strings.Contains(recipe, want) {
			t.Errorf("make -n docker-down-it IT_FEATURES='audit sql' = %q; want %q in it", recipe, want)
		}
	}
}

// TestIntegrationFeatureCoverage_GroupRunsEachFeatureUnderItsOwnProject holds
// the run of a grouped job (#2180): in the image each feature runs under a
// compose project of its own, and that project is downed and swept before the
// next feature starts.
func TestIntegrationFeatureCoverage_GroupRunsEachFeatureUnderItsOwnProject(t *testing.T) {
	root := repoRoot(t)
	out := makeOutput(t, root, "-s", "-n", "integration-test-features", "IT_FEATURES=audit sql",
		"IT_FEATURES_IN=image", "IT_PROJECT=qrdb-ci-x", "IT_PREBUILT=1", "IT_IMAGE=sha256:abc")
	// make -n prints the loop's own recipe first, then each sub-make's recipe
	// as the loop runs it; each step is looked for after the one before it.
	at := 0
	for _, want := range []string{
		"-p 'qrdb-ci-x-audit' \\\n\trun --rm integration",
		"-p 'qrdb-ci-x-audit' down --volumes --remove-orphans",
		"IT_PROJECT='qrdb-ci-x-audit' scripts/ci-sweep-volumes.sh --own",
		"-p 'qrdb-ci-x-sql' \\\n\trun --rm integration",
		"-p 'qrdb-ci-x-sql' down --volumes --remove-orphans",
		"IT_PROJECT='qrdb-ci-x-sql' scripts/ci-sweep-volumes.sh --own",
		"integration-test-features: all 2 passed",
	} {
		i := strings.Index(out[at:], want)
		if i < 0 {
			t.Fatalf("make -n integration-test-features IT_FEATURES='audit sql' = %q; want %q in it after the steps before it", out, want)
		}
		at += i + len(want)
	}
	if strings.Contains(out, "-p 'qrdb-ci-x' \\\n\trun") {
		t.Fatalf("make -n integration-test-features = %q; want no feature run under the job's shared project", out)
	}
}

// buildRaceDocker is a stub docker for docker-build-it: `buildx version`
// succeeds, `buildx build` records that it ran and fails with status 17 the
// way the second of two concurrent --load builds of one tag does, and `image
// inspect` finds the image only once a build has run and STUB_LOADED is 1.
const buildRaceDocker = `#!/bin/sh
case "$1 $2" in
"buildx version") exit 0 ;;
"buildx build")
	: > "$STUB_DIR/built"
	echo 'ERROR: failed to build: failed to solve: image "docker.io/library/qrdb-ci-it:test": already exists' >&2
	exit 17 ;;
"image inspect")
	[ -f "$STUB_DIR/built" ] && [ "$STUB_LOADED" = 1 ] && exit 0
	exit 1 ;;
esac
echo "stub docker: unexpected $*" >&2
exit 99
`

// Two legs that miss the image together on one daemon both build it, and the
// second --load fails because the first already tagged it (run 57133). The
// loser must succeed when the daemon then holds the content-tagged image, and
// any other failed build must still fail with the build's own status.
func TestIntegrationFeatureCoverage_BuildSurvivesAConcurrentLoad(t *testing.T) {
	root := repoRoot(t)
	for _, tc := range []struct {
		name    string
		loaded  string
		wantErr bool
	}{
		{name: "a concurrent leg loaded the image", loaded: "1", wantErr: false},
		{name: "the build failed and no image is held", loaded: "0", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := t.TempDir()
			if err := os.WriteFile(filepath.Join(stub, "docker"), []byte(buildRaceDocker), 0o700); err != nil { // #nosec G306 -- the stub must be executable
				t.Fatalf("write stub docker: %v", err)
			}
			envFile := filepath.Join(stub, "module.env")
			if err := os.WriteFile(envFile, []byte("GIT_CONFIG_KEY_0=stub\n"), 0o600); err != nil {
				t.Fatalf("write module env: %v", err)
			}
			cmd := exec.Command("make", "-s", "docker-build-it", "IT_IMAGE=qrdb-ci-it:test", "MODULE_ENV_FILE="+envFile) // #nosec G204 -- a fixed target and a tempdir path
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "PATH="+stub+string(os.PathListSeparator)+os.Getenv("PATH"),
				"STUB_DIR="+stub, "STUB_LOADED="+tc.loaded)
			var out bytes.Buffer
			cmd.Stdout = &out
			cmd.Stderr = &out
			err := cmd.Run()
			if _, statErr := os.Stat(filepath.Join(stub, "built")); statErr != nil {
				t.Fatalf("make docker-build-it never ran the build:\n%s", out.String())
			}
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("make docker-build-it: %v; want success once a concurrent leg loaded the image:\n%s", err, out.String())
				}
				return
			}
			if err == nil {
				t.Fatalf("make docker-build-it succeeded with no image held; want the build's failure:\n%s", out.String())
			}
			if !strings.Contains(out.String(), "Error 17") {
				t.Fatalf("make docker-build-it failed without the build's status 17:\n%s", out.String())
			}
		})
	}
}

const featureJobFixture = `on:
  push:
    branches: [main]
  pull_request:
    types: [opened, synchronize, reopened]
jobs:
  integration-features:
    name: Integration (${{ matrix.group }})
    if: (github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/main') && (github.event_name != 'pull_request' || contains(github.event.pull_request.labels.*.name, 'ci:full')) && needs.preflight.outputs.docs_only != 'true' && needs.preflight.outputs.web_only != 'true' && needs.preflight.outputs.integration_paths != 'false' && needs.integration-image.outputs.it_image != ''
    needs: [integration-image, preflight]
    runs-on: ${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}
    timeout-minutes: 120
    env:
      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-${{ matrix.group }}
      IT_FEATURES: ${{ matrix.features }}
    strategy:
      fail-fast: false
      matrix:
        include:
          - group: features-1
            features: audit sql
          - group: key-value
            features: key-value
    steps:
      - uses: actions/checkout@0000000000000000000000000000000000000000 # v6
      - name: Mask the forge credentials
        run: echo "::add-mask::$GIT_CONFIG_VALUE_0"
      - name: Mask the LAN addresses
        run: scripts/ci-mask-lan.sh
      - name: Free the runner's disk
        run: sudo rm -rf /usr/share/dotnet
      - name: Download the integration image
        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image
      - name: Record the download path (v1.86.3)
        env:
          WHAT: "Download the integration image"
          FIRST: ${{ steps.download_it.outcome }}
        run: |
          # The repository's own retry fails the job when it fails, so this
          # step runs after a failed first try only when the retry succeeded.
          case "$FIRST" in
            success) took='the artifact, on the first try' ;;
            *) took='the artifact, on the retry' ;;
          esac
          echo "- $WHAT: $took" >> "$GITHUB_STEP_SUMMARY"
      - name: Load the integration image
        env:
          IMAGE: ${{ needs.integration-image.outputs.it_image }}
          ID: ${{ needs.integration-image.outputs.it_id }}
        run: |
          [ "$PULLED" = true ] || scripts/ci-image.sh load "$RUNNER_TEMP/it-image" "$IMAGE" "$ID"
          echo "IT_IMAGE=$ID" >> "$GITHUB_ENV"
      - name: Integration tests (${{ matrix.group }})
        run: make integration-test-features IT_FEATURES="$IT_FEATURES" IT_FEATURES_IN=image IT_PROJECT="$IT_PROJECT" IT_PREBUILT=1
      - name: Tear down (${{ matrix.group }})
        if: always()
        run: make docker-down-it IT_PROJECT="$IT_PROJECT"
  integration-cluster:
    name: Integration (cluster) [${{ matrix.group }}]
    if: needs.preflight.outputs.docs_only != 'true' && needs.preflight.outputs.web_only != 'true' && needs.integration-image.outputs.it_image != ''
    needs: [integration-image, preflight]
    runs-on: ${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}
    timeout-minutes: 120
    env:
      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-cluster-${{ matrix.group }}
      IT_FEATURES: ${{ matrix.features }}
    strategy:
      fail-fast: false
      matrix:
        include:
          - group: clustering
            features: clustering
          - group: cluster-verification
            features: cluster-verification
    steps:
      - uses: actions/checkout@0000000000000000000000000000000000000000 # v6
      - name: Mask the forge credentials
        run: echo "::add-mask::$GIT_CONFIG_VALUE_0"
      - name: Mask the LAN addresses
        run: scripts/ci-mask-lan.sh
      - name: Download the integration image (cluster)
        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image
      - name: Load the integration image (cluster)
        env:
          IMAGE: ${{ needs.integration-image.outputs.it_image }}
          ID: ${{ needs.integration-image.outputs.it_id }}
        run: |
          [ "$PULLED" = true ] || scripts/ci-image.sh load "$RUNNER_TEMP/it-image" "$IMAGE" "$ID"
          echo "IT_IMAGE=$ID" >> "$GITHUB_ENV"
      - name: Integration tests (cluster ${{ matrix.group }})
        run: make integration-test-features IT_FEATURES="$IT_FEATURES" IT_FEATURES_IN=image IT_PROJECT="$IT_PROJECT" IT_PREBUILT=1
      - name: Tear down (cluster ${{ matrix.group }})
        if: always()
        run: make docker-down-it IT_PROJECT="$IT_PROJECT"
`

var featureFixtureWant = []string{"audit", "cluster-verification", "clustering", "key-value", "sql"}

func TestIntegrationFeatureCoverage_JobProblemsValidFixture(t *testing.T) {
	if p := featureJobProblems([]byte(featureJobFixture), featureFixtureWant, nil); len(p) != 0 {
		t.Fatalf("the valid fixture must have no problems, got %v", p)
	}
}

// TestIntegrationFeatureCoverage_MatrixProblemsPrintTheFix proves each way the
// job entries can drift from `make -s print-integration-features` names the
// feature and the edit that fixes it.
func TestIntegrationFeatureCoverage_MatrixProblemsPrintTheFix(t *testing.T) {
	cases := []struct {
		name, old, new string
		want           []string
	}{
		{"missing", "features: audit sql\n", "features: audit\n", []string{"runs no job for sql", "fix: add it to the features of one include entry"}},
		{"duplicate", "features: audit sql\n", "features: audit sql key-value\n", []string{"runs key-value in two jobs", "fix: delete one of its entries"}},
		{"twice in one entry", "features: audit sql\n", "features: audit sql audit\n", []string{"entry features-1 lists audit twice", "fix: delete one"}},
		{"one-feature entry named for no feature", "- group: key-value\n", "- group: kv\n", []string{"entry kv runs only key-value", "fix: name the entry key-value"}},
		{"group named for one of its features", "- group: features-1\n", "- group: audit\n", []string{"entry audit runs audit sql", "fix: name it for none of the features"}},
		{"two entries of one name", "          - group: key-value\n            features: key-value\n",
			"          - group: key-value\n            features: key-value\n          - group: features-1\n            features: watch rag\n",
			[]string{`two entries named "features-1"`, "fix: rename one"}},
		{"unknown", "features: audit sql\n", "features: audit sql rate-limit\n", []string{`lists "rate-limit"`, "fix: delete its entry"}},
		{"in a job and the cluster job", "features: audit sql\n", "features: audit sql clustering\n",
			[]string{"runs clustering in an entry and again in integration-cluster", "fix: delete it from its entry of integration-features"}},
		{"missing from the cluster job", "          - group: clustering\n            features: clustering\n", "", []string{"runs no job for clustering"}},
		{"unknown in the cluster job", "            features: clustering\n", "            features: clustering soak\n",
			[]string{`integration-cluster lists "soak"`, "fix: delete it from integration-cluster"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(featureJobFixture, tc.old, tc.new, 1)
			if body == featureJobFixture {
				t.Fatal("the mutation did not apply: the case tests the valid fixture")
			}
			got := strings.Join(featureJobProblems([]byte(body), featureFixtureWant, nil), "\n")
			for _, w := range tc.want {
				if !strings.Contains(got, w) {
					t.Errorf("problems %q do not contain %q", got, w)
				}
			}
		})
	}
}

func TestIntegrationFeatureCoverage_JobProblemsCanFail(t *testing.T) {
	cases := []struct {
		name     string
		old, new string
		want     []string
		// then is a second old/new replacement applied after the first;
		// text lists substrings the joined problems must contain.
		then [2]string
		text []string
	}{
		{name: "job missing", old: "  integration-features:\n", new: "  integration-other:\n"},
		{name: "a mapped feature in no job", old: "features: audit sql\n", new: "features: audit\n"},
		{name: "a listed name with no mapped feature", old: "features: audit sql\n", new: "features: audit sql rate-limit\n"},
		{name: "a feature in two jobs", old: "features: audit sql\n", new: "features: audit sql key-value\n"},
		{name: "a one-feature entry named for no feature", old: "- group: key-value\n", new: "- group: kv\n"},
		{name: "an entry named for one of its features", old: "- group: features-1\n", new: "- group: sql\n"},
		{name: "two entries of one name", old: "          - group: key-value\n            features: key-value\n",
			new:  "          - group: key-value\n            features: key-value\n          - group: features-1\n            features: watch rag\n",
			want: []string{"audit", "cluster-verification", "clustering", "key-value", "rag", "sql", "watch"}},
		{name: "a feature twice in one job", old: "features: audit sql\n", new: "features: audit sql sql\n"},
		{name: "an empty entry", old: "features: key-value", new: "features: \"\""},
		{name: "an entry with no group", old: "          - group: key-value\n            features: key-value\n", new: "          - features: key-value\n"},
		{name: "an entry with no features", old: "          - group: key-value\n            features: key-value\n", new: "          - group: key-value\n"},
		{name: "an entry with no feature", old: "          - group: key-value\n            features: key-value\n", new: "          - {}\n"},
		{name: "an entry under another key", old: "features: key-value", new: "feature: key-value"},
		{name: "an entry with another key", old: "features: key-value\n", new: "features: key-value\n            os: a\n"},
		{name: "a feature that is an expression", old: "features: key-value", new: "features: ${{ fromJSON(needs.list.outputs.features) }}"},
		{name: "a group that is an expression", old: "- group: features-1", new: "- group: ${{ github.sha }}"},
		{name: "a group that is no project name", old: "- group: features-1", new: "- group: Features 1"},
		{name: "a group with an underscore", old: "- group: features-1", new: "- group: features_1"},
		{name: "an entry that is not a mapping", old: "          - group: key-value\n            features: key-value\n", new: "          - key-value\n"},
		{name: "include is not a list", old: "        include:\n          - group: features-1\n", new: "        include: x\n        y:\n          - group: features-1\n"},
		{name: "a matrix axis", old: "        include:\n", new: "        feature: [audit]\n        include:\n"},
		{name: "no include", old: "        include:\n", new: "        shards:\n"},
		{name: "no matrix", old: "      matrix:\n        include:\n", new: "      other:\n        include:\n"},
		{name: "limit raised", old: "timeout-minutes: 120", new: "timeout-minutes: 121"},
		{name: "limit zero", old: "timeout-minutes: 120", new: "timeout-minutes: 0"},
		{name: "no limit", old: "    timeout-minutes: 120\n", new: ""},
		{name: "fail-fast default", old: "      fail-fast: false\n", new: ""},
		{name: "fail-fast true", old: "fail-fast: false", new: "fail-fast: true"},
		{name: "left the full tier", old: "    if: (github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/main') && ", new: "    if: "},
		{name: "a fixed list", old: `IT_FEATURES="$IT_FEATURES"`, new: `IT_FEATURES="cluster"`},
		{name: "the list spliced in", old: "      IT_FEATURES: ${{ matrix.features }}\n", new: ""},
		{name: "the list from elsewhere", old: "IT_FEATURES: ${{ matrix.features }}", new: "IT_FEATURES: audit"},
		{name: "on the host", old: " IT_FEATURES_IN=image", new: ""},
		{name: "one feature", old: `make integration-test-features IT_FEATURES="$IT_FEATURES" IT_FEATURES_IN=image`, new: "make integration-test IT_FEATURE=audit"},
		{name: "a second run step", old: "IT_PROJECT=\"$IT_PROJECT\" IT_PREBUILT=1\n", new: "IT_PROJECT=\"$IT_PROJECT\" IT_PREBUILT=1\n      - run: make integration-test-auth\n"},
		{name: "a make run named as the mask", old: "run: echo \"::add-mask::$GIT_CONFIG_VALUE_0\"", new: "run: make integration-test-auth"},
		{name: "a make run named as the LAN mask", old: "run: scripts/ci-mask-lan.sh", new: "run: make integration-test-auth"},
		{name: "a make run named as the download record", old: "          echo \"- $WHAT: $took\" >> \"$GITHUB_STEP_SUMMARY\"\n", new: "          make integration-test-auth\n"},
		{name: "no teardown", old: "      - name: Tear down (${{ matrix.group }})\n        if: always()\n        run: make docker-down-it IT_PROJECT=\"$IT_PROJECT\"\n", new: ""},
		{name: "teardown not always", old: "        if: always()\n", new: ""},
		{name: "teardown on success only", old: "if: always()", new: "if: success()"},
		{name: "teardown of the default names", old: "run: make docker-down-it IT_PROJECT=\"$IT_PROJECT\"", new: "run: make docker-down-it"},
		{name: "tests made conditional", old: "      - name: Integration tests (${{ matrix.group }})\n", new: "      - name: Integration tests (${{ matrix.group }})\n        if: always()\n"},
		{name: "project shared by every job", old: "      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-${{ matrix.group }}\n", new: "      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}\n"},
		{name: "a per-job image tag", old: "      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-${{ matrix.group }}\n", new: "      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-${{ matrix.group }}\n      IT_IMAGE: qrdb-ci-it:${{ github.run_id }}-${{ matrix.group }}\n"},
		{name: "a job-level IT_IMAGE", old: "matrix.features }}\n    strategy:", new: "matrix.features }}\n      IT_IMAGE: ${{ needs.integration-image.outputs.it_image }}\n    strategy:"},
		{name: "integration-image not needed", old: "needs: [integration-image, preflight]", new: "needs: [preflight]"},
		{name: "no download", old: "      - name: Download the integration image\n        uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131 # v7.0.0\n        with:\n          name: it-image\n          path: ${{ runner.temp }}/it-image\n", new: ""},
		{name: "the toolchain artifact", old: "          name: it-image\n", new: "          name: toolchain-image\n"},
		{name: "no load", old: "          [ \"$PULLED\" = true ] || scripts/ci-image.sh load \"$RUNNER_TEMP/it-image\" \"$IMAGE\" \"$ID\"\n", new: ""},
		{name: "the load skipped whatever the pull did", old: "[ \"$PULLED\" = true ] || scripts", new: "[ \"$PULLED\" = true ] && scripts"},
		{name: "a rebuild in place of the load", old: "scripts/ci-image.sh load \"$RUNNER_TEMP/it-image\" \"$IMAGE\" \"$ID\"", new: "docker image inspect \"$IMAGE\" || make docker-build-it"},
		{name: "a load with no ID check", old: "load \"$RUNNER_TEMP/it-image\" \"$IMAGE\" \"$ID\"", new: "load \"$RUNNER_TEMP/it-image\" \"$IMAGE\""},
		{name: "the retaggable tag handed on", old: "echo \"IT_IMAGE=$ID\"", new: "echo \"IT_IMAGE=$IMAGE\""},
		{name: "loaded image not handed on", old: "          echo \"IT_IMAGE=$ID\" >> \"$GITHUB_ENV\"\n", new: ""},
		{name: "a per-job image", old: "IMAGE: ${{ needs.integration-image.outputs.it_image }}", new: "IMAGE: qrdb-ci-it:${{ github.run_id }}-${{ matrix.group }}"},
		{name: "the toolchain image", old: "outputs.it_image }}", new: "outputs.toolchain_image }}"},
		{name: "the toolchain ID", old: "outputs.it_id }}", new: "outputs.toolchain_id }}"},
		{name: "load made conditional", old: "      - name: Load the integration image\n", new: "      - name: Load the integration image\n        if: ${{ env.CI_PUBLISH == 'true' }}\n"},
		{name: "tests without IT_PREBUILT", old: " IT_PREBUILT=1\n", new: "\n"},
		{name: "a make run named as the disk cleanup", old: "run: sudo rm -rf /usr/share/dotnet", new: "run: make integration-test-auth"},
		{name: "project outside the prefix", old: "      IT_PROJECT: qrdb-ci-", new: "      IT_PROJECT: qrdb-it-"},
		{name: "project shared by every attempt", old: "qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-", new: "qrdb-ci-${{ github.run_id }}-"},
		{name: "no names", old: "      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-${{ matrix.group }}\n", new: ""},
		{name: "no push trigger", old: "  push:\n    branches: [main]\n", new: ""},
		{name: "no pull_request trigger", old: "  pull_request:\n    types: [opened, synchronize, reopened]\n", new: ""},
		{name: "want grew", want: []string{"audit", "cluster-verification", "clustering", "key-value", "sql", "watch"}},
		// #1749: the cluster job, one leg per cluster suite.
		{name: "cluster job missing", old: "  integration-cluster:\n", new: "  integration-other:\n"},
		{name: "a feature in a job and the cluster job", old: "features: audit sql\n", new: "features: audit sql clustering\n"},
		{name: "a feature twice in the cluster job", old: "            features: cluster-verification\n", new: "            features: cluster-verification clustering\n"},
		{name: "a cluster feature in two legs", old: "          - group: cluster-verification\n            features: cluster-verification\n",
			new:  "          - group: cluster-verification\n            features: cluster-verification\n          - group: cluster-both\n            features: clustering cluster-verification\n",
			text: []string{"integration-cluster lists clustering twice"}},
		{name: "a cluster leg named for the other suite", old: "- group: cluster-verification\n", new: "- group: clustering\n",
			text: []string{"integration-cluster's entry clustering runs only cluster-verification"}},
		{name: "an empty cluster list", old: "      IT_FEATURES: ${{ matrix.features }}\n    strategy:\n      fail-fast: false\n      matrix:\n        include:\n          - group: clustering", new: "    strategy:\n      fail-fast: false\n      matrix:\n        include:\n          - group: clustering"},
		{name: "a cluster list not the leg's", old: "      IT_FEATURES: ${{ matrix.features }}\n    strategy:\n      fail-fast: false\n      matrix:\n        include:\n          - group: clustering", new: "      IT_FEATURES: clustering cluster-verification\n    strategy:\n      fail-fast: false\n      matrix:\n        include:\n          - group: clustering",
			text: []string{"integration-cluster's IT_FEATURES is \"clustering cluster-verification\""}},
		// #1752: the cluster job runs exactly the cluster features.
		{name: "a cluster feature swapped for a job feature",
			old: "- group: key-value\n            features: key-value\n", new: "- group: cluster-verification\n            features: cluster-verification\n",
			then: [2]string{"            features: clustering\n          - group: cluster-verification\n            features: cluster-verification\n", "            features: clustering\n          - group: key-value\n            features: key-value\n"},
			text: []string{
				"integration-cluster runs key-value, which is not a cluster feature (want exactly clustering cluster-verification); fix: move it to an entry of integration-features",
				"integration-cluster does not run the cluster feature cluster-verification; fix: add an entry for it to integration-cluster's matrix and delete it from its entry of integration-features",
			}},
		{name: "a cluster feature dropped", old: "          - group: cluster-verification\n            features: cluster-verification\n    steps:", new: "    steps:",
			text: []string{"integration-cluster does not run the cluster feature cluster-verification"}},
		{name: "a cluster entry that is an expression", old: "            features: clustering\n", new: "            features: ${{ vars.CLUSTER }}\n",
			text: []string{"integration-cluster's matrix entry features"}},
		{name: "a cluster entry named for another feature", old: "- group: cluster-verification\n", new: "- group: verify\n",
			text: []string{"integration-cluster's entry verify runs only cluster-verification"}},
		{name: "cluster job in the full tier", old: "    name: Integration (cluster) [${{ matrix.group }}]\n    if: ", new: "    name: Integration (cluster) [${{ matrix.group }}]\n    if: (github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/main') && "},
		{name: "cluster job with a matrix axis", old: "        include:\n          - group: clustering", new: "        shard: [a, b]\n        include:\n          - group: clustering",
			text: []string{"integration-cluster's matrix is not one include: list"}},
		{name: "cluster job fail-fast", old: "      fail-fast: false\n      matrix:\n        include:\n          - group: clustering", new: "      matrix:\n        include:\n          - group: clustering",
			text: []string{"integration-cluster does not set fail-fast: false"}},
		{name: "cluster project shared with a job", old: "github.run_attempt }}-cluster-${{ matrix.group }}", new: "github.run_attempt }}-${{ matrix.group }}"},
		{name: "cluster project shared by its legs", old: "github.run_attempt }}-cluster-${{ matrix.group }}", new: "github.run_attempt }}-cluster"},
		{name: "cluster job without a limit", old: "    timeout-minutes: 120\n    env:\n      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-cluster", new: "    env:\n      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-cluster"},
		{name: "cluster job with no teardown", old: "      - name: Tear down (cluster ${{ matrix.group }})\n        if: always()\n", new: "      - name: Tear down (cluster ${{ matrix.group }})\n"},
		{name: "cluster job with a fixed list", old: "      - name: Integration tests (cluster ${{ matrix.group }})\n        run: make integration-test-features IT_FEATURES=\"$IT_FEATURES\"", new: "      - name: Integration tests (cluster ${{ matrix.group }})\n        run: make integration-test-features IT_FEATURES=\"clustering\""},
		{name: "cluster job without the image", old: "          name: it-image\n          path: ${{ runner.temp }}/it-image\n      - name: Load the integration image (cluster)", new: "          name: toolchain-image\n          path: ${{ runner.temp }}/it-image\n      - name: Load the integration image (cluster)"},
		// #2228: every Integration job takes featureRunsOn, and a LAN pull
		// skips a hosted runner.
		{name: "features on the pool selection", old: "    runs-on: ${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}\n", new: "    runs-on: ${{ fromJSON(needs.preflight.outputs.runner_docker) }}\n",
			text: []string{"integration-features has runs-on \"${{ fromJSON(needs.preflight.outputs.runner_docker) }}\"; want " + featureRunsOn + " (#2228)"}},
		{name: "features hosted in a merge group", old: "    runs-on: ${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}\n", new: "    runs-on: ubuntu-latest\n",
			text: []string{"integration-features has runs-on \"ubuntu-latest\"; want " + featureRunsOn}},
		{name: "features with no runs-on", old: "    runs-on: ${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}\n", new: "",
			text: []string{"integration-features has no runs-on; want " + featureRunsOn}},
		{name: "features on a self-hosted list", old: "    runs-on: ${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}\n", new: "    runs-on: [self-hosted, linux, x64, bigdisk-docker]\n",
			text: []string{"integration-features has a runs-on that is not one label"}},
		{name: "cluster on the pool selection",
			old:  "    runs-on: ${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner_docker) || 'ubuntu-latest' }}\n    timeout-minutes: 120\n    env:\n      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-cluster",
			new:  "    runs-on: ${{ fromJSON(needs.preflight.outputs.runner_docker) }}\n    timeout-minutes: 120\n    env:\n      IT_PROJECT: qrdb-ci-${{ github.run_id }}-${{ github.run_attempt }}-cluster",
			text: []string{"integration-cluster has runs-on \"${{ fromJSON(needs.preflight.outputs.runner_docker) }}\""}},
		{name: "standalone on the pool selection", old: "  integration-cluster:\n", new: "  integration-standalone:\n    runs-on: ${{ fromJSON(needs.preflight.outputs.runner_docker) }}\n  integration-cluster:\n",
			text: []string{"integration-standalone has runs-on \"${{ fromJSON(needs.preflight.outputs.runner_docker) }}\""}},
		{name: "a LAN pull on a hosted leg", old: "      - name: Download the integration image\n",
			new: "      - name: Pull the integration image from the LAN CI registry\n        id: pull_it\n        if: ${{ needs.integration-image.outputs.registry_it_tag != '' && env.CI_REGISTRY != '' }}\n        run: |\n          " +
				strings.ReplaceAll(lanPullRunFor(imageFamilies["it"]), "\n", "\n          ") + "\n      - name: Download the integration image\n",
			text: []string{"integration-features's LAN CI registry pull runs under if: \"${{ needs.integration-image.outputs.registry_it_tag != '' && env.CI_REGISTRY != '' }}\"; want it to carry runner.environment != 'github-hosted' (#2228)"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, want := featureJobFixture, featureFixtureWant
			if tc.old != "" {
				body = strings.Replace(featureJobFixture, tc.old, tc.new, 1)
				if body == featureJobFixture {
					t.Fatal("the mutation did not apply: the case tests the valid fixture")
				}
			}
			if tc.then[0] != "" {
				before := body
				body = strings.Replace(body, tc.then[0], tc.then[1], 1)
				if body == before {
					t.Fatal("the second mutation did not apply")
				}
			}
			if tc.want != nil {
				want = tc.want
			}
			p := featureJobProblems([]byte(body), want, nil)
			if len(p) == 0 {
				t.Fatal("expected at least one problem, got none")
			}
			got := strings.Join(p, "\n")
			for _, w := range tc.text {
				if !strings.Contains(got, w) {
					t.Errorf("problems %q do not contain %q", got, w)
				}
			}
		})
	}
}
