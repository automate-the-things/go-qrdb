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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// lintJob is the job that runs `make lint` on every run, a docs-only pull
// request included (#1046 splits it out of the template's image job).
const lintJob = "lint"

// scansWorkflowName is the workflow that runs the advisory checks on main.
const scansWorkflowName = "scans.yml"

// scanRuns are the security scans. Their answer changes with no change to
// the tree (deps-check, govulncheck, trivy read the module proxy or an
// advisory database; ci-template v1.42, owner ruling 742 (1)), or they cost
// the PR pipeline time (gosec, gosec-sdk; ci-template v1.80). The CI Gate
// runs none of them: scans.yml runs every one, nightly on main.
// `make security` is the Makefile's aggregate of gosec, vuln, trivy and
// mod-verify; gosec-sdk covers sdk/go, which the root module's ./... does
// not reach.
var scanRuns = []string{"deps-check", "gosec", "gosec-sdk", "vuln", "mod-verify", "trivy", "trivy-image"}

// ciScanRuns are the commands no ci.yml step may run (scanRuns, the
// aggregate, and the prefixes that would start one of them).
var ciScanRuns = []string{"make deps-check", "make security", "make trivy", "make gosec", "make vuln", "make mod-verify"}

// nightlyWorkflowName schedules scans.yml (v1.80: no new cron).
const nightlyWorkflowName = "nightly.yml"

// scansCall is the `uses:` of the nightly job that runs scans.yml.
const scansCall = "./.github/workflows/" + scansWorkflowName

// scansRun reports whether run runs `make <target>`: literally, or as a
// field of a `for t in ...; do ... make $t` loop.
func scansRun(run, target string) bool {
	for _, line := range strings.Split(run, "\n") {
		f := strings.Fields(line)
		for i, w := range f {
			if w == "make" && i+1 < len(f) && f[i+1] == target {
				return true
			}
		}
		if len(f) > 3 && f[0] == "for" && f[2] == "in" && strings.Contains(run, "make $"+f[1]) {
			for _, w := range f[3:] {
				if strings.TrimSuffix(w, ";") == target {
					return true
				}
			}
		}
	}
	return false
}

// hermeticGateProblems checks the hermetic gate of ci-template v1.42
// (ruling 742 (1)) as v1.80 moved the scans to nightly: no ci.yml job runs
// a scan, so the CI Gate's outcome depends only on the tree under test; the
// lint job does not skip a docs-only pull request; scans.yml runs every
// scan, on no pull_request or push trigger, can be called, and its jobs
// run on the caller's schedule event; and nightly.yml calls it.
func hermeticGateProblems(ci, scans, nightly ciWorkflow) []string {
	var problems []string
	for name, job := range ci.Jobs {
		for _, s := range job.Steps {
			for _, cmd := range ciScanRuns {
				if strings.Contains(s.Run, cmd) {
					problems = append(problems, fmt.Sprintf("ci.yml job %s runs %s; ci-template v1.80 runs every scan in %s, nightly", name, cmd, scansWorkflowName))
				}
			}
		}
	}
	lint, ok := ci.Jobs[lintJob]
	if !ok {
		problems = append(problems, "ci.yml has no "+lintJob+" job")
	} else if strings.Contains(lint.If, "docs_only") {
		problems = append(problems, fmt.Sprintf("job %s's `if:` %q skips a docs-only pull request", lintJob, lint.If))
	}
	called := false
	for _, trigger := range onTriggers(scans.On) {
		switch trigger {
		case "pull_request", "pull_request_target", "push", "merge_group":
			problems = append(problems, fmt.Sprintf("%s runs on %s; its findings must never gate a change", scansWorkflowName, trigger))
		case "workflow_call":
			called = true
		}
	}
	if !called {
		problems = append(problems, scansWorkflowName+" has no workflow_call trigger; "+nightlyWorkflowName+" could not run it")
	}
	for name, job := range scans.Jobs {
		if strings.Contains(job.If, "github.event_name") && !strings.Contains(job.If, "'schedule'") {
			problems = append(problems, fmt.Sprintf("%s job %s's `if:` %q skips the nightly schedule that calls it", scansWorkflowName, name, job.If))
		}
	}
	for _, target := range scanRuns {
		found := false
		for _, job := range scans.Jobs {
			for _, s := range job.Steps {
				found = found || scansRun(s.Run, target)
			}
		}
		if !found {
			problems = append(problems, fmt.Sprintf("%s does not run make %s; nothing would run it", scansWorkflowName, target))
		}
	}
	calls := 0
	for _, job := range nightly.Jobs {
		if job.Uses == scansCall {
			calls++
		}
	}
	if calls != 1 {
		problems = append(problems, fmt.Sprintf("%s has %d jobs calling %s; want one, or no schedule runs the scans", nightlyWorkflowName, calls, scansCall))
	}
	return problems
}

func readNamedWorkflow(t *testing.T, name string) ciWorkflow {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return parseWorkflow(t, string(b))
}

func TestCIGateIsHermetic(t *testing.T) {
	p := hermeticGateProblems(readCIWorkflow(t), readNamedWorkflow(t, scansWorkflowName), readNamedWorkflow(t, nightlyWorkflowName))
	if len(p) != 0 {
		t.Fatalf("ci.yml, scans.yml and nightly.yml depart from ci-template v1.80's hermetic gate:\n  %s", strings.Join(p, "\n  "))
	}
}

const hermeticCIFixture = `
jobs:
  lint:
    if: ${{ needs.preflight.outputs.verdict != 'pr-proven' && !github.event.pull_request.draft }}
    steps:
      - name: make lint
        if: ${{ !cancelled() && env.TOOLCHAIN_IMAGE != '' }}
        run: scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" "make lint GO_BUILD_TAGS='$GO_BUILD_TAGS'"
  image:
    if: ${{ (needs.preflight.outputs.docs_only != 'true') && !github.event.pull_request.draft }}
    steps:
      - name: make build-server build-cli-headless
        run: scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" "make build-server"
`

const hermeticScansFixture = `
on:
  workflow_call:
  workflow_dispatch:
jobs:
  scans:
    if: ${{ github.ref == 'refs/heads/main' && (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') }}
    steps:
      - name: Scans
        run: |
          scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" make deps-check || fired="$fired deps-check"
          for t in gosec gosec-sdk vuln mod-verify trivy; do
            scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" "make $t GO_BUILD_TAGS='$GO_BUILD_TAGS'" || fired="$fired $t"
          done
          scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" make trivy-image TRIVY_IMAGE_INPUT=it-image.tar
`

const hermeticNightlyFixture = `
on:
  schedule:
    - cron: '0 3 * * *'
jobs:
  security:
    uses: ./.github/workflows/scans.yml
`

func TestHermeticGateProblems_CanFail(t *testing.T) {
	if p := hermeticGateProblems(parseWorkflow(t, hermeticCIFixture), parseWorkflow(t, hermeticScansFixture), parseWorkflow(t, hermeticNightlyFixture)); len(p) != 0 {
		t.Fatalf("the valid fixtures must have no problems, got %v", p)
	}
	edit := func(fixture, old, new string) string {
		if !strings.Contains(fixture, old) {
			t.Fatalf("fixture has no %q; the case would test nothing", old)
		}
		return strings.Replace(fixture, old, new, 1)
	}
	depsStep := "      - name: make deps-check\n        env:\n          IN_IMAGE_NETWORK: bridge\n        run: scripts/in-toolchain-image.sh \"$TOOLCHAIN_IMAGE\" make deps-check\n"
	securityStep := "      - name: make security\n        if: ${{ env.CI_FULL_TIER == 'true' }}\n        run: scripts/in-toolchain-image.sh \"$TOOLCHAIN_IMAGE\" make security\n"
	gosecStep := "      - name: make gosec gosec-sdk\n        run: scripts/in-toolchain-image.sh \"$TOOLCHAIN_IMAGE\" \"make gosec gosec-sdk GO_BUILD_TAGS='$GO_BUILD_TAGS'\"\n"
	scansLoop := "for t in gosec gosec-sdk vuln mod-verify trivy; do"
	cases := map[string]struct{ ci, scans, nightly, want string }{
		// v1.28.0's placement, which failed pull requests on a new advisory.
		"deps-check in lint": {edit(hermeticCIFixture, "  image:\n", depsStep+"  image:\n"), hermeticScansFixture, hermeticNightlyFixture,
			"ci.yml job lint runs make deps-check"},
		"security in image, full tier": {hermeticCIFixture + securityStep, hermeticScansFixture, hermeticNightlyFixture,
			"ci.yml job image runs make security"},
		"trivy-image in image": {hermeticCIFixture + "      - name: trivy image\n        run: make trivy-image TRIVY_IMAGE_INPUT=it-image.tar\n", hermeticScansFixture, hermeticNightlyFixture,
			"ci.yml job image runs make trivy"},
		// v1.79's placement, which v1.80 moved to nightly for pipeline time.
		"gosec back in lint": {edit(hermeticCIFixture, "  image:\n", gosecStep+"  image:\n"), hermeticScansFixture, hermeticNightlyFixture,
			"ci.yml job lint runs make gosec"},
		"no lint job": {edit(hermeticCIFixture, "  lint:\n", "  lint-x:\n"), hermeticScansFixture, hermeticNightlyFixture, "has no lint job"},
		"lint skips docs-only": {edit(hermeticCIFixture, "    if: ${{ needs.preflight.outputs.verdict != 'pr-proven' && !github.event.pull_request.draft }}", "    if: ${{ needs.preflight.outputs.docs_only != 'true' }}"),
			hermeticScansFixture, hermeticNightlyFixture, "skips a docs-only pull request"},
		"scans on pull_request": {hermeticCIFixture, edit(hermeticScansFixture, "  workflow_dispatch:\n", "  workflow_dispatch:\n  pull_request:\n"), hermeticNightlyFixture,
			"scans.yml runs on pull_request"},
		"scans on push": {hermeticCIFixture, edit(hermeticScansFixture, "  workflow_dispatch:\n", "  workflow_dispatch:\n  push:\n"), hermeticNightlyFixture,
			"scans.yml runs on push"},
		"scans not callable": {hermeticCIFixture, edit(hermeticScansFixture, "  workflow_call:\n", ""), hermeticNightlyFixture,
			"no workflow_call trigger"},
		// v1.0.0's dispatch-only job: called by the nightly, it would skip.
		"scans skip the schedule": {hermeticCIFixture, edit(hermeticScansFixture, "github.event_name == 'schedule' || ", ""), hermeticNightlyFixture,
			"skips the nightly schedule"},
		"scans without deps-check": {hermeticCIFixture, edit(hermeticScansFixture, "make deps-check ", "make build "), hermeticNightlyFixture,
			"scans.yml does not run make deps-check"},
		"scans without trivy-image": {hermeticCIFixture, edit(hermeticScansFixture, "make trivy-image", "make build"), hermeticNightlyFixture,
			"scans.yml does not run make trivy-image"},
		// make security ran gosec-sdk too; the root's ./... does not reach sdk/go.
		"scans without gosec-sdk": {hermeticCIFixture, edit(hermeticScansFixture, scansLoop, strings.Replace(scansLoop, " gosec-sdk", "", 1)), hermeticNightlyFixture,
			"scans.yml does not run make gosec-sdk"},
		"scans without vuln": {hermeticCIFixture, edit(hermeticScansFixture, scansLoop, strings.Replace(scansLoop, " vuln", "", 1)), hermeticNightlyFixture,
			"scans.yml does not run make vuln"},
		"scans without mod-verify": {hermeticCIFixture, edit(hermeticScansFixture, scansLoop, strings.Replace(scansLoop, " mod-verify", "", 1)), hermeticNightlyFixture,
			"scans.yml does not run make mod-verify"},
		"scans loop not running make": {hermeticCIFixture, edit(hermeticScansFixture, "\"make $t ", "\"echo $t "), hermeticNightlyFixture,
			"scans.yml does not run make gosec;"},
		"nightly does not call scans": {hermeticCIFixture, hermeticScansFixture, edit(hermeticNightlyFixture, "scans.yml", "other.yml"),
			"nightly.yml has 0 jobs calling"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			p := hermeticGateProblems(parseWorkflow(t, tc.ci), parseWorkflow(t, tc.scans), parseWorkflow(t, tc.nightly))
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, tc.want) }) {
				t.Fatalf("want a problem containing %q, got %q", tc.want, p)
			}
		})
	}
}
