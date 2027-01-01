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

import (
	"strings"
	"testing"
)

// ciGateIf is CI Gate's job-level if: (ci-template v1.53, ruling 1087).
// On a pull request event it is always(): a cancelled PR run still posts a
// failing gate, because a skipped required check counts as passed. Off
// pull_request it is !cancelled(): a main run a newer push cancelled posts
// no gate result, and a run that is not cancelled still reaches the gate
// when a need failed or skipped, so the gate fails closed (Codex on #1680).
// ci-template v1.64 (#1837): a merge_group run keeps always() as a pull
// request does, so a cancelled queue run still posts a failing gate.
// ci-template v1.67 (Tenant Agent order 2026-12-01 18:17Z): with the
// repository variable CI_MERGE_QUEUE `true`, a pull request's gate takes
// !cancelled(); merge_group keeps always().
// ci-template v1.73 (item 408): under the merge queue a draft pull
// request's held run skips the gate.
const ciGateIf = "${{ ((github.event_name == 'merge_group' || (startsWith(github.event_name, 'pull_request') && vars.CI_MERGE_QUEUE != 'true')) && always() || !cancelled()) && !(github.event_name == 'pull_request' && vars.CI_MERGE_QUEUE == 'true' && needs.preflight.result == 'success' && needs.preflight.outputs.verdict == 'held' && startsWith(needs.preflight.outputs.hold, 'draft')) }}"

// ciGateIfProblem returns "" when cond, whitespace collapsed, is ciGateIf,
// and otherwise what is wrong with it.
func ciGateIfProblem(cond string) string {
	if strings.Join(strings.Fields(cond), " ") == ciGateIf {
		return ""
	}
	return "ci-gate's if: is " + cond + ", not " + ciGateIf +
		": a pull request must reach the gate on always() and every other event on !cancelled()"
}

func TestCIGateIf(t *testing.T) {
	wf := parseWorkflow(t, readCIBody(t))
	gate, ok := wf.Jobs[ciGateJob]
	if !ok {
		t.Fatalf("ci.yml has no %s job", ciGateJob)
	}
	if p := ciGateIfProblem(gate.If); p != "" {
		t.Error(p)
	}
}

// TestCIGateIfCanFail: each mutation changes when the required check runs,
// and the checker must refuse it.
func TestCIGateIfCanFail(t *testing.T) {
	for name, cond := range map[string]string{
		"!cancelled() alone (a cancelled PR run skips the required check)": "${{ !cancelled() }}",
		"success() (a failed need skips the gate)":                         "${{ success() }}",
		"always() alone (a superseded main run posts a red gate)":          "${{ always() }}",
		"the arms swapped":                                                "${{ startsWith(github.event_name, 'pull_request') && !cancelled() || always() }}",
		"no condition (success() by default)":                             "",
		"pull_request only, no pull_request_target":                       "${{ github.event_name == 'pull_request' && always() || !cancelled() }}",
		"no merge_group (a cancelled queue run skips the required check)": "${{ startsWith(github.event_name, 'pull_request') && always() || !cancelled() }}",
		"the v1.64 gate (no CI_MERGE_QUEUE)":                              "${{ (startsWith(github.event_name, 'pull_request') || github.event_name == 'merge_group') && always() || !cancelled() }}",
		"the v1.70 gate (no draft skip)":                                  "${{ (github.event_name == 'merge_group' || (startsWith(github.event_name, 'pull_request') && vars.CI_MERGE_QUEUE != 'true')) && always() || !cancelled() }}",
		"draft skip without the queue":                                    "${{ ((github.event_name == 'merge_group' || (startsWith(github.event_name, 'pull_request') && vars.CI_MERGE_QUEUE != 'true')) && always() || !cancelled()) && !(github.event_name == 'pull_request' && needs.preflight.result == 'success' && needs.preflight.outputs.verdict == 'held' && startsWith(needs.preflight.outputs.hold, 'draft')) }}",
	} {
		if ciGateIfProblem(cond) == "" {
			t.Errorf("%s: %q passed", name, cond)
		}
	}
	if p := ciGateIfProblem(strings.Replace(strings.Replace(ciGateIf, " && ", "\n  && ", 3), " || ", "\n  || ", 2)); p != "" {
		t.Errorf("a reflowed copy of the expression failed: %s", p)
	}
}
