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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// draftSkipCIPath is the workflow whose draft skip ruling 214 requires.
var draftSkipCIPath = filepath.Join("..", "..", ".github", "workflows", "ci.yml")

// draftSkipGateJob is the one job that runs on a draft, to fail it.
const draftSkipGateJob = "ci-gate"

// draftSkipCondition is the clause every other job's if: carries.
const draftSkipCondition = "!github.event.pull_request.draft"

type draftSkipWorkflow struct {
	On struct {
		PullRequest struct {
			Types []string `yaml:"types"`
		} `yaml:"pull_request"`
	} `yaml:"on"`
	Jobs map[string]struct {
		If    string `yaml:"if"`
		Needs any    `yaml:"needs"`
		Steps []struct {
			Env map[string]any `yaml:"env"`
			Run string         `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

func loadDraftSkipWorkflow(t *testing.T) draftSkipWorkflow {
	t.Helper()
	raw, err := os.ReadFile(draftSkipCIPath)
	if err != nil {
		t.Fatalf("read %s: %v", draftSkipCIPath, err)
	}
	var wf draftSkipWorkflow
	if err := gocodecyaml.New[draftSkipWorkflow]().Unmarshal(raw, &wf); err != nil {
		t.Fatalf("parse %s: %v", draftSkipCIPath, err)
	}
	// Discovery floor: every assertion below is inside a loop.
	if len(wf.Jobs) < 10 {
		t.Fatalf("%s: found %d jobs, want at least 10", draftSkipCIPath, len(wf.Jobs))
	}
	return wf
}

func TestCIDraftSkip_EveryJobButGateSkipsOnDraft(t *testing.T) {
	wf := loadDraftSkipWorkflow(t)
	for name, job := range wf.Jobs {
		if name == draftSkipGateJob {
			continue
		}
		if name == templateHarnessJob {
			// ci-template v1.78 (DS-11253): template-harness-tests.py H0 pins
			// this job's if: verbatim, so it cannot carry the clause. It needs
			// preflight alone and its if: has no always() or other status
			// function, so a draft's skipped preflight skips it too.
			needs, _ := job.Needs.([]any)
			if len(needs) != 1 || needs[0] != "preflight" || strings.Contains(job.If, "()") ||
				!strings.Contains(wf.Jobs["preflight"].If, draftSkipCondition) {
				t.Errorf("job %s: needs %v, if: %q; want needs [preflight] alone, no status function, and preflight's if: holding %q (ruling 214)",
					name, job.Needs, job.If, draftSkipCondition)
			}
			continue
		}
		if want, ok := outsideGate[name]; ok && (name == queueSweepJob || name == affectedAuditJob) {
			// ci-template v1.86.0: the queue sweep runs on merge_group alone
			// and the audit on the schedule alone, so no pull_request run,
			// draft or not, runs either. ci_tiers_test.go pins both if:s.
			if job.If != want || strings.Contains(job.If, "pull_request") {
				t.Errorf("job %s: if: %q; want %q, never a pull_request run (ruling 214)", name, job.If, want)
			}
			continue
		}
		if name == failureIssueJob {
			// ci-template v1.81: failure-issue runs only on a schedule run
			// (the handbook template's if: carries no draft clause), so a
			// pull_request run, draft or not, never runs it. Its if: is
			// pinned verbatim, which holds the schedule-only term.
			if job.If != failureIssueIf || !strings.Contains(job.If, "github.event_name == 'schedule'") {
				t.Errorf("job %s: if: %q; want %q, schedule runs only (ci-template v1.81, ruling 214)", name, job.If, failureIssueIf)
			}
			continue
		}
		if !strings.Contains(job.If, draftSkipCondition) {
			t.Errorf("job %s: if: %q lacks %q (ruling 214)", name, job.If, draftSkipCondition)
		}
	}
}

func TestCIDraftSkip_GateRunsAndFailsOnDraft(t *testing.T) {
	gate, ok := loadDraftSkipWorkflow(t).Jobs[draftSkipGateJob]
	if !ok {
		t.Fatalf("no %s job", draftSkipGateJob)
	}
	if strings.Contains(gate.If, draftSkipCondition) {
		t.Errorf("%s skips on a draft; a skipped gate is not a failed one", draftSkipGateJob)
	}
	for _, step := range gate.Steps {
		env, _ := step.Env["DRAFT"].(string)
		if strings.Contains(env, "github.event.pull_request.draft == true") &&
			strings.Contains(step.Run, `"$DRAFT" = "true"`) && strings.Contains(step.Run, "exit 1") {
			return
		}
	}
	t.Errorf("%s has no step that fails when DRAFT is true", draftSkipGateJob)
}

// TestCIDraftSkip_DraftLiftTrigger: a draft runs no CI, so marking the PR
// ready must start the run itself (ready_for_review, ci-template v1.35.3,
// DS-8544); without it the lift waits for a push. edited stays out: a title or
// body edit changes no code.
func TestCIDraftSkip_DraftLiftTrigger(t *testing.T) {
	types := loadDraftSkipWorkflow(t).On.PullRequest.Types
	if !slices.Contains(types, "synchronize") {
		t.Fatalf("pull_request types %v lack synchronize; the floor under this check", types)
	}
	if !slices.Contains(types, "ready_for_review") {
		t.Errorf("pull_request types %v lack ready_for_review; a draft lift would start no run until a push (DS-8544)", types)
	}
	if slices.Contains(types, "edited") {
		t.Errorf("pull_request types %v include edited; a title or body edit changes no code", types)
	}
}

// withoutDraftSkip returns the condition a job's if: carries besides the
// ruling 214 draft skip, unwrapped from ${{ }}, so the tier checks compare
// the tier condition alone.
func withoutDraftSkip(cond string) string {
	c := strings.TrimSpace(cond)
	if c == "${{ "+draftSkipCondition+" }}" {
		return ""
	}
	if s, ok := strings.CutPrefix(c, "${{ ("); ok {
		if s, ok := strings.CutSuffix(s, ") && "+draftSkipCondition+" }}"); ok {
			return s
		}
	}
	if s, ok := strings.CutPrefix(c, "${{ "); ok {
		if s, ok := strings.CutSuffix(s, " }}"); ok {
			return s
		}
	}
	return c
}

func TestWithoutDraftSkip(t *testing.T) {
	for in, want := range map[string]string{
		"${{ " + draftSkipCondition + " }}":                         "",
		"${{ (" + fullTierIf + ") && " + draftSkipCondition + " }}": fullTierIf,
		fullTierIf:                  fullTierIf,
		"${{ " + fullTierIf + " }}": fullTierIf,
		"":                          "",
	} {
		if got := withoutDraftSkip(in); got != want {
			t.Errorf("withoutDraftSkip(%q) = %q, want %q", in, got, want)
		}
	}
}
