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

// console-pin.yml opens the pull request that pins another console release
// (#3210). It holds a token that writes to the repository and takes a value
// from whoever starts it, so these gates hold its trigger, its permissions
// and the way that value reaches a shell, and run its steps against stubs.

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

const (
	consolePinWorkflowName = "console-pin.yml"
	consolePinBranch       = "row/3210-console-pin"

	consolePinVersionStep = "Check the version"
	consolePinBumpStep    = "Pin the release"
	consolePinCommitStep  = "Commit to the console pin branch"
	consolePinPRStep      = "Open the PR and label it"
	consolePinCIStep      = "Dispatch CI on the console pin branch"

	consolePinBumpCall = `scripts/stage-console.sh bump "$VERSION"`
)

// consolePinWorkflow is the part of the workflow these gates rule on.
type consolePinWorkflow struct {
	On          map[string]any           `yaml:"on"`
	Permissions map[string]string        `yaml:"permissions"`
	Concurrency map[string]string        `yaml:"concurrency"`
	Env         map[string]string        `yaml:"env"`
	Jobs        map[string]consolePinJob `yaml:"jobs"`
}

// consolePinJob is the part of its job these gates rule on.
type consolePinJob struct {
	If              string            `yaml:"if"`
	Permissions     any               `yaml:"permissions"`
	Env             map[string]string `yaml:"env"`
	ContinueOnError string            `yaml:"continue-on-error"`
	Steps           []releaseStep     `yaml:"steps"`
}

func parseConsolePinWorkflow(src string) (consolePinWorkflow, error) {
	var wf consolePinWorkflow
	c := gocodecyaml.New[consolePinWorkflow]()
	err := c.Unmarshal([]byte(src), &wf)
	return wf, err
}

func readConsolePinWorkflow(t *testing.T) string {
	t.Helper()
	b, err := openRepo(t).ReadFile(".github/workflows/" + consolePinWorkflowName)
	if err != nil {
		t.Fatalf("read %s: %v", consolePinWorkflowName, err)
	}
	return string(b)
}

// consolePinTriggerProblems lists where the workflow starts by anything but a
// dispatch that names one version.
func consolePinTriggerProblems(src string) []string {
	wf, err := parseConsolePinWorkflow(src)
	if err != nil {
		return []string{"does not parse: " + err.Error()}
	}
	if got := slices.Sorted(maps.Keys(wf.On)); !slices.Equal(got, []string{"workflow_dispatch"}) {
		return []string{fmt.Sprintf("is triggered by %q, want workflow_dispatch alone", got)}
	}
	dispatch, _ := wf.On["workflow_dispatch"].(map[string]any)
	inputs, _ := dispatch["inputs"].(map[string]any)
	in, _ := inputs["version"].(map[string]any)
	_, hasDefault := in["default"]
	if len(inputs) != 1 || in["required"] != true || in["type"] != "string" || hasDefault {
		return []string{"does not take one required string input, version, without a default"}
	}
	return nil
}

// consolePinProblems lists where the workflow departs from one job on main
// that hands its input to the shell through the environment, pins with
// stage-console.sh and keeps one branch and one pull request.
func consolePinProblems(src string) []string {
	wf, err := parseConsolePinWorkflow(src)
	if err != nil {
		return []string{"does not parse: " + err.Error()}
	}
	var p []string
	need := func(good bool, problem string) {
		if !good {
			p = append(p, problem)
		}
	}
	need(maps.Equal(wf.Permissions, map[string]string{"contents": "write", "pull-requests": "write", "actions": "write"}),
		"permissions are not contents, pull-requests and actions: write alone")
	need(wf.Concurrency["group"] == "console-pin-${{ github.repository }}" && wf.Concurrency["cancel-in-progress"] == "false",
		"two runs can work on the branch at the same time, or one cancels another")
	need(wf.Env["BRANCH"] == consolePinBranch, "the env does not set BRANCH: "+consolePinBranch)

	job, ok := wf.Jobs["pin"]
	if !ok || len(wf.Jobs) != 1 || len(job.Steps) == 0 {
		return append(p, "does not have the one job pin, with steps")
	}
	need(job.If == "${{ github.ref == 'refs/heads/main' }}", "the job does not run on main only")
	need(job.Permissions == nil, "the job sets permissions of its own")
	need(job.ContinueOnError == "", "the job tolerates a failure")
	need(job.Env["VERSION"] == "${{ inputs.version }}", "the job's env does not set VERSION to the input")
	need(strings.Count(src, "inputs.") == 1, "the input is read somewhere else than the job's VERSION")
	need(!strings.Contains(src, "secrets."), "reads a secret; the run's own token is enough")

	bumps := 0
	for i, s := range job.Steps {
		need(!strings.Contains(s.Run, "${{"), fmt.Sprintf("step %q puts an expression inside its script", s.Name))
		need(s.ContinueOnError == "", fmt.Sprintf("step %q tolerates a failure", s.Name))
		if strings.HasPrefix(s.Uses, "actions/checkout@") {
			need(s.With["persist-credentials"] == "false", "the checkout leaves the token in .git/config")
		}
		if i == 0 {
			need(s.Name == consolePinVersionStep, "the version is not checked before anything else runs")
		}
		if strings.Contains(s.Run, "stage-console.sh") {
			bumps++
			need(s.Name == consolePinBumpStep && strings.Contains(s.Run, consolePinBumpCall), "does not pin with "+consolePinBumpCall)
		}
		// What comes from the network runs without the token.
		need(s.Env["GH_TOKEN"] == "" || !strings.Contains(s.Run, "stage-console.sh") && !strings.Contains(s.Run, "go install"),
			fmt.Sprintf("step %q has the token beside a fetched tool", s.Name))
	}
	need(bumps == 1, "does not run stage-console.sh once")
	// A pull request opened with the run's own token starts no CI, so the last step starts it.
	last := job.Steps[len(job.Steps)-1]
	need(last.Name == consolePinCIStep && last.If == "${{ steps.pr.outputs.number != '' }}" && last.Env["GH_TOKEN"] != "" &&
		last.Run == `gh api "repos/$REPO/actions/workflows/ci.yml/dispatches" -f ref="$BRANCH"` &&
		strings.Contains(src, `echo "number=$PR" >> "$GITHUB_OUTPUT"`), "does not start CI on the branch of its pull request")
	need(job.Env["GH_TOKEN"] == "" && wf.Env["GH_TOKEN"] == "", "every step has the token")

	for _, tool := range []string{"oras.land/oras/cmd/oras@$ORAS_VERSION", "github.com/sigstore/cosign/v3/cmd/cosign@$COSIGN_VERSION"} {
		need(strings.Contains(src, `go install "`+tool+`"`), "does not install "+tool)
	}
	for _, want := range []string{"createCommitOnBranch(input: $in)", "expectedHeadOid: $h", ".verification.verified"} {
		need(strings.Contains(src, want), "lacks "+want+": the commit must be signed, on the expected head and checked")
	}
	need(!strings.Contains(src, "git push") && !strings.Contains(src, `"repos/$REPO/git/commits"`), "writes a commit GitHub does not sign")
	need(strings.Count(src, `gh api "repos/$REPO/pulls" --input -`) == 1, "does not open a pull request in one place")
	need(strings.Contains(src, `gh api -X PATCH "repos/$REPO/pulls/$PR" --input -`), "leaves an open pull request with the text of another version")
	need(strings.Contains(src, "'Refs #3210.'") && !strings.Contains(src, "Closes #"), "the PR body does not refer to #3210, or closes an issue")

	p = append(p, depsBumpRecoveryProblems(src)...)
	return append(p, depsBumpBranchDeleteProblems(src)...)
}

// consolePinScript returns the script of the step called name.
func consolePinScript(t *testing.T, name string) string {
	t.Helper()
	wf, err := parseConsolePinWorkflow(readConsolePinWorkflow(t))
	if err != nil {
		t.Fatalf("parse %s: %v", consolePinWorkflowName, err)
	}
	for _, s := range wf.Jobs["pin"].Steps {
		if s.Name == name && s.Run != "" {
			return s.Run
		}
	}
	t.Fatalf("%s has no step %q with a script", consolePinWorkflowName, name)
	return ""
}

// consolePinStubs are shell functions in place of the commands the steps run.
// Every gh call is a line in calls.log. GH_BRANCH and GH_PR say what is there
// already, GH_VERIFIED what GitHub says of the commit, GH_CREATE=fail refuses
// the new pull request.
const consolePinStubs = `
gh() {
  echo "$*" >> calls.log
  case "$*" in
    *"-X DELETE"*) ;;
    *"-X PATCH"*) cat >/dev/null ;;
    *"git/ref/heads/"*) [ -n "$GH_BRANCH" ] ;;
    *"git/refs"*) ;;
    *graphql*) cat >/dev/null; echo c0ffee ;;
    *"/commits/c0ffee"*) echo "$GH_VERIFIED" ;;
    *"pulls?state=open"*) echo "$GH_PR" ;;
    *"/labels"*) ;;
    *"/pulls --input"*) cat >/dev/null; [ "$GH_CREATE" != fail ] && echo 77 ;;
    *) echo "unexpected gh call: $*" >&2; return 2 ;;
  esac
}
jq() { case " $* " in *" -n "*) ;; *) cat >/dev/null ;; esac; echo '{}'; }
sleep() { :; }
git() { [ "$GIT_DIFF" != fail ] || return 128; [ -z "$GIT_DIFF" ] || echo scripts/console-pins.sh; }
scripts/stage-console.sh() { printf '[%s]' "$@" >> bump.log; [ "$BUMP" != fail ]; }
`

// runConsolePinStep runs one step against the stubs. It returns the step's
// error and output, the gh calls it made and what it wrote to GITHUB_ENV.
func runConsolePinStep(t *testing.T, dir, name string, env ...string) (out, calls, written string, err error) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "scripts"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "scripts", "console-pins.sh"), []byte("CONSOLE_VERSION=1.2.3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{
		"REPO=o/r", "BRANCH=" + consolePinBranch, "BASE_SHA=abc123", "VERSION=v1.2.3", "PR=",
		"RUNNER_TEMP=" + dir, "GITHUB_ENV=" + filepath.Join(dir, "env"), "GITHUB_OUTPUT=" + filepath.Join(dir, "output"),
		"GH_BRANCH=", "GH_PR=", "GH_VERIFIED=true", "GH_CREATE=", "GIT_DIFF=", "BUMP=", "BUMP_BRANCH_CREATED=",
	}
	out, err = runStep(dir, consolePinStubs+consolePinScript(t, name), append(base, env...)...)
	read := func(name string) string {
		b, readErr := os.ReadFile(filepath.Join(dir, name))
		if readErr != nil && !os.IsNotExist(readErr) {
			t.Fatal(readErr)
		}
		return string(b)
	}
	return out, read("calls.log"), read("env"), err
}

func TestConsolePinWorkflow_OpensOnePullRequest(t *testing.T) {
	for _, p := range consolePinProblems(readConsolePinWorkflow(t)) {
		t.Errorf("%s: %s", consolePinWorkflowName, p)
	}

	const (
		open   = "api repos/o/r/pulls --input"
		update = "api -X PATCH repos/o/r/pulls/41 --input"
		label  = "/labels"
		del    = "api -X DELETE repos/o/r/git/refs/heads/" + consolePinBranch
		create = "api repos/o/r/git/refs -f ref=refs/heads/" + consolePinBranch
	)

	t.Run("only a version passes", func(t *testing.T) {
		for version, want := range map[string]bool{
			"1.2.3": true, "v1.2.3": true, "1.2.3-rc.1": true, "v0.1.0-alpha": true,
			"": false, "none": false, "main": false, "1.2": false, "1.2.3-": false, "vv1.2.3": false,
			"--help": false, "1.2.3 ": false, "1.2.3;id": false, "$(id)": false, "1.2.3\nX=1": false, "X\n1.2.3": false,
		} {
			out, _, written, err := runConsolePinStep(t, t.TempDir(), consolePinVersionStep, "VERSION="+version)
			if (err == nil) != want {
				t.Errorf("version %q: error = %v, want accepted = %v\n%s", version, err, want, out)
			}
			if written != "" || (!want && strings.Count(out, "\n") != 1) {
				t.Errorf("version %q: a refusal is one line and nothing is kept, got %q and %q", version, out, written)
			}
		}
	})

	t.Run("the version is pinned", func(t *testing.T) {
		for name, tc := range map[string]struct {
			env     []string
			ok      bool
			written string
		}{
			"another release":     {[]string{"GIT_DIFF=changed"}, true, "CHANGED=scripts/console-pins.sh\n"},
			"the pinned release":  {nil, true, "CHANGED=\n"},
			"the bump is refused": {[]string{"BUMP=fail", "GIT_DIFF=changed"}, false, ""},
			"git fails":           {[]string{"GIT_DIFF=fail"}, false, ""},
		} {
			dir := t.TempDir()
			out, _, written, err := runConsolePinStep(t, dir, consolePinBumpStep, tc.env...)
			if (err == nil) != tc.ok || written != tc.written {
				t.Errorf("%s: error = %v, GITHUB_ENV = %q, want ok = %v and %q\n%s", name, err, written, tc.ok, tc.written, out)
			}
			if args, _ := os.ReadFile(filepath.Join(dir, "bump.log")); string(args) != "[bump][v1.2.3]" {
				t.Errorf("%s: stage-console.sh got %s", name, args)
			}
		}
	})

	t.Run("one branch is kept", func(t *testing.T) {
		for name, tc := range map[string]struct {
			env               []string
			ok, creates, dels bool
		}{
			"a new branch":               {nil, true, true, false},
			"the open PR's branch":       {[]string{"GH_BRANCH=1"}, true, false, false},
			"an unsigned commit":         {[]string{"GH_VERIFIED=false"}, false, true, true},
			"an unsigned commit on a PR": {[]string{"GH_BRANCH=1", "GH_VERIFIED=false"}, false, false, false},
		} {
			out, calls, _, err := runConsolePinStep(t, t.TempDir(), consolePinCommitStep, tc.env...)
			if (err == nil) != tc.ok || strings.Contains(calls, create) != tc.creates || strings.Contains(calls, del) != tc.dels {
				t.Errorf("%s: error = %v, want %+v\n%s\ngh calls:\n%s", name, err, tc, out, calls)
			}
		}
	})

	t.Run("one pull request is kept", func(t *testing.T) {
		for name, tc := range map[string]struct {
			env                               []string
			ok, opens, updates, labels, drops bool
		}{
			"none is open":                 {nil, true, true, false, true, false},
			"one is open":                  {[]string{"PR=41"}, true, false, true, false, false},
			"one was opened meanwhile":     {[]string{"GH_CREATE=fail", "GH_PR=41"}, true, true, true, false, false},
			"it cannot be opened":          {[]string{"GH_CREATE=fail", "BUMP_BRANCH_CREATED=1"}, false, true, false, false, true},
			"nor on a branch from earlier": {[]string{"GH_CREATE=fail"}, false, true, false, false, false},
		} {
			out, calls, _, err := runConsolePinStep(t, t.TempDir(), consolePinPRStep, tc.env...)
			got := []bool{err == nil, strings.Contains(calls, open), strings.Contains(calls, update), strings.Contains(calls, label), strings.Contains(calls, del)}
			if want := []bool{tc.ok, tc.opens, tc.updates, tc.labels, tc.drops}; !slices.Equal(got, want) {
				t.Errorf("%s: ok, opens, updates, labels, deletes = %v, want %v\n%s\ngh calls:\n%s", name, got, want, out, calls)
			}
		}
	})
}

func TestConsolePinWorkflow_HasNoSchedule(t *testing.T) {
	for _, p := range consolePinTriggerProblems(readConsolePinWorkflow(t)) {
		t.Errorf("%s: %s", consolePinWorkflowName, p)
	}
}

// TestConsolePinWorkflow_CanFail proves each rule sees the change it is for.
func TestConsolePinWorkflow_CanFail(t *testing.T) {
	src := readConsolePinWorkflow(t)
	problems := func(src string) []string {
		return append(consolePinTriggerProblems(src), consolePinProblems(src)...)
	}
	for name, tc := range map[string]struct{ from, to, want string }{
		"a schedule":            {"  workflow_dispatch:\n", "  schedule:\n    - cron: '0 4 * * *'\n  workflow_dispatch:\n", "is triggered by"},
		"another trigger":       {"  workflow_dispatch:\n", "  push:\n  workflow_dispatch:\n", "is triggered by"},
		"an optional version":   {"required: true", "required: false", "one required string input"},
		"a default version":     {"required: true", "required: true\n        default: '1.2.3'", "one required string input"},
		"any branch":            {"    if: ${{ github.ref == 'refs/heads/main' }}\n", "", "on main only"},
		"a wider token":         {"  actions: write", "  actions: write\n  packages: write", "permissions are not"},
		"a job's own token":     {"    timeout-minutes:", "    permissions: write-all\n    timeout-minutes:", "permissions of its own"},
		"a secret":              {"GH_TOKEN: ${{ github.token }}", "GH_TOKEN: ${{ secrets.PIN_TOKEN }}", "reads a secret"},
		"a cancelled run":       {"cancel-in-progress: false", "cancel-in-progress: true", "cancels another"},
		"a branch per version":  {"BRANCH: " + consolePinBranch, "BRANCH: ci/console-pin", "does not set BRANCH"},
		"an inline expression":  {consolePinBumpCall, `scripts/stage-console.sh bump "${{ inputs.version }}"`, "an expression inside its script"},
		"the input read twice":  {"GH_TOKEN: ${{ github.token }}", "GH_TOKEN: ${{ github.token }}\n          V: ${{ github.event.inputs.version }}", "read somewhere else"},
		"an unchecked version":  {"- name: " + consolePinVersionStep, "- name: Say hello", "not checked before"},
		"a pin by hand":         {consolePinBumpCall, "scripts/stage-console.sh fetch", "does not pin with"},
		"no pin":                {consolePinBumpCall, "true", "stage-console.sh once"},
		"a tolerated failure":   {"      - name: " + consolePinBumpStep + "\n", "      - name: " + consolePinBumpStep + "\n        continue-on-error: true\n", "tolerates a failure"},
		"a kept credential":     {"persist-credentials: false", "persist-credentials: true", "leaves the token"},
		"the token everywhere":  {"      VERSION: ${{ inputs.version }}", "      VERSION: ${{ inputs.version }}\n      GH_TOKEN: ${{ github.token }}", "every step has the token"},
		"the token at the pin":  {"      - name: " + consolePinBumpStep + "\n", "      - name: " + consolePinBumpStep + "\n        env:\n          GH_TOKEN: ${{ github.token }}\n", "beside a fetched tool"},
		"a floating tool":       {"cosign@$COSIGN_VERSION", "cosign@latest", "does not install"},
		"no expected head":      {"expectedHeadOid: $h", "head: $h", "lacks expectedHeadOid"},
		"an unsigned commit":    {"gh api graphql --input -", `gh api "repos/$REPO/git/commits" --input -`, "does not sign"},
		"a second PR":           {"          version=${VERSION#v}\n          payload=", "          gh api \"repos/$REPO/pulls\" --input - </dev/null\n          version=${VERSION#v}\n          payload=", "in one place"},
		"stale text":            {`gh api -X PATCH "repos/$REPO/pulls/$PR" --input -`, "cat", "text of another version"},
		"no CI":                 {"ci.yml/dispatches", "nightly.yml/dispatches", "does not start CI"},
		"CI on main":            {`-f ref="$BRANCH"`, "-f ref=main", "does not start CI"},
		"CI never reached":      {`echo "number=$PR" >> "$GITHUB_OUTPUT"`, "true", "does not start CI"},
		"no step":               {"    steps:\n", "    steps: []\n    ignored:\n", "does not have the one job pin"},
		"the row is closed":     {"'Refs #3210.'", "'Closes #3210.'", "closes an issue"},
		"a stranded branch":     {`echo "BUMP_BRANCH_CREATED=1" >> "$GITHUB_ENV"`, "true", "GITHUB_ENV"},
		"an unmerged tip drops": {`[ "$merged_head" != "$tip" ] && `, "", "refuses unless"},
	} {
		t.Run(name, func(t *testing.T) {
			broken := strings.Replace(src, tc.from, tc.to, 1)
			if broken == src {
				t.Fatalf("the case changes nothing: %q is not in the workflow", tc.from)
			}
			if p := problems(broken); !strings.Contains(strings.Join(p, "\n"), tc.want) {
				t.Fatalf("want a problem naming %q, got %q", tc.want, p)
			}
		})
	}
	if p := problems("jobs: ["); len(p) == 0 {
		t.Error("a file that is not YAML has no problem")
	}
}
