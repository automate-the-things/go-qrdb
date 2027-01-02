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

// release.yml is tag-driven: it validates a release tag after it is pushed
// (by the operator's make release-alpha, or by release-on-push.yml) and
// publishes it. release-on-push.yml cuts one -alpha tag per green push to
// main (#2815, ruling 2123) and dispatches release.yml for it. There is no
// release bot, and release-on-push.yml's tag step is the only workflow step
// that writes tags.

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// releaseStep is the part of a step this gate rules on.
type releaseStep struct {
	Name            string            `yaml:"name"`
	If              string            `yaml:"if"`
	Uses            string            `yaml:"uses"`
	Run             string            `yaml:"run"`
	With            map[string]string `yaml:"with"`
	Env             map[string]string `yaml:"env"`
	ContinueOnError string            `yaml:"continue-on-error"`
}

// releaseJob is the part of a job this gate rules on.
type releaseJob struct {
	Env         map[string]string `yaml:"env"`
	Needs       []string          `yaml:"needs"`
	Permissions map[string]string `yaml:"permissions"`
	Steps       []releaseStep     `yaml:"steps"`
}

// releaseWorkflow is the part of the workflow this gate rules on.
type releaseWorkflow struct {
	On          map[string]yaml.Node  `yaml:"on"`
	Permissions map[string]string     `yaml:"permissions"`
	Jobs        map[string]releaseJob `yaml:"jobs"`
}

// parseReleaseWorkflow is release.yml, parsed.
func parseReleaseWorkflow(t *testing.T) releaseWorkflow {
	t.Helper()
	return decodeReleaseWorkflow(t, readReleaseWorkflow(t))
}

// decodeReleaseWorkflow is src, release.yml or a changed copy of it, parsed.
func decodeReleaseWorkflow(t *testing.T, src []byte) releaseWorkflow {
	t.Helper()
	var wf releaseWorkflow
	if err := yaml.Unmarshal(src, &wf); err != nil {
		t.Fatalf("parse release.yml: %v", err)
	}
	return wf
}

// releaseAlphaMention matches a literal invocation of the release recipe.
// It is something an operator's own shell runs now, never a workflow step --
// release.yml included, since it only runs AFTER the tag already exists.
const releaseAlphaMention = "make release-alpha"

// tagWrite matches a shell line that creates or publishes tags by hand: a
// "git tag" command, or a "git push" that targets tags specifically (the
// --tags flag or a refs/tags/ refspec). A push of an ordinary branch ref,
// such as `git push "$GIT_URL" "HEAD:refs/heads/$name"`, does not write a
// tag and must not match -- that is the merge train landing a branch, not
// a release.
// A -C or -c option before the subcommand does not hide it.
var tagWrite = regexp.MustCompile(`(^|[;&|\s])git\s+(-[Cc]\s+\S+\s+)*(tag(\s|$)|push\b[^;&|\n]*(--tags\b|refs/tags/))`)

// releaseOnPushFile is the one workflow that writes tags, and
// releaseOnPushTagSteps are the only steps in it that may: the one that reads
// the tags to choose the next version, and the one that pushes it (#2815).
const releaseOnPushFile = "release-on-push.yml"

var releaseOnPushTagSteps = map[string]bool{
	"Choose the next alpha tag": true,
	"Push the alpha tags":       true,
}

// releaseGateJobs are release.yml's gate jobs.
var releaseGateJobs = []string{"gate", "gate-sweeps", "gate-tags", "coverage", "coverage-merge"}

// releasePublishNeeds are the jobs publish must need. coverage's legs are
// reached through coverage-merge, which needs them and fails when one did;
// the two reproducible legs through reproducible-compare, which needs both.
var releasePublishNeeds = []string{"validate", "gate", "gate-sweeps", "gate-tags", "coverage-merge", "image", "reproducible-compare"}

// releaseGateCommands is the ci.yml command each gate job must run.
var releaseGateCommands = map[string][]string{
	"gate":           {"make fmt", "make vet", "make lint", "go build ./...", "make build-server"},
	"gate-sweeps":    {"make vet-tags", "make secure-analyzer"},
	"gate-tags":      {"make test-tags"},
	"coverage":       {"make coverage-leg"},
	"coverage-merge": {"make coverage-merge"},
}

// releaseWorkflowDefects returns violations of the release workflow contract.
func releaseWorkflowDefects(src []byte) []string {
	var wf releaseWorkflow
	if err := yaml.Unmarshal(src, &wf); err != nil {
		return []string{"not parseable YAML: " + err.Error()}
	}
	var defects []string

	if strings.Contains(string(src), "RELEASE_BOT") {
		defects = append(defects, "RELEASE_BOT still appears; there is no release bot in this path (release-versioning.md §1a)")
	}

	if len(wf.On) != 2 {
		defects = append(defects, "the only triggers must be push and workflow_dispatch; an extra trigger key fires a release run nobody asked for")
	}
	if dispatch, ok := wf.On["workflow_dispatch"]; !ok {
		defects = append(defects, "the triggers must include workflow_dispatch, which release-on-push.yml uses to release the tag it pushed")
	} else if dispatch.Kind != 0 && !(dispatch.Kind == yaml.ScalarNode && dispatch.Tag == "!!null") {
		defects = append(defects, "workflow_dispatch must take no inputs; the dispatched ref is the release tag")
	}
	if pushNode, ok := wf.On["push"]; !ok {
		defects = append(defects, "the trigger must be push of tags matching v*")
	} else {
		var push struct {
			Tags     []string `yaml:"tags"`
			Branches []string `yaml:"branches"`
		}
		if err := pushNode.Decode(&push); err != nil {
			defects = append(defects, "on.push is not parseable: "+err.Error())
		} else if len(push.Tags) != 1 || push.Tags[0] != "v*" {
			defects = append(defects, fmt.Sprintf("on.push.tags must be exactly [\"v*\"], got %v; a wider pattern also fires on a lockstep module's own tag", push.Tags))
		} else if len(push.Branches) != 0 {
			defects = append(defects, fmt.Sprintf("on.push.branches must be absent, got %v; a main push is released through release-on-push.yml's tag", push.Branches))
		}
	}

	for name, job := range wf.Jobs {
		for _, s := range job.Steps {
			if s.ContinueOnError != "" && s.ContinueOnError != "false" {
				defects = append(defects, "job "+name+" step "+s.Name+" has continue-on-error; a release gate's failure must fail the run")
			}
			if strings.Contains(s.Run, releaseAlphaMention) {
				defects = append(defects, "job "+name+" step "+s.Name+" runs "+releaseAlphaMention+"; no workflow may create a release tag")
			}
			for _, line := range strings.Split(s.Run, "\n") {
				if tagWrite.MatchString(line) {
					defects = append(defects, "job "+name+" step "+s.Name+" writes a tag by hand ("+strings.TrimSpace(line)+"); release-alpha, run by the operator, is the only tag writer")
				}
			}
		}
	}

	if validate, ok := wf.Jobs["validate"]; !ok {
		defects = append(defects, "no `validate` job")
	} else {
		all := concatRuns(validate.Steps)
		if !strings.Contains(all, `check-version-reconciled.sh . "${GITHUB_REF_NAME}"`) {
			defects = append(defects, "validate must check VERSION and CHANGELOG.md against the tag with check-version-reconciled.sh")
		}
		if !strings.Contains(all, "check-tag-lockstep.sh") {
			defects = append(defects, "validate must audit the lockstep tags with check-tag-lockstep.sh")
		}
		if !strings.Contains(all, "sleep") {
			defects = append(defects, "validate's lockstep audit must retry; an atomic push does not bound how soon a fetch on another connection sees every sibling tag")
		}
		if !strings.Contains(all, "-alpha") {
			defects = append(defects, "validate must accept the -alpha pre-release suffix this repository's tags use")
		}
		if !strings.Contains(all, `[ "${GITHUB_REF_TYPE}" = tag ]`) {
			defects = append(defects, "validate must refuse a dispatch on a ref that is not a tag")
		}
	}

	// The release gate is ci.yml's checks, split over jobs that each fit a
	// hosted runner's time limit (DS-7377): every command must run in the
	// job named for it, and publish must need every one of those jobs.
	for _, job := range releaseGateJobs {
		j, ok := wf.Jobs[job]
		if !ok {
			defects = append(defects, "no `"+job+"` job")
			continue
		}
		all := concatRuns(j.Steps)
		for _, want := range releaseGateCommands[job] {
			if !strings.Contains(all, want) {
				defects = append(defects, job+" must run `"+want+"`, the matching ci.yml command")
			}
		}
	}

	for _, name := range []string{"image", "publish"} {
		job := wf.Jobs[name]
		if job.Env["IMAGE"] != "ghcr.io/${{ github.repository_owner }}/go-qrdb" {
			defects = append(defects, name+" must use the repository owner's GHCR image namespace")
		}
	}

	// The pushed image is the one the two legs were found to agree on: each
	// leg builds it, reproducible-compare compares the archives, and image
	// copies leg a's archive without building or recompressing.
	for _, leg := range []string{"reproducible-a", "reproducible-b"} {
		if !strings.Contains(concatRuns(wf.Jobs[leg].Steps), "make docker-build-release BUILD_VERSION=") {
			defects = append(defects, leg+" must build the image with make docker-build-release at the tag's version")
		}
	}
	// Leg a's image, the one pushed, prints the tag's version, the commit and
	// its time before it is uploaded.
	builtImage, versionChecked := false, false
	for _, s := range wf.Jobs["reproducible-a"].Steps {
		builtImage = builtImage || strings.Contains(s.Run, "make docker-build-release ")
		if s.With["name"] == "reproducible-image-a" {
			break
		}
		versionChecked = versionChecked || builtImage && s.If == "" &&
			s.Run == `make release-image-version BUILD_VERSION="${GITHUB_REF_NAME#v}"`
	}
	if !versionChecked {
		defects = append(defects, "reproducible-a must run make release-image-version on its image before the upload")
	}
	if !strings.Contains(concatRuns(wf.Jobs["reproducible-compare"].Steps), "make repro-compare-image ") {
		defects = append(defects, "reproducible-compare must compare the two images with make repro-compare-image")
	}
	imageAfterCompare, imageFromLegA := false, false
	for _, n := range wf.Jobs["image"].Needs {
		imageAfterCompare = imageAfterCompare || n == "reproducible-compare"
	}
	for _, s := range wf.Jobs["image"].Steps {
		imageFromLegA = imageFromLegA || s.With["name"] == "reproducible-image-a"
	}
	imageRuns := concatRuns(wf.Jobs["image"].Steps)
	if !imageAfterCompare || !imageFromLegA || !strings.Contains(imageRuns, "skopeo copy --preserve-digests") ||
		strings.Contains(imageRuns, "docker push") {
		defects = append(defects, "image must need reproducible-compare and push leg a's archive with its digest kept")
	}

	if publish, ok := wf.Jobs["publish"]; !ok {
		defects = append(defects, "no `publish` job")
	} else {
		if publish.Permissions["contents"] != "write" {
			defects = append(defects, "publish must set permissions: contents: write to create the release")
		}
		needed := map[string]bool{}
		for _, n := range publish.Needs {
			needed[n] = true
		}
		for _, want := range releasePublishNeeds {
			if !needed[want] {
				defects = append(defects, "publish must need validate and every gate job, "+want+" included; it must not publish notes for a tag that failed one")
			}
		}
		all := concatRuns(publish.Steps)
		if !strings.Contains(all, "github.api_url") {
			defects = append(defects, "publish must address the forge's own API through github.api_url, not a hardcoded host")
		}
		if !strings.Contains(all, "CHANGELOG.md") {
			defects = append(defects, "publish must extract the release notes from CHANGELOG.md")
		}
	}

	return defects
}

// concatRuns joins every step's run script, so a substring check does not
// have to care which single step a command landed in.
func concatRuns(steps []releaseStep) string {
	var b strings.Builder
	for _, s := range steps {
		b.WriteString(s.Run)
		b.WriteString("\n")
	}
	return b.String()
}

func readReleaseWorkflow(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "release.yml"))
	if err != nil {
		t.Fatalf("read the Release workflow: %v", err)
	}
	return raw
}

// goDirective matches go.mod's go directive.
var goDirective = regexp.MustCompile(`(?m)^go\s+(\S+)\s*$`)

// goVersionDefect returns why the workflow's GO_VERSION is not go.mod's go
// directive, or "" when it is. The tagged tree runs under GOTOOLCHAIN=local,
// so a pin older than the directive fails at the first go command.
func goVersionDefect(workflow, gomod []byte) string {
	var wf struct {
		Env map[string]string `yaml:"env"`
	}
	if err := yaml.Unmarshal(workflow, &wf); err != nil {
		return "release.yml is not parseable YAML: " + err.Error()
	}
	m := goDirective.FindSubmatch(gomod)
	if m == nil {
		return "go.mod has no go directive"
	}
	if got, want := wf.Env["GO_VERSION"], string(m[1]); got != want {
		return fmt.Sprintf("env.GO_VERSION is %q, go.mod's go directive is %q", got, want)
	}
	return ""
}

// TestTheReleaseWorkflowRunsGoModsGoVersion is the gate on the real files.
func TestTheReleaseWorkflowRunsGoModsGoVersion(t *testing.T) {
	gomod, err := os.ReadFile(filepath.Join(repoRoot(t), "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	if d := goVersionDefect(readReleaseWorkflow(t), gomod); d != "" {
		t.Fatal(d)
	}
}

// TestTheGoVersionGateSeesADriftedPin is its negative control.
func TestTheGoVersionGateSeesADriftedPin(t *testing.T) {
	workflow := []byte("env:\n  GO_VERSION: \"1.27.2\"\n")
	for name, tc := range map[string]struct {
		gomod string
		want  string
	}{
		"an older pin":    {"module m\n\ngo 1.27.3\n", `"1.27.2"`},
		"no go directive": {"module m\n", "no go directive"},
	} {
		t.Run(name, func(t *testing.T) {
			if d := goVersionDefect(workflow, []byte(tc.gomod)); !strings.Contains(d, tc.want) {
				t.Fatalf("defect %q does not name %q", d, tc.want)
			}
		})
	}
	if d := goVersionDefect(workflow, []byte("module m\n\ngo 1.27.2\n")); d != "" {
		t.Fatalf("a matching pin reported %q", d)
	}
	if d := goVersionDefect([]byte("env: ["), []byte("go 1.27.2\n")); !strings.Contains(d, "not parseable") {
		t.Fatalf("unparseable workflow reported %q", d)
	}
}

// TestTheReleaseWorkflowIsTheRulingsReleasePath is the gate on the real file.
func TestTheReleaseWorkflowIsTheRulingsReleasePath(t *testing.T) {
	if d := releaseWorkflowDefects(readReleaseWorkflow(t)); len(d) != 0 {
		t.Fatalf("release.yml:\n  %s", strings.Join(d, "\n  "))
	}
}

// TestTheReleaseRunsOnlyForAReleaseTag runs validate's first step with the
// inputs Actions supplies. A dispatch names any ref, so a branch, and a tag
// that is not a vX.Y.Z or vX.Y.Z-alpha release, must fail the run.
func TestTheReleaseRunsOnlyForAReleaseTag(t *testing.T) {
	var run string
	for _, step := range parseReleaseWorkflow(t).Jobs["validate"].Steps {
		if step.Name == "The tag is a well-formed release version" {
			run = step.Run
			break
		}
	}
	if run == "" {
		t.Fatal("validate has no release tag check")
	}
	for _, tc := range []struct {
		name, refType, refName string
		ok                     bool
	}{
		{"an alpha tag", "tag", "v0.59.2-alpha", true},
		{"a release tag", "tag", "v0.60.0", true},
		{"a dispatch on main", "branch", "main", false},
		{"a branch named like a tag", "branch", "v0.59.2-alpha", false},
		{"a release candidate", "tag", "v0.59.2-rc.1", false},
		{"build metadata", "tag", "v0.59.2-alpha+abc", false},
		{"a module tag", "tag", "sdk/go/v0.59.2-alpha", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command("bash", "-c", run)
			cmd.Dir = t.TempDir()
			cmd.Env = append(os.Environ(), "GITHUB_REF_TYPE="+tc.refType, "GITHUB_REF_NAME="+tc.refName)
			log, err := cmd.CombinedOutput()
			if tc.ok && err != nil {
				t.Fatalf("refused %s %s: %v: %s", tc.refType, tc.refName, err, log)
			}
			if !tc.ok && err == nil {
				t.Fatalf("accepted %s %s: %s", tc.refType, tc.refName, log)
			}
		})
	}
}

// TestTheReleaseGateSeesEachWayTheWorkflowCanDrift is the negative control: a
// gate that cannot go red proves nothing, so each mutation of the real file
// must produce the defect it names.
func TestTheReleaseGateSeesEachWayTheWorkflowCanDrift(t *testing.T) {
	real := string(readReleaseWorkflow(t))
	for name, tc := range map[string]struct{ from, to, want string }{
		"a third trigger": {
			"on:\n  push:\n    tags: [\"v*\"]\n  workflow_dispatch:\n",
			"on:\n  push:\n    tags: [\"v*\"]\n  workflow_dispatch:\n  schedule:\n    - cron: \"0 0 * * *\"\n",
			"trigger",
		},
		"a main push trigger": {
			"    tags: [\"v*\"]\n",
			"    branches: [main]\n    tags: [\"v*\"]\n",
			"branches",
		},
		"no dispatch trigger": {
			"  workflow_dispatch:\n",
			"",
			"workflow_dispatch",
		},
		"a dispatch with inputs": {
			"  workflow_dispatch:\n",
			"  workflow_dispatch:\n    inputs:\n      version:\n        type: string\n",
			"no inputs",
		},
		"a dispatch on a branch": {
			"[ \"${GITHUB_REF_TYPE}\" = tag ]",
			"true",
			"not a tag",
		},
		"a hardcoded image namespace": {
			"IMAGE: ghcr.io/${{ github.repository_owner }}/go-qrdb",
			"IMAGE: ghcr.io/jeremyhahn/go-qrdb",
			"GHCR image namespace",
		},
		"a widened tag pattern": {
			"tags: [\"v*\"]",
			"tags: [\"v*\", \"sdk/go/v*\"]",
			"tags",
		},
		"a hand-written tag push": {
			"        run: |\n          set -eu\n          jq -n \\",
			"        run: |\n          set -eu\n          git push origin --tags\n          jq -n \\",
			"by hand",
		},
		"a workflow that cuts its own release": {
			"- name: gofmt\n        run: make fmt",
			"- name: gofmt\n        run: make fmt && make release-alpha",
			"release-alpha",
		},
		"no bounded retry on the lockstep audit": {
			"            sleep 3\n          done",
			"          done",
			"retry",
		},
		"no lockstep audit at all": {
			"./scripts/check-tag-lockstep.sh",
			"true",
			"lockstep",
		},
		"no VERSION/CHANGELOG reconciliation": {
			"./scripts/check-version-reconciled.sh . \"${GITHUB_REF_NAME}\"",
			"true",
			"VERSION",
		},
		"gate drops a command": {
			"run: make coverage-merge",
			"run: echo skip",
			"coverage-merge must run",
		},
		"gate-sweeps drops the tag sweep": {
			"run: make vet-tags",
			"run: echo skip",
			"make vet-tags",
		},
		"publish loses its write permission": {
			"    permissions:\n      contents: write",
			"    permissions:\n      contents: read",
			"contents: write",
		},
		"publish stops needing gate": {
			"needs: [validate, gate, gate-sweeps, gate-tags, coverage-merge, image, reproducible-compare]",
			"needs: [validate, gate-sweeps, gate-tags, coverage-merge, image, reproducible-compare]",
			"gate included",
		},
		"publish stops needing the coverage merge": {
			"needs: [validate, gate, gate-sweeps, gate-tags, coverage-merge, image, reproducible-compare]",
			"needs: [validate, gate, gate-sweeps, gate-tags, image, reproducible-compare]",
			"coverage-merge included",
		},
		"publish stops needing the image": {
			"needs: [validate, gate, gate-sweeps, gate-tags, coverage-merge, image, reproducible-compare]",
			"needs: [validate, gate, gate-sweeps, gate-tags, coverage-merge, reproducible-compare]",
			"image included",
		},
		"publish stops needing the comparison": {
			"needs: [validate, gate, gate-sweeps, gate-tags, coverage-merge, image, reproducible-compare]",
			"needs: [validate, gate, gate-sweeps, gate-tags, coverage-merge, image]",
			"reproducible-compare included",
		},
		"a leg builds no image": {
			" && make docker-build-release BUILD_VERSION=\"$REF\"",
			"",
			"reproducible-b must build the image",
		},
		"the image's version is not checked": {
			"        run: make release-image-version BUILD_VERSION=\"${GITHUB_REF_NAME#v}\"\n",
			"        run: 'true'\n",
			"must run make release-image-version",
		},
		"the image's version is checked against VERSION": {
			"make release-image-version BUILD_VERSION=\"${GITHUB_REF_NAME#v}\"",
			"make release-image-version",
			"must run make release-image-version",
		},
		"the image is uploaded before its version is checked": {
			"      - name: Check the release image's version\n",
			"      - uses: actions/upload-artifact@v6\n        with:\n          name: reproducible-image-a\n\n      - name: Check the release image's version\n",
			"must run make release-image-version",
		},
		"the images are not compared": {
			"make repro-compare-image ",
			"echo ",
			"must compare the two images",
		},
		"the image is pushed before the comparison": {
			"      - coverage-merge\n      - reproducible-compare\n",
			"      - coverage-merge\n",
			"image must need reproducible-compare",
		},
		"another leg's image is pushed": {
			"          name: reproducible-image-a\n          path: dist-image\n\n      # The login",
			"          name: reproducible-image-b\n          path: dist-image\n\n      # The login",
			"push leg a's archive",
		},
		"publish hardcodes github.com": {
			"\"${{ github.api_url }}/repos/${{ github.repository }}/releases\"",
			"\"https://api.github.com/repos/${{ github.repository }}/releases\"",
			"github.api_url",
		},
		"the release bot reappears": {
			"FORGE_TOKEN: ${{ secrets.GITHUB_TOKEN }}",
			"FORGE_TOKEN: ${{ secrets.RELEASE_BOT_TOKEN }}",
			"RELEASE_BOT",
		},
		"a release step tolerates failure": {
			"- name: gofmt\n        run: make fmt",
			"- name: gofmt\n        continue-on-error: true\n        run: make fmt",
			"continue-on-error",
		},
	} {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(real, tc.from) {
				t.Fatalf("the real workflow no longer contains %q; update this mutation", tc.from)
			}
			d := strings.Join(releaseWorkflowDefects([]byte(strings.Replace(real, tc.from, tc.to, 1))), "\n")
			if !strings.Contains(d, tc.want) {
				t.Fatalf("mutation %q not caught; defects:\n%s", name, d)
			}
		})
	}
}

// tagWriteViolations scans every workflow file under root's workflowDirs,
// release.yml included, skipping only release-on-push.yml's tag steps
// (releaseOnPushTagSteps), and returns one
// message per step whose shell `run` writes a tag or calls release-alpha,
// plus the count of files scanned. Factored out of
// TestNoWorkflowCreatesTags so a fixture tree, not just the real one, can
// drive it: a gate that has only ever run against the tree it already
// passes has never been shown that it can fail.
func tagWriteViolations(t *testing.T, root string) (violations []string, seen int) {
	t.Helper()
	for _, dir := range workflowDirs {
		entries, err := os.ReadDir(filepath.Join(root, dir))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s: %v", dir, err)
		}
		for _, e := range entries {
			if e.IsDir() || !(strings.HasSuffix(e.Name(), ".yml") || strings.HasSuffix(e.Name(), ".yaml")) {
				continue
			}
			seen++
			raw, err := os.ReadFile(filepath.Join(root, dir, e.Name()))
			if err != nil {
				t.Fatalf("read %s: %v", e.Name(), err)
			}
			var doc struct {
				Jobs map[string]struct {
					Steps []releaseStep `yaml:"steps"`
				} `yaml:"jobs"`
			}
			if err := yaml.Unmarshal(raw, &doc); err != nil {
				t.Fatalf("%s is not parseable YAML: %v", e.Name(), err)
			}
			for job, j := range doc.Jobs {
				for _, s := range j.Steps {
					if strings.Contains(s.Run, releaseAlphaMention) {
						violations = append(violations, e.Name()+" job "+job+" runs "+releaseAlphaMention+"; only the operator's own shell may")
					}
					if e.Name() == releaseOnPushFile && releaseOnPushTagSteps[s.Name] {
						continue
					}
					for _, line := range strings.Split(s.Run, "\n") {
						if tagWrite.MatchString(line) {
							violations = append(violations, e.Name()+" job "+job+" step "+s.Name+" writes tags: "+strings.TrimSpace(line))
						}
					}
				}
			}
		}
	}
	return violations, seen
}

// TestNoWorkflowCreatesTags: tags are written only by release-alpha, run by
// the operator, and by release-on-push.yml's tag steps. No other workflow
// step writes Git tags, and no workflow invokes that recipe.
func TestNoWorkflowCreatesTags(t *testing.T) {
	violations, seen := tagWriteViolations(t, repoRoot(t))
	for _, v := range violations {
		t.Error(v)
	}
	// Discovery floor: ci, nightly, release-lockstep and release itself. An empty directory walk would pass this test vacuously.
	if seen < 4 {
		t.Fatalf("scanned %d workflow files; expected at least 4", seen)
	}
}

// TestTagWriteDetectionCatchesARealTagPush is the negative control the gate
// above needs: a fixture workflow that genuinely tags and pushes tags by
// hand must still be flagged, proving tagWrite can go red at all rather than
// having been narrowed into never firing. It also plants a plain branch
// push shaped exactly like a merge-train landing step, to
// prove the narrowing did not go blind in the other direction.
func TestTagWriteDetectionCatchesARealTagPush(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, ".github", "workflows")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	const fixture = `on:
  push:
jobs:
  tag:
    steps:
      - name: cut a release tag by hand
        run: |
          git tag v9.9.9
          git push origin --tags
      - name: land a merge-train branch
        run: |
          git -C "$repo" push -q "$GIT_URL" "HEAD:refs/heads/merge-train/x" || die "cannot push"
      - name: Push the alpha tags
        run: |
          git -c user.name=x tag -a -m v9.9.9 v9.9.9
`
	if err := os.WriteFile(filepath.Join(dir, "rogue.yml"), []byte(fixture), 0o600); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	violations, _ := tagWriteViolations(t, root)
	// The third is a -c option before tag, in a step named like
	// release-on-push.yml's: the exemption is that file's, not that name's.
	if len(violations) != 3 {
		t.Fatalf("want exactly 3 tag-write violations (git tag, git push --tags, git -c ... tag), got %d: %v", len(violations), violations)
	}
	for _, v := range violations {
		if strings.Contains(v, "refs/heads") {
			t.Fatalf("a plain branch push was flagged as a tag write: %s", v)
		}
	}
}

// releaseOnPushWorkflow is the part of release-on-push.yml this gate rules on.
type releaseOnPushWorkflow struct {
	On          map[string]yaml.Node `yaml:"on"`
	Permissions map[string]string    `yaml:"permissions"`
	Concurrency struct {
		Group            string `yaml:"group"`
		CancelInProgress string `yaml:"cancel-in-progress"`
	} `yaml:"concurrency"`
	Jobs map[string]struct {
		If          string            `yaml:"if"`
		Permissions map[string]string `yaml:"permissions"`
		Steps       []releaseStep     `yaml:"steps"`
	} `yaml:"jobs"`
}

// The step names release-on-push.yml's contract and tests find its steps by.
const (
	nextTagStep  = "Choose the next alpha tag"
	pushTagsStep = "Push the alpha tags"
	dispatchStep = "Dispatch the release workflow"
)

// releaseBotEmail is the tagger of every tag release-on-push.yml pushes, which
// is how a re-run tells its own tag from one pushed by hand (#2923).
const releaseBotEmail = "41898282+github-actions[bot]@users.noreply.github.com"

// highestTagCommand is the version sort the 17:05Z design names: -alpha
// sorts below its release, so v0.60.0 is above v0.60.0-alpha, and v0.59.10
// is above v0.59.9.
const highestTagCommand = "git -c versionsort.suffix=- tag --list 'v*' --sort=-v:refname | head -1"

// releaseOnPushDefects returns violations of the #2815 per-push contract:
// one -alpha tag per green push to main, then a dispatch of release.yml.
func releaseOnPushDefects(src []byte) []string {
	var wf releaseOnPushWorkflow
	if err := yaml.Unmarshal(src, &wf); err != nil {
		return []string{"not parseable YAML: " + err.Error()}
	}
	var defects []string

	if len(wf.On) != 1 {
		defects = append(defects, "the only trigger must be workflow_run; another trigger tags a commit CI has not passed")
	}
	if node, ok := wf.On["workflow_run"]; !ok {
		defects = append(defects, "the trigger must be workflow_run of CI")
	} else {
		var run struct {
			Workflows []string `yaml:"workflows"`
			Types     []string `yaml:"types"`
			Branches  []string `yaml:"branches"`
		}
		if err := node.Decode(&run); err != nil {
			defects = append(defects, "on.workflow_run is not parseable: "+err.Error())
		} else {
			if strings.Join(run.Workflows, ",") != "CI" {
				defects = append(defects, fmt.Sprintf("on.workflow_run.workflows must be exactly [CI], got %v", run.Workflows))
			}
			if strings.Join(run.Types, ",") != "completed" {
				defects = append(defects, fmt.Sprintf("on.workflow_run.types must be exactly [completed], got %v", run.Types))
			}
			if strings.Join(run.Branches, ",") != "main" {
				defects = append(defects, fmt.Sprintf("on.workflow_run.branches must be exactly [main], got %v", run.Branches))
			}
		}
	}

	if wf.Concurrency.Group != "release-on-push" || wf.Concurrency.CancelInProgress != "false" {
		defects = append(defects, "concurrency must be {group: release-on-push, cancel-in-progress: false}, so two pushes never take one version")
	}
	for k, v := range wf.Permissions {
		if v != "read" && v != "none" {
			defects = append(defects, "the workflow-level permission "+k+" is "+v+"; only the job writes")
		}
	}
	if len(wf.Jobs) != 1 {
		defects = append(defects, fmt.Sprintf("release-on-push.yml must have exactly one job, got %d", len(wf.Jobs)))
	}

	for name, job := range wf.Jobs {
		if !strings.Contains(job.If, "github.event.workflow_run.conclusion == 'success'") ||
			!strings.Contains(job.If, "github.event.workflow_run.event == 'push'") ||
			strings.Contains(job.If, "||") || !strings.Contains(job.If, "&&") {
			defects = append(defects, "job "+name+" must run only when CI succeeded on a push: if: github.event.workflow_run.conclusion == 'success' && github.event.workflow_run.event == 'push'")
		}
		if job.Permissions["contents"] != "write" || job.Permissions["actions"] != "write" || len(job.Permissions) != 2 {
			defects = append(defects, fmt.Sprintf("job %s permissions must be exactly contents: write, actions: write, got %v", name, job.Permissions))
		}

		steps := map[string]int{}
		checkout := -1
		for i, s := range job.Steps {
			steps[s.Name] = i
			if strings.HasPrefix(s.Uses, "actions/checkout@") && checkout < 0 {
				checkout = i
			}
			if strings.Contains(s.Run, "${{") {
				defects = append(defects, "job "+name+" step "+s.Name+" expands an expression inside run; pass it through env")
			}
		}
		if checkout < 0 {
			defects = append(defects, "job "+name+" must check out the commit CI ran on")
		} else {
			with := job.Steps[checkout].With
			if with["ref"] != "${{ github.event.workflow_run.head_sha }}" {
				defects = append(defects, "the checkout must take ref: ${{ github.event.workflow_run.head_sha }}, the commit CI passed, not the branch tip")
			}
			if with["fetch-depth"] != "0" {
				defects = append(defects, "the checkout must take fetch-depth: 0, for every tag")
			}
		}

		next, okNext := steps[nextTagStep]
		push, okPush := steps[pushTagsStep]
		dispatch, okDispatch := steps[dispatchStep]
		if !okNext || !okPush || !okDispatch {
			defects = append(defects, "job "+name+" must have the steps "+nextTagStep+", "+pushTagsStep+" and "+dispatchStep)
			continue
		}
		if !(checkout < next && next < push && push < dispatch) {
			defects = append(defects, "the steps must run checkout, choose, push, dispatch, in that order")
		}

		n := job.Steps[next]
		if n.Env["HEAD_SHA"] != "${{ github.event.workflow_run.head_sha }}" {
			defects = append(defects, nextTagStep+" must read HEAD_SHA from github.event.workflow_run.head_sha")
		}
		if !strings.Contains(n.Run, `git tag --list 'v*' --points-at "${HEAD_SHA}"`) {
			defects = append(defects, nextTagStep+" must stop when a v* tag already names the commit, so a hand tag is not tagged twice")
		}
		if !strings.Contains(n.Run, `DOCS_ONLY_PATTERN='(\.md$|^docs/)'`) || !strings.Contains(n.Run, `while docs_only "${at}"; do`) {
			defects = append(defects, nextTagStep+" must choose no tag for a push that changes documentation only, by ci.yml's DOCS_ONLY_PATTERN")
		}
		if !strings.Contains(n.Run, highestTagCommand) {
			defects = append(defects, nextTagStep+" must take the highest tag with "+highestTagCommand)
		}

		if !strings.Contains(n.Run, "'<"+releaseBotEmail+">'") || !strings.Contains(n.Run, `printf 'pushed=%s\n' "${name}" >> "${GITHUB_OUTPUT}"`) {
			defects = append(defects, nextTagStep+" must output pushed for a tag whose tagger is "+releaseBotEmail+", so a re-run can dispatch it")
		}

		p := job.Steps[push]
		if p.Env["TAG"] != "${{ steps.next.outputs.tag }}" || p.If != "steps.next.outputs.tag != ''" {
			defects = append(defects, pushTagsStep+" must take TAG from steps.next.outputs.tag and run only when one was chosen")
		}
		if !strings.Contains(p.Run, "user.email='"+releaseBotEmail+"'") {
			defects = append(defects, pushTagsStep+" must tag as "+releaseBotEmail+", the tagger a re-run knows its own tag by")
		}
		if p.Env["HEAD_SHA"] != "${{ github.event.workflow_run.head_sha }}" {
			defects = append(defects, pushTagsStep+" must tag HEAD_SHA from github.event.workflow_run.head_sha")
		}
		for _, want := range []string{"./scripts/lockstep-modules.sh", `TAGS+=("${m}/${TAG}")`, "./scripts/check-tag-lockstep.sh", `"${HEAD_SHA}"`, `git push --atomic origin "${REFS[@]}"`} {
			if !strings.Contains(p.Run, want) {
				defects = append(defects, pushTagsStep+" must run "+want+": the root tag and every lockstep module's tag, on the one commit, in one atomic push")
			}
		}
		for _, bad := range []string{"--force", " -f ", "+refs/", "tag -d", "--delete"} {
			if strings.Contains(p.Run, bad) {
				defects = append(defects, pushTagsStep+" runs "+strings.TrimSpace(bad)+"; a tag that exists must fail the push, never move")
			}
		}

		d := job.Steps[dispatch]
		if d.Env["TAG"] != "${{ steps.next.outputs.tag || steps.next.outputs.pushed }}" ||
			d.If != "steps.next.outputs.tag != '' || steps.next.outputs.pushed != ''" {
			defects = append(defects, dispatchStep+" must run for the tag just pushed and for the one an earlier run pushed (steps.next.outputs.pushed)")
		}
		runs := strings.Index(d.Run, `gh run list --repo "${GITHUB_REPOSITORY}" --workflow release.yml --branch "${TAG}"`)
		release := strings.Index(d.Run, `gh api "repos/${GITHUB_REPOSITORY}/releases/tags/${TAG}"`)
		call := strings.Index(d.Run, "if gh workflow run release.yml")
		if runs < 0 || release < runs || call < release {
			defects = append(defects, dispatchStep+" must look for a Release run, then for the release, before it dispatches, so no version gets two")
		}
		if !strings.Contains(d.Run, "for attempt in 1 2 3 4 5; do") {
			defects = append(defects, dispatchStep+" must retry a failed dispatch a bounded number of times")
		}
		if !strings.HasSuffix(strings.TrimSpace(d.Run), "\nexit 1") {
			defects = append(defects, dispatchStep+" must end in exit 1 when no attempt dispatched, so a tag with no release is never green")
		}
		for _, s := range job.Steps {
			if s.ContinueOnError != "" {
				defects = append(defects, s.Name+" sets continue-on-error; a failed step must fail the run")
			}
		}
		if !strings.Contains(d.Run, `gh workflow run release.yml --ref "${TAG}"`) {
			defects = append(defects, dispatchStep+` must run gh workflow run release.yml --ref "${TAG}"; a tag pushed with the workflow token starts no workflow`)
		}
		if d.Env["GH_TOKEN"] != "${{ github.token }}" {
			defects = append(defects, dispatchStep+" must dispatch with GH_TOKEN: ${{ github.token }}")
		}
	}
	return defects
}

func readReleaseOnPushWorkflow(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", releaseOnPushFile))
	if err != nil {
		t.Fatalf("read the Release on push workflow: %v", err)
	}
	return raw
}

// releaseOnPushStep is the run script and env of one of its steps.
func releaseOnPushStep(t *testing.T, name string) releaseStep {
	t.Helper()
	var wf releaseOnPushWorkflow
	if err := yaml.Unmarshal(readReleaseOnPushWorkflow(t), &wf); err != nil {
		t.Fatalf("parse %s: %v", releaseOnPushFile, err)
	}
	for _, job := range wf.Jobs {
		for _, s := range job.Steps {
			if s.Name == name {
				return s
			}
		}
	}
	t.Fatalf("%s has no step %q", releaseOnPushFile, name)
	return releaseStep{}
}

// TestReleaseOnPushIsTheDesignedForm is the gate on the real file.
func TestReleaseOnPushIsTheDesignedForm(t *testing.T) {
	if d := releaseOnPushDefects(readReleaseOnPushWorkflow(t)); len(d) != 0 {
		t.Fatalf("%s:\n  %s", releaseOnPushFile, strings.Join(d, "\n  "))
	}
}

// TestTheReleaseOnPushGateSeesEachWayItCanDrift is its negative control.
func TestTheReleaseOnPushGateSeesEachWayItCanDrift(t *testing.T) {
	real := string(readReleaseOnPushWorkflow(t))
	for name, tc := range map[string]struct{ from, to, want string }{
		"a push trigger": {
			"on:\n  workflow_run:\n",
			"on:\n  push:\n    branches: [main]\n  workflow_run:\n",
			"only trigger",
		},
		"another workflow": {"workflows: [CI]", "workflows: [CI, Nightly]", "[CI]"},
		"requested runs":   {"types: [completed]", "types: [completed, requested]", "[completed]"},
		"any branch":       {"    branches: [main]\n", "", "[main]"},
		"a failed CI run": {
			"github.event.workflow_run.conclusion == 'success' && ",
			"",
			"CI succeeded on a push",
		},
		"a pull request's CI run": {
			" && github.event.workflow_run.event == 'push'",
			"",
			"CI succeeded on a push",
		},
		"either guard": {
			"'success' && github",
			"'success' || github",
			"CI succeeded on a push",
		},
		"a cancelled run":  {"cancel-in-progress: false", "cancel-in-progress: true", "concurrency"},
		"a per-ref group":  {"group: release-on-push", "group: release-on-push-${{ github.ref }}", "concurrency"},
		"no actions write": {"      actions: write\n", "", "actions: write"},
		"no contents write": {
			"      contents: write\n      actions: write\n",
			"      contents: read\n      actions: write\n",
			"contents: write",
		},
		"a workflow-wide write": {"permissions:\n  contents: read\n", "permissions:\n  contents: write\n", "only the job writes"},
		"the branch tip": {
			"          ref: ${{ github.event.workflow_run.head_sha }}\n",
			"",
			"head_sha",
		},
		"a shallow checkout": {"fetch-depth: 0", "fetch-depth: 1", "fetch-depth: 0"},
		"a hand tag tagged twice": {
			`EXISTING=$(git tag --list 'v*' --points-at "${HEAD_SHA}")`,
			`EXISTING=""`,
			"already names the commit",
		},
		"a lexical sort": {"git -c versionsort.suffix=- tag", "git tag", "highest tag"},
		"a moved tag": {
			`git push --atomic origin "${REFS[@]}"`,
			`git push --atomic --force origin "${REFS[@]}"`,
			"never move",
		},
		"no lockstep module tags": {
			`TAGS+=("${m}/${TAG}")`,
			`:`,
			"every lockstep module's tag",
		},
		"no lockstep check": {"./scripts/check-tag-lockstep.sh\n", "\n", "check-tag-lockstep.sh"},
		"no dispatch": {
			`if gh workflow run release.yml --ref "${TAG}" --repo "${GITHUB_REPOSITORY}"; then`,
			`if echo tagged; then`,
			"gh workflow run release.yml",
		},
		"a re-run that ignores its own tag": {
			`printf 'pushed=%s\n' "${name}" >> "${GITHUB_OUTPUT}"`,
			`:`,
			"must output pushed",
		},
		"a re-run that takes any tag for its own": {
			`[ "${tagger}" = '<` + releaseBotEmail + `>' ]`,
			`[ -n "${tagger}" ]`,
			"must output pushed",
		},
		"a tagger the re-run does not know": {
			"user.email='" + releaseBotEmail + "'",
			"user.email='release@example.invalid'",
			"the tagger a re-run knows",
		},
		"a push on a re-run": {
			"if: steps.next.outputs.tag != ''\n",
			"if: steps.next.outputs.tag != '' || steps.next.outputs.pushed != ''\n",
			"run only when one was chosen",
		},
		"a dispatch skipped on a re-run": {
			"if: steps.next.outputs.tag != '' || steps.next.outputs.pushed != ''",
			"if: steps.next.outputs.tag != ''",
			"an earlier run pushed",
		},
		"a re-run with no tag to dispatch": {
			"TAG: ${{ steps.next.outputs.tag || steps.next.outputs.pushed }}",
			"TAG: ${{ steps.next.outputs.tag }}",
			"an earlier run pushed",
		},
		"a dispatch over a running release": {
			`STATES=$(gh run list --repo "${GITHUB_REPOSITORY}"`,
			`STATES=$(true --repo "${GITHUB_REPOSITORY}"`,
			"no version gets two",
		},
		"a dispatch over a published release": {
			`RELEASE=$(gh api "repos/${GITHUB_REPOSITORY}/releases/tags/${TAG}"`,
			`RELEASE=$(false "repos/${GITHUB_REPOSITORY}/releases/tags/${TAG}"`,
			"no version gets two",
		},
		"one attempt": {"for attempt in 1 2 3 4 5; do", "for attempt in 1; do", "must retry"},
		"a green end with no dispatch": {
			"--ref ${TAG}\"\n          exit 1\n",
			"--ref ${TAG}\"\n          exit 0\n",
			"never green",
		},
		"a tolerated dispatch failure": {
			"      - name: Dispatch the release workflow\n",
			"      - name: Dispatch the release workflow\n        continue-on-error: true\n",
			"must fail the run",
		},
		"a wider documentation rule": {`(\.md$|^docs/)`, `(\.md$|^docs/|^scripts/)`, "documentation only"},
		"no documentation rule":      {`while docs_only "${at}"; do`, `while false; do`, "documentation only"},
		"an expression in run": {
			`release.yml --ref "${TAG}" --repo`,
			`release.yml --ref "${{ steps.next.outputs.tag }}" --repo`,
			"through env",
		},
	} {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(real, tc.from) {
				t.Fatalf("the real workflow no longer contains %q; update this mutation", tc.from)
			}
			d := strings.Join(releaseOnPushDefects([]byte(strings.Replace(real, tc.from, tc.to, 1))), "\n")
			if !strings.Contains(d, tc.want) {
				t.Fatalf("mutation %q not caught; defects:\n%s", name, d)
			}
		})
	}
}

// gitFixture is a fresh repository in dir with no user or system git
// configuration, and a git runner for it.
func gitFixture(t *testing.T, dir string) func(args ...string) string {
	t.Helper()
	env := append(os.Environ(),
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid",
	)
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v: %s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q", "-b", "main")
	return git
}

// commitVersion commits VERSION holding version and returns the commit.
func commitVersion(t *testing.T, dir string, git func(...string) string, version string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "VERSION"), []byte(version+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	git("add", "VERSION")
	git("commit", "-q", "--allow-empty", "-m", "VERSION "+version)
	return git("rev-parse", "HEAD")
}

// runStep runs a step's script in dir as Actions would, with env added.
func runStep(dir, run string, env ...string) (string, error) {
	cmd := exec.Command("bash", "-e", "-c", run)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), append([]string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"}, env...)...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// TestReleaseOnPushChoosesTheNextAlphaTag runs the version step on fixture
// histories: the highest v* tag with PATCH bumped and -alpha appended, never
// below VERSION, never a +metadata form, and nothing for a commit a v* tag
// already names.
func TestReleaseOnPushChoosesTheNextAlphaTag(t *testing.T) {
	step := releaseOnPushStep(t, nextTagStep)
	for _, tc := range []struct {
		name    string
		tags    []string // on the parent commit
		version string   // VERSION on the head commit
		onHead  string   // a tag already on the head commit
		want    string   // "" when no tag is chosen
	}{
		{"the next patch", []string{"v0.59.0-alpha", "v0.59.1-alpha"}, "0.59.1", "", "v0.59.2-alpha"},
		{"a numeric sort", []string{"v0.59.9-alpha", "v0.59.10-alpha"}, "0.59.1", "", "v0.59.11-alpha"},
		{"a release above its alpha", []string{"v0.60.0-alpha", "v0.60.0"}, "0.60.0", "", "v0.60.1-alpha"},
		{"module tags are not root tags", []string{"v0.59.1-alpha", "sdk/go/v0.99.0-alpha"}, "0.59.1", "", "v0.59.2-alpha"},
		{"VERSION above the tags", []string{"v0.59.1-alpha"}, "0.60.0", "", "v0.60.0-alpha"},
		{"no tags yet", nil, "0.1.0", "", "v0.1.0-alpha"},
		{"a hand-tagged commit", []string{"v0.59.1-alpha"}, "0.59.2", "v0.59.2-alpha", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			git := gitFixture(t, dir)
			commitVersion(t, dir, git, "0.0.1")
			for _, tag := range tc.tags {
				git("tag", tag)
			}
			head := commitVersion(t, dir, git, tc.version)
			if tc.onHead != "" {
				git("tag", tc.onHead)
			}
			output := filepath.Join(t.TempDir(), "output")
			log, err := runStep(dir, step.Run, "HEAD_SHA="+head, "GITHUB_OUTPUT="+output)
			if err != nil {
				t.Fatalf("choose the next tag: %v: %s", err, log)
			}
			got, err := os.ReadFile(output)
			if tc.want == "" {
				if err == nil && len(got) != 0 {
					t.Fatalf("tagged a commit a v* tag already names: %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("no tag chosen: %v: %s", err, log)
			}
			if string(got) != "tag="+tc.want+"\n" {
				t.Fatalf("outputs = %q, want tag=%s", got, tc.want)
			}
		})
	}
}

// TestReleaseOnPushSkipsADocumentationOnlyPush runs the version step on pushes
// of one or more commits: documentation alone chooses no tag, any code in the
// push chooses one, and so does a diff or a run list that cannot be read.
func TestReleaseOnPushSkipsADocumentationOnlyPush(t *testing.T) {
	step := releaseOnPushStep(t, nextTagStep)
	docs := []string{"README.md", "docs/a/b.png"}
	for _, tc := range []struct {
		name    string
		commits [][]string // the files each pushed commit writes, oldest first
		runs    string     // what gh prints for the commit before the push
		root    bool       // the pushed commit has no parent
		tagged  bool
	}{
		{"documentation", [][]string{docs}, "1", false, false},
		{"two documentation commits", [][]string{docs, {"docs/c.md"}}, "2", false, false},
		{"documentation and code in one commit", [][]string{{"README.md", "main.go"}}, "1", false, true},
		{"code below a documentation commit", [][]string{{"main.go"}, docs}, "1", false, true},
		{"code named like documentation", [][]string{{"docs.go", "pkg/docs/a.go"}}, "1", false, true},
		{"an unreadable diff", [][]string{docs}, "1", true, true},
		{"an empty commit", [][]string{nil}, "1", false, true},
		{"an unreadable run list", [][]string{docs}, "", false, true},
		{"a run list that is no number", [][]string{docs}, "null", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, bin := t.TempDir(), t.TempDir()
			git := gitFixture(t, dir)
			var before, head string
			if tc.root {
				if err := os.WriteFile(filepath.Join(dir, "VERSION"), []byte("0.1.0\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			} else {
				before = commitVersion(t, dir, git, "0.1.0")
				git("tag", "v0.1.0-alpha")
			}
			for i, files := range tc.commits {
				for _, name := range files {
					path := filepath.Join(dir, filepath.FromSlash(name))
					if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, fmt.Appendf(nil, "change %d\n", i), 0o600); err != nil {
						t.Fatal(err)
					}
					git("add", name)
				}
				git("commit", "-q", "--allow-empty", "-m", fmt.Sprintf("change %d", i))
				head = git("rev-parse", "HEAD")
			}
			// gh knows a run for the commit before the push and for no other.
			gh := "#!/usr/bin/env bash\ncase \" $* \" in\n" +
				"  *\" --commit ${BEFORE_SHA:-none} \"*) [ -n \"${RUNS_BEFORE}\" ] || exit 1; echo \"${RUNS_BEFORE}\" ;;\n" +
				"  *) echo 0 ;;\nesac\n"
			if err := os.WriteFile(filepath.Join(bin, "gh"), []byte(gh), 0o700); err != nil {
				t.Fatal(err)
			}
			output := filepath.Join(t.TempDir(), "output")
			log, err := runStep(dir, step.Run, "HEAD_SHA="+head, "GITHUB_OUTPUT="+output, "GITHUB_REPOSITORY=o/r",
				"BEFORE_SHA="+before, "RUNS_BEFORE="+tc.runs, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			if err != nil {
				t.Fatalf("choose the next tag: %v: %s", err, log)
			}
			got, err := os.ReadFile(output)
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if tagged := strings.HasPrefix(string(got), "tag=v"); tagged != tc.tagged || (!tagged && len(got) != 0) {
				t.Fatalf("outputs = %q, want a tag: %v; log: %s", got, tc.tagged, log)
			}
		})
	}
}

// lockstepFixture is a bare origin and a clone of it with the real lockstep
// scripts, both holding the commit first tagged v0.1.0-alpha.
func lockstepFixture(t *testing.T) (origin, work, first string, git func(args ...string) string) {
	t.Helper()
	root := t.TempDir()
	origin = filepath.Join(root, "origin.git")
	work = filepath.Join(root, "work")
	for _, d := range []string{origin, filepath.Join(work, "scripts"), filepath.Join(work, "sdk", "go")} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	gitFixture(t, origin)("config", "core.bare", "true")
	git = gitFixture(t, work)
	for _, script := range []string{"lockstep-modules.sh", "check-tag-lockstep.sh"} {
		raw, err := os.ReadFile(filepath.Join(repoRoot(t), "scripts", script))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(work, "scripts", script), raw, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for path, body := range map[string]string{
		"lockstep-baseline": "sdk/go v0.1.0-alpha\n",
		"sdk/go/go.mod":     "module example.invalid/sdk/go\n\ngo 1.27\n",
	} {
		if err := os.WriteFile(filepath.Join(work, path), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	git("add", ".")
	first = commitVersion(t, work, git, "0.1.0")
	git("remote", "add", "origin", origin)
	git("tag", "v0.1.0-alpha")
	git("tag", "sdk/go/v0.1.0-alpha")
	git("push", "-q", "origin", "main", "refs/tags/v0.1.0-alpha", "refs/tags/sdk/go/v0.1.0-alpha")
	return origin, work, first, git
}

// TestReleaseOnPushPushesLockstepTagsAndNeverMovesOne runs the push step, with
// the real lockstep scripts, against a bare origin: the root tag and every
// lockstep module's tag land on the commit, annotated; a tag origin already
// holds fails the whole atomic push and keeps its commit.
func TestReleaseOnPushPushesLockstepTagsAndNeverMovesOne(t *testing.T) {
	step := releaseOnPushStep(t, pushTagsStep)
	origin, work, first, git := lockstepFixture(t)

	peeled := func(ref string) string {
		t.Helper()
		cmd := exec.Command("git", "rev-parse", "-q", "--verify", ref+"^{commit}")
		cmd.Dir = origin
		out, _ := cmd.Output()
		return strings.TrimSpace(string(out))
	}

	second := commitVersion(t, work, git, "0.1.0")
	if log, err := runStep(work, step.Run, "TAG=v0.1.1-alpha", "HEAD_SHA="+second); err != nil {
		t.Fatalf("push the alpha tags: %v: %s", err, log)
	}
	for _, tag := range []string{"v0.1.1-alpha", "sdk/go/v0.1.1-alpha"} {
		if got := peeled("refs/tags/" + tag); got != second {
			t.Fatalf("origin's %s names %q, want the pushed commit %s", tag, got, second)
		}
		cmd := exec.Command("git", "cat-file", "-t", "refs/tags/"+tag)
		cmd.Dir = origin
		if out, err := cmd.Output(); err != nil || strings.TrimSpace(string(out)) != "tag" {
			t.Fatalf("origin's %s is not an annotated tag: %q %v", tag, out, err)
		}
	}

	// Another run pushed v0.1.2-alpha to origin, root only, after this clone
	// fetched: the push fails, origin's tag keeps its commit, and the atomic
	// push writes no module tag either.
	git("tag", "v0.1.2-alpha", first)
	git("push", "-q", "origin", "refs/tags/v0.1.2-alpha")
	git("tag", "-d", "v0.1.2-alpha")
	third := commitVersion(t, work, git, "0.1.0")
	if log, err := runStep(work, step.Run, "TAG=v0.1.2-alpha", "HEAD_SHA="+third); err == nil {
		t.Fatalf("pushed over a tag origin already holds: %s", log)
	}
	if got := peeled("refs/tags/v0.1.2-alpha"); got != first {
		t.Fatalf("origin's v0.1.2-alpha moved to %q; it must keep %s", got, first)
	}
	if got := peeled("refs/tags/sdk/go/v0.1.2-alpha"); got != "" {
		t.Fatalf("a failed atomic push still wrote sdk/go/v0.1.2-alpha at %s", got)
	}
}

// stubGH answers the gh calls of the dispatch step from files in its state
// directory. runs holds the status of each Release run for the tag, one a
// line, and release exists when the tag has one. fail-runs, fail-release and
// fail-dispatch hold how many of the next calls fail; accept-failed makes a
// failing dispatch start its run all the same. dispatches logs each run started.
const stubGH = `#!/usr/bin/env bash
set -eu
cd "${STUB_STATE}"
fails() {
  left=$(cat "$1" 2>/dev/null || echo 0)
  if [ "${left}" -eq 0 ]; then return 1; fi
  echo $((left - 1)) > "$1"
}
case "$1 $2" in
"run list")
  if fails fail-runs; then echo "HTTP 502" >&2; exit 1; fi
  cat runs 2>/dev/null || true ;;
"api repos/o/r/releases/tags/"*)
  if fails fail-release; then echo "gh: Bad Gateway (HTTP 502)" >&2; exit 1; fi
  if [ ! -e release ]; then echo "gh: Not Found (HTTP 404)" >&2; exit 1; fi
  echo "${2##*/}" ;;
"workflow run")
  rc=0
  if fails fail-dispatch; then rc=1; fi
  if [ "${rc}" -eq 0 ] || [ -e accept-failed ]; then
    echo "$*" >> dispatches
    cat accept-failed >> runs 2>/dev/null || echo queued >> runs
  fi
  exit "${rc}" ;;
*) echo "unexpected gh $*" >&2; exit 2 ;;
esac
`

// ghStub installs stubGH with the given state files; it returns the state
// directory and the environment that puts the stub first on PATH.
func ghStub(t *testing.T, state map[string]string) (dir string, env []string) {
	t.Helper()
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "gh"), []byte(stubGH), 0o700); err != nil {
		t.Fatal(err)
	}
	dir = t.TempDir()
	setState(t, dir, state)
	return dir, []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"STUB_STATE=" + dir, "GITHUB_REPOSITORY=o/r", "GH_TOKEN=stub", "RETRY_SECONDS=0",
	}
}

func setState(t *testing.T, dir string, state map[string]string) {
	t.Helper()
	for name, body := range state {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// dispatched is every Release run the stub started, one gh call a line.
func dispatched(t *testing.T, state string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(state, "dispatches"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return strings.FieldsFunc(string(raw), func(r rune) bool { return r == '\n' })
}

func dispatchOf(tag string) string {
	return "workflow run release.yml --ref " + tag + " --repo o/r"
}

// runReleaseOnPush runs the job's three scripts for head in a fresh clone of
// origin, as a run or a re-run does. The gate pins the if: and TAG expressions
// it stands in for.
func runReleaseOnPush(t *testing.T, origin, head string, env []string) (string, error) {
	t.Helper()
	root := t.TempDir()
	gitFixture(t, root)("clone", "-q", origin, "clone")
	work := filepath.Join(root, "clone")
	output := filepath.Join(t.TempDir(), "output")
	env = append([]string{"HEAD_SHA=" + head, "GITHUB_OUTPUT=" + output}, env...)
	log, err := runStep(work, releaseOnPushStep(t, nextTagStep).Run, env...)
	if err != nil {
		return log, err
	}
	raw, err := os.ReadFile(output)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	outputs := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			outputs[k] = v
		}
	}
	tag := outputs["tag"]
	if tag != "" {
		out, err := runStep(work, releaseOnPushStep(t, pushTagsStep).Run, append(env, "TAG="+tag)...)
		log += out
		if err != nil {
			return log, err
		}
	} else if tag = outputs["pushed"]; tag == "" {
		return log, nil
	}
	out, err := runStep(work, releaseOnPushStep(t, dispatchStep).Run, append(env, "TAG="+tag)...)
	return log + out, err
}

// TestReleaseOnPushRerun: a run that pushed its tags and could not dispatch
// ends red, and its re-run dispatches that same tag without writing one,
// unless a release or a Release run is there. A hand tag is left alone.
func TestReleaseOnPushRerun(t *testing.T) {
	const tag = "v0.1.1-alpha"
	for _, tc := range []struct {
		name  string
		state map[string]string // what the re-run finds
		want  []string          // the dispatches of the re-run
		red   bool
	}{
		{"no release and no run", nil, []string{dispatchOf(tag)}, false},
		{"a Release run that ended without a release", map[string]string{"runs": "completed\n"}, []string{dispatchOf(tag)}, false},
		{"a release", map[string]string{"release": ""}, nil, false},
		{"a queued Release run", map[string]string{"runs": "queued\n"}, nil, false},
		{"a Release run in progress", map[string]string{"runs": "completed\nin_progress\n"}, nil, false},
		{"a dispatch that fails again", map[string]string{"fail-dispatch": "99"}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origin, work, _, git := lockstepFixture(t)
			head := commitVersion(t, work, git, "0.1.0")
			git("push", "-q", "origin", "main")
			state, env := ghStub(t, map[string]string{"fail-dispatch": "99"})

			if log, err := runReleaseOnPush(t, origin, head, env); err == nil {
				t.Fatalf("a run that pushed a tag and dispatched nothing is green: %s", log)
			}
			tags := git("ls-remote", "--tags", "origin")
			if !strings.Contains(tags, "refs/tags/"+tag+"\n") {
				t.Fatalf("the first run did not push %s: %s", tag, tags)
			}

			setState(t, state, map[string]string{"fail-dispatch": "0"})
			setState(t, state, tc.state)
			log, err := runReleaseOnPush(t, origin, head, env)
			if (err != nil) != tc.red {
				t.Fatalf("re-run: error %v, want red %v: %s", err, tc.red, log)
			}
			if got := dispatched(t, state); strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
				t.Fatalf("the re-run dispatched %q, want %q: %s", got, tc.want, log)
			}
			if got := git("ls-remote", "--tags", "origin"); got != tags {
				t.Fatalf("the re-run changed origin's tags:\n%s\nwant\n%s", got, tags)
			}
		})
	}

	for name, args := range map[string][]string{
		"a hand-tagged commit, annotated":   {"tag", "-a", "-m", tag, tag},
		"a hand-tagged commit, lightweight": {"tag", tag},
	} {
		t.Run(name, func(t *testing.T) {
			origin, work, _, git := lockstepFixture(t)
			head := commitVersion(t, work, git, "0.1.0")
			git(args...)
			git("push", "-q", "origin", "main", "refs/tags/"+tag)
			tags := git("ls-remote", "--tags", "origin")
			state, env := ghStub(t, nil)
			if log, err := runReleaseOnPush(t, origin, head, env); err != nil {
				t.Fatalf("%v: %s", err, log)
			}
			if got := dispatched(t, state); len(got) != 0 {
				t.Fatalf("dispatched a hand tag, whose push starts the Release workflow: %q", got)
			}
			if got := git("ls-remote", "--tags", "origin"); got != tags {
				t.Fatalf("changed origin's tags:\n%s\nwant\n%s", got, tags)
			}
		})
	}
}

// TestReleaseOnPushDispatch runs the dispatch step for a tag just pushed: a
// short failure is retried, at most one Release run starts, and a run that
// dispatched nothing for a tag with no release fails.
func TestReleaseOnPushDispatch(t *testing.T) {
	const tag = "v0.1.1-alpha"
	step := releaseOnPushStep(t, dispatchStep)
	for _, tc := range []struct {
		name  string
		state map[string]string
		runs  int // the Release runs started
		red   bool
	}{
		{"the first call succeeds", nil, 1, false},
		{"fails once, then succeeds", map[string]string{"fail-dispatch": "1"}, 1, false},
		{"fails once but was accepted", map[string]string{"fail-dispatch": "1", "accept-failed": "queued\n"}, 1, false},
		{"fails once, was accepted, and its run already ended", map[string]string{"fail-dispatch": "1", "accept-failed": "completed\n", "runs": "completed\n"}, 1, false},
		{"always fails", map[string]string{"fail-dispatch": "99"}, 0, true},
		{"the runs cannot be listed once", map[string]string{"fail-runs": "1"}, 1, false},
		{"the runs can never be listed", map[string]string{"fail-runs": "99"}, 0, true},
		{"the release cannot be read once", map[string]string{"fail-release": "1"}, 1, false},
		{"the release can never be read", map[string]string{"fail-release": "99"}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, env := ghStub(t, tc.state)
			log, err := runStep(t.TempDir(), step.Run, append(env, "TAG="+tag)...)
			if (err != nil) != tc.red {
				t.Fatalf("error %v, want red %v: %s", err, tc.red, log)
			}
			got := dispatched(t, state)
			if len(got) != tc.runs {
				t.Fatalf("started %d Release runs, want %d: %q: %s", len(got), tc.runs, got, log)
			}
			for _, call := range got {
				if call != dispatchOf(tag) {
					t.Fatalf("dispatched %q, want %q", call, dispatchOf(tag))
				}
			}
		})
	}
}
