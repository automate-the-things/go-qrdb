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

// CUSTOMIZE (go-qrdb, #2375): the integration-image job hands its image on
// through the LAN CI registry when the registry takes it, and uploads the
// Actions artifact only when it does not. A merge-group run on the
// self-hosted pool uploaded about 1.5 GB to the artifact store, which stalled
// (`Upload progress stalled.`), failed the job and evicted the group; the
// registry push is bounded and every self-hosted consumer pulls from it
// first. So the push runs before the upload, and the upload is skipped when
// the push set a tag, unless a GitHub-hosted integration job (#2228) will
// run: those cannot reach the LAN registry, and the artifact is their only
// copy of the image.

import (
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// itUploadIf is the integration image upload's condition: no LAN tag, or a
// hosted consumer will run. The second and third clauses mirror the `if:` of
// integration-cluster (any verdict but pr-proven) and of
// integration-features and integration-standalone (event, ci:full and
// INTEGRATION_PATTERN), which run on GitHub-hosted runners and load the
// artifact alone.
const itUploadIf = "${{ steps.registry.outputs.it_tag == '' || " +
	"needs.preflight.outputs.verdict != 'pr-proven' || " +
	"((github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/main') && " +
	"(github.event_name != 'pull_request' || contains(github.event.pull_request.labels.*.name, 'ci:full')) && " +
	"needs.preflight.outputs.integration_paths != 'false') }}"

// itUploadProblems lists every way ci.yml's integration-image job can still
// upload the image artifact when the LAN CI registry already holds it.
func itUploadProblems(body []byte) ([]string, error) {
	var wf digestWorkflow
	if err := gocodecyaml.New[digestWorkflow]().Unmarshal(body, &wf); err != nil {
		return nil, err
	}
	job, ok := wf.Jobs["integration-image"]
	if !ok {
		return []string{"ci.yml has no integration-image job: the gate checks nothing"}, nil
	}
	push, upload := -1, -1
	var uploadStep digestStep
	for i, st := range job.Steps {
		switch {
		case st.ID == "registry":
			push = i
		case strings.HasPrefix(st.Uses, "actions/upload-artifact@") && st.With["name"] == "it-image":
			if upload >= 0 {
				return []string{"integration-image uploads it-image twice"}, nil
			}
			upload, uploadStep = i, st
		}
	}
	var problems []string
	if push < 0 {
		problems = append(problems, "integration-image has no LAN CI registry push (step id registry)")
	}
	if upload < 0 {
		problems = append(problems, "integration-image uploads no it-image artifact: a hosted run's consumers find none")
	}
	if push < 0 || upload < 0 {
		return problems, nil
	}
	if upload < push {
		problems = append(problems, "integration-image uploads it-image before the LAN CI registry push: "+
			"the upload runs, and can stall, even when the registry takes the image")
	}
	if strings.TrimSpace(uploadStep.If) != itUploadIf {
		problems = append(problems, "integration-image's it-image upload runs under "+
			`"`+uploadStep.If+`"; want `+itUploadIf+": no upload when the registry holds the image and no hosted consumer runs")
	}
	if uploadStep.ContinueOnError != "" {
		problems = append(problems, "integration-image's it-image upload sets continue-on-error: "+
			"a failed upload with no registry copy must fail the job")
	}
	return problems, nil
}

func TestCIITImage_UploadOnlyWithoutRegistryCopy(t *testing.T) {
	problems, err := itUploadProblems(readCIWorkflowBytes(t))
	if err != nil {
		t.Fatalf("parse ci.yml: %v", err)
	}
	for _, p := range problems {
		t.Error(p)
	}
}

// itHostedConsumerClauses names, per GitHub-hosted consumer of it-image,
// the clauses of its job `if:` that itUploadIf mirrors. A consumer whose
// condition no longer holds them may run when the upload was skipped and
// find no image.
var itHostedConsumerClauses = map[string][]string{
	"integration-cluster": {"needs.preflight.outputs.verdict != 'pr-proven'"},
	"integration-features": {
		"(github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/main')",
		"(github.event_name != 'pull_request' || contains(github.event.pull_request.labels.*.name, 'ci:full'))",
		"needs.preflight.outputs.integration_paths != 'false'",
	},
	"integration-standalone": {
		"(github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/main')",
		"(github.event_name != 'pull_request' || contains(github.event.pull_request.labels.*.name, 'ci:full'))",
		"needs.preflight.outputs.integration_paths != 'false'",
	},
}

func TestCIITImage_UploadMirrorsHostedConsumers(t *testing.T) {
	var wf digestWorkflow
	if err := gocodecyaml.New[digestWorkflow]().Unmarshal(readCIWorkflowBytes(t), &wf); err != nil {
		t.Fatalf("parse ci.yml: %v", err)
	}
	for name, clauses := range itHostedConsumerClauses {
		job, ok := wf.Jobs[name]
		if !ok {
			t.Errorf("ci.yml has no %s job: update itUploadIf and itHostedConsumerClauses", name)
			continue
		}
		for _, c := range clauses {
			if !strings.Contains(job.If, c) {
				t.Errorf("%s's if no longer holds %q, which the it-image upload mirrors: update itUploadIf", name, c)
			}
			if !strings.Contains(itUploadIf, c) {
				t.Errorf("itUploadIf does not mirror %s's clause %q", name, c)
			}
		}
	}
}

// itUploadFixture is the job as main had it before #2375: the upload first,
// unconditional, then the LAN push.
const itUploadFixture = `on: [push]
jobs:
  integration-image:
    steps:
      - name: Save the integration image
        id: save
        run: id=$(scripts/ci-image.sh save "$IT_IMAGE" "$RUNNER_TEMP/it-image")
      - name: Upload the integration image
        uses: actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f # v6.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image/image.tar
      - name: Push the integration image to the LAN CI registry
        id: registry
        if: ${{ env.CI_REGISTRY != '' && runner.environment != 'github-hosted' }}
        run: lan_push "$IT_IMAGE" it-image it_tag
`

func TestCIITImage_UploadGateCanFail(t *testing.T) {
	fixed := strings.Replace(itUploadFixture, `      - name: Upload the integration image
        uses: actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f # v6.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image/image.tar
`, "", 1) + `      - name: Upload the integration image
        if: ` + itUploadIf + `
        uses: actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f # v6.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image/image.tar
`
	problems, err := itUploadProblems([]byte(fixed))
	if err != nil {
		t.Fatalf("parse the fixed fixture: %v", err)
	}
	if len(problems) != 0 {
		t.Fatalf("the fixed fixture: want no problems, got %q", problems)
	}
	cases := map[string]struct {
		body string
		want string
	}{
		"upload first, unconditional":   {itUploadFixture, "before the LAN CI registry push"},
		"after the push, unconditional": {strings.Replace(fixed, "        if: "+itUploadIf+"\n", "", 1), "runs under"},
		"tolerated failure": {strings.Replace(fixed, "        if: "+itUploadIf+"\n",
			"        if: "+itUploadIf+"\n        continue-on-error: true\n", 1), "continue-on-error"},
		"no upload": {itUploadFixture[:strings.Index(itUploadFixture, "      - name: Upload")] +
			itUploadFixture[strings.Index(itUploadFixture, "      - name: Push"):], "uploads no it-image"},
		"no push": {strings.Replace(fixed, "        id: registry\n", "", 1), "no LAN CI registry push"},
	}
	for name, c := range cases {
		problems, err := itUploadProblems([]byte(c.body))
		if err != nil {
			t.Fatalf("%s: parse: %v", name, err)
		}
		if !strings.Contains(strings.Join(problems, "\n"), c.want) {
			t.Errorf("%s: want a problem naming %q, got %q", name, c.want, problems)
		}
	}
}
