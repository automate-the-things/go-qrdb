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
//
// #2458: that upload, and every download of the artifact, has a step time
// limit and one more attempt, so one stalled transfer does not fail the job
// and evict the group. A second failure still does, and so does a failed
// build: only the first attempt of a transfer tolerates its failure.

import (
	"maps"
	"strconv"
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

const (
	// itDownloadMaxMinutes bounds the time limit of one download of the image tar.
	itDownloadMaxMinutes = 20
	// itUploadMinMinutes is the least time limit of the first upload: one that
	// moved slowly took 23 minutes and succeeded. A shorter limit ends such
	// uploads, and a retry on the same slow link ends the same way.
	itUploadMinMinutes = 25
	// itUploadsMaxMinutes bounds both uploads together: what a slow build and
	// save leave of the job's 90 minutes.
	itUploadsMaxMinutes = 50
)

// itStepLimit returns s's literal step time limit in minutes, or 0 when it
// has none.
func itStepLimit(s digestStep) int {
	n, err := strconv.Atoi(strings.TrimSpace(s.TimeoutMinutes))
	if err != nil || n < 1 {
		return 0
	}
	return n
}

// itUploadRetryProblems checks that upload tolerates its failure and that
// retry, the step after it, uploads the same tar again on that failure alone,
// replacing what the first attempt left, and fails the job if it fails too.
func itUploadRetryProblems(upload, retry digestStep) []string {
	var problems []string
	if upload.ID == "" || strings.TrimSpace(upload.ContinueOnError) != "true" {
		problems = append(problems, "integration-image's it-image upload has no id or no continue-on-error: true: "+
			"one stalled upload would fail the job")
	}
	if want := "${{ " + retryTerm(upload.ID) + " }}"; strings.TrimSpace(retry.If) != want {
		problems = append(problems, "integration-image's it-image upload retry runs under "+strconv.Quote(retry.If)+"; want "+want)
	}
	if retry.ContinueOnError != "" {
		problems = append(problems, "integration-image's it-image upload retry sets continue-on-error: "+
			"a failed upload with no registry copy must fail the job")
	}
	want := maps.Clone(upload.With)
	want["overwrite"] = "true"
	if retry.Uses != upload.Uses || !maps.Equal(retry.With, want) {
		problems = append(problems, "integration-image's it-image upload retry has other inputs: "+
			"want the first attempt's pinned action and inputs, and overwrite: true")
	}
	for _, s := range []digestStep{upload, retry} {
		if itStepLimit(s) == 0 {
			problems = append(problems, strconv.Quote(s.Name)+" has no step time limit: a stalled upload would run to the job's limit")
		}
	}
	first, second := itStepLimit(upload), itStepLimit(retry)
	if first > 0 && first < itUploadMinMinutes {
		problems = append(problems, strconv.Quote(upload.Name)+" is ended after "+strconv.Itoa(first)+" minutes; want at least "+
			strconv.Itoa(itUploadMinMinutes)+": a slow upload that still moves would be ended")
	}
	if first+second > itUploadsMaxMinutes {
		problems = append(problems, "integration-image's two it-image uploads may take "+strconv.Itoa(first+second)+" minutes; want at most "+
			strconv.Itoa(itUploadsMaxMinutes)+": the job's limit would end the retry")
	}
	return problems
}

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
	push, upload, retry := -1, -1, -1
	var uploadStep digestStep
	var problems []string
	for i, st := range job.Steps {
		switch {
		case st.ID == "registry":
			push = i
		case strings.HasPrefix(st.Uses, uploadArtifactAction) && st.With["name"] == "it-image":
			switch {
			case upload < 0:
				upload, uploadStep = i, st
			case retry < 0 && i == upload+1:
				retry = i
			default:
				return []string{"integration-image uploads it-image more than twice, or apart from its first attempt"}, nil
			}
		case (st.ID == "build" || st.ID == "save") && st.ContinueOnError != "":
			problems = append(problems, "integration-image's step "+st.ID+" sets continue-on-error: a real build failure must fail the job")
		}
	}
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
	if retry < 0 {
		return append(problems, "integration-image's it-image upload has no retry after it: one stalled upload would fail the job"), nil
	}
	return append(problems, itUploadRetryProblems(uploadStep, job.Steps[retry])...), nil
}

// itDownloadLimitProblems names every download of it-image without a step
// time limit, and reports how many downloads it saw. Its retry is
// ci_image_digest_test.go's to check (downloadRetryProblems).
func itDownloadLimitProblems(wf digestWorkflow) (problems []string, seen int) {
	for name, job := range wf.Jobs {
		for _, s := range job.Steps {
			if !strings.HasPrefix(s.Uses, downloadArtifactAction) || s.With["name"] != "it-image" {
				continue
			}
			seen++
			if n := itStepLimit(s); n == 0 || n > itDownloadMaxMinutes {
				problems = append(problems, name+"'s "+strconv.Quote(s.Name)+" has no step time limit of 1 to "+
					strconv.Itoa(itDownloadMaxMinutes)+" minutes: a stalled download would run to the job's limit")
			}
		}
	}
	return problems, seen
}

func TestCIITImage_DownloadsHaveATimeLimit(t *testing.T) {
	body := readCIWorkflowBytes(t)
	var wf digestWorkflow
	if err := gocodecyaml.New[digestWorkflow]().Unmarshal(body, &wf); err != nil {
		t.Fatalf("parse ci.yml: %v", err)
	}
	problems, seen := itDownloadLimitProblems(wf)
	for _, p := range problems {
		t.Error(p)
	}
	// Each hosted consumer has a first attempt and a retry.
	if floor := 2 * len(itHostedConsumerClauses); seen < floor {
		t.Errorf("found %d downloads of it-image, want at least %d: the gate checks too little", seen, floor)
	}
	for _, limit := range []string{"", "0", "21", "${{ env.LIMIT }}"} {
		bad := digestWorkflow{Jobs: map[string]digestJob{"soak": {Steps: []digestStep{{
			Uses: downloadArtifactAction + "x", With: map[string]string{"name": "it-image"}, TimeoutMinutes: limit,
		}}}}}
		if problems, _ := itDownloadLimitProblems(bad); len(problems) != 1 {
			t.Errorf("timeout-minutes %q: want one problem, got %q", limit, problems)
		}
	}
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
	const retry = `      - name: Upload the integration image (retry)
        if: ${{ steps.upload_it.outcome == 'failure' }}
        uses: actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f # v6.0.0
        timeout-minutes: 20
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image/image.tar
          overwrite: true
`
	const upload = "        if: " + itUploadIf + "\n        continue-on-error: true\n"
	fixed := strings.Replace(itUploadFixture, `      - name: Upload the integration image
        uses: actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f # v6.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image/image.tar
`, "", 1) + `      - name: Upload the integration image
        id: upload_it
` + upload + `        uses: actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f # v6.0.0
        timeout-minutes: 30
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image/image.tar
` + retry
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
		"first failure fails the job":   {strings.Replace(fixed, upload, "        if: "+itUploadIf+"\n", 1), "one stalled upload"},
		"no id":                         {strings.Replace(fixed, "        id: upload_it\n", "", 1), "has no id"},
		"no retry":                      {strings.Replace(fixed, retry, "", 1), "has no retry"},
		"a third attempt":               {fixed + retry, "more than twice"},
		"tolerated second failure": {strings.Replace(fixed, "          overwrite: true\n",
			"          overwrite: true\n        continue-on-error: true\n", 1), "retry sets continue-on-error"},
		"retry on any outcome":    {strings.Replace(fixed, "steps.upload_it.outcome == 'failure'", "always()", 1), "retry runs under"},
		"retry without overwrite": {strings.Replace(fixed, "          overwrite: true\n", "", 1), "other inputs"},
		"first attempt unlimited": {strings.Replace(fixed, "        timeout-minutes: 30\n", "", 1), `"Upload the integration image" has no step time limit`},
		"retry unlimited": {strings.Replace(fixed, retry, strings.Replace(retry, "        timeout-minutes: 20\n", "", 1), 1),
			`"Upload the integration image (retry)" has no step time limit`},
		"first attempt cut short": {strings.Replace(fixed, "timeout-minutes: 30", "timeout-minutes: 15", 1), "still moves would be ended"},
		"first limit too long":    {strings.Replace(fixed, "timeout-minutes: 30", "timeout-minutes: 31", 1), "may take 51 minutes"},
		"retry limit too long":    {strings.Replace(fixed, "timeout-minutes: 20", "timeout-minutes: 21", 1), "may take 51 minutes"},
		"limit is an expression":  {strings.Replace(fixed, "timeout-minutes: 30", "timeout-minutes: ${{ env.LIMIT }}", 1), "no step time limit"},
		"tolerated save failure": {strings.Replace(fixed, "        id: save\n",
			"        id: save\n        continue-on-error: true\n", 1), "a real build failure must fail"},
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
