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

// #2375: the integration image (an 8 GiB tar) moved from the
// integration-image job to its consumers through a workflow artifact on
// every run, and the LAN CI registry push came after the upload. The upload
// stalled ("Upload progress stalled." at about 1.5 GB) and failed merge
// group #2195 (run 48776338759), evicting it. The registry push now comes
// first and its tag is the route: the consumers pull by that tag and check
// the pulled image's ID against it_id (the image's content digest), and the
// artifact is uploaded only when the push left no tag (a GitHub-hosted
// runner, no CI_REGISTRY, or a push that failed or timed out), the case in
// which every consumer's pull is skipped and it downloads the artifact.

import (
	"slices"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// itUploadIf is the one condition the integration image's upload runs under.
const itUploadIf = "steps." + lanPushID + ".outputs.it_tag == ''"

// itTransferProblems reports what lets the integration-image job upload the
// integration image's artifact when its LAN CI registry push left a tag, or
// upload it before that push has run.
func itTransferProblems(job digestJob) []string {
	push, upload := -1, -1
	var problems []string
	for i, s := range job.Steps {
		if s.ID == lanPushID {
			push = i
		}
		if strings.HasPrefix(s.Uses, uploadArtifactAction) && s.With["name"] == "it-image" {
			if upload >= 0 {
				problems = append(problems, "integration-image uploads the it-image artifact twice")
			}
			upload = i
		}
	}
	if push < 0 {
		return append(problems, "integration-image has no step with id "+lanPushID+": nothing pushes the integration image to the LAN CI registry")
	}
	if upload < 0 {
		return append(problems, "integration-image uploads no it-image artifact: a run with no registry tag would hand its consumers nothing")
	}
	if upload < push {
		problems = append(problems, "integration-image uploads the it-image artifact before its LAN CI registry push: "+
			"every self-hosted run moves the 8 GiB tar through the artifact store (#2375)")
	}
	up := job.Steps[upload]
	terms, ok := condTerms(up.If)
	if !ok || !slices.Equal(terms, []string{itUploadIf}) {
		problems = append(problems, "integration-image's upload of it-image runs under if: "+up.If+"; want ${{ "+itUploadIf+
			" }}: the artifact only when the LAN push left no tag, so a pushed image never waits on an upload that can stall (#2375)")
	}
	if up.ContinueOnError != "" {
		problems = append(problems, "integration-image's upload of it-image sets continue-on-error: a run with no registry tag would hand its consumers no image")
	}
	return problems
}

func readITImageJob(t *testing.T) digestJob {
	t.Helper()
	var wf digestWorkflow
	if err := gocodecyaml.New[digestWorkflow]().Unmarshal(readCIWorkflowBytes(t), &wf); err != nil {
		t.Fatalf("parse ci.yml: %v", err)
	}
	job, ok := wf.Jobs["integration-image"]
	if !ok {
		t.Fatal("ci.yml has no integration-image job")
	}
	return job
}

func TestCIITImageTransfer_RegistryFirst(t *testing.T) {
	for _, p := range itTransferProblems(readITImageJob(t)) {
		t.Error(p)
	}
}

func TestCIITImageTransfer_CanFail(t *testing.T) {
	stepIndex := func(job digestJob, match func(digestStep) bool) int {
		return slices.IndexFunc(job.Steps, match)
	}
	isUpload := func(s digestStep) bool {
		return strings.HasPrefix(s.Uses, uploadArtifactAction) && s.With["name"] == "it-image"
	}
	isPush := func(s digestStep) bool { return s.ID == lanPushID }
	for _, tc := range []struct {
		name   string
		mutate func(job *digestJob)
	}{
		// The layout before #2375: the upload first, under no condition.
		{name: "the upload before the push, unconditional", mutate: func(job *digestJob) {
			u := stepIndex(*job, isUpload)
			up := job.Steps[u]
			up.If = ""
			job.Steps = slices.Delete(job.Steps, u, u+1)
			p := stepIndex(*job, isPush)
			job.Steps = slices.Insert(job.Steps, p, up)
		}},
		{name: "the upload before the push", mutate: func(job *digestJob) {
			u := stepIndex(*job, isUpload)
			up := job.Steps[u]
			job.Steps = slices.Delete(job.Steps, u, u+1)
			p := stepIndex(*job, isPush)
			job.Steps = slices.Insert(job.Steps, p, up)
		}},
		{name: "an unconditional upload", mutate: func(job *digestJob) {
			job.Steps[stepIndex(*job, isUpload)].If = ""
		}},
		{name: "an upload on a pushed tag", mutate: func(job *digestJob) {
			job.Steps[stepIndex(*job, isUpload)].If = "${{ steps.registry.outputs.it_tag != '' }}"
		}},
		{name: "an upload widened past the push", mutate: func(job *digestJob) {
			job.Steps[stepIndex(*job, isUpload)].If = "${{ steps.registry.outputs.it_tag == '' || always() }}"
		}},
		{name: "an upload on the other family's tag", mutate: func(job *digestJob) {
			job.Steps[stepIndex(*job, isUpload)].If = "${{ steps.registry.outputs.toolchain_tag == '' }}"
		}},
		{name: "an upload that tolerates its failure", mutate: func(job *digestJob) {
			job.Steps[stepIndex(*job, isUpload)].ContinueOnError = "true"
		}},
		{name: "no upload", mutate: func(job *digestJob) {
			u := stepIndex(*job, isUpload)
			job.Steps = slices.Delete(job.Steps, u, u+1)
		}},
		{name: "no push", mutate: func(job *digestJob) {
			job.Steps[stepIndex(*job, isPush)].ID = "lan"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := readITImageJob(t)
			if stepIndex(job, isUpload) < 0 || stepIndex(job, isPush) < 0 {
				t.Fatal("ci.yml's integration-image job has no upload or no push: the case tests nothing")
			}
			job.Steps = slices.Clone(job.Steps)
			tc.mutate(&job)
			problems := itTransferProblems(job)
			if len(problems) == 0 {
				t.Fatalf("%s passed the gate", tc.name)
			}
			t.Logf("%s: %s", tc.name, strings.Join(problems, "; "))
		})
	}
}
