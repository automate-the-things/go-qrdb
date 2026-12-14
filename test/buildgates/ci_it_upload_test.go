package buildgates

// #2375: a stalled integration image upload evicted a merge group (run
// 48776338759, `Upload progress stalled.` at about 1.5 GB) though its
// consumers pull the image from the LAN CI registry first and take the
// artifact only when that pull fails. The gate holds the integration-image
// job to: the LAN push (id registry) runs before the upload of the it-image
// artifact, and the upload is continue-on-error exactly when that push
// succeeded (its it_tag output is set). A run whose image the push did not
// take still fails on the upload: the artifact is then the image's only path.

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// itUploadContinue is the integration upload's continue-on-error: true when
// the LAN push took the image, false otherwise.
const itUploadContinue = "${{ steps." + lanPushID + ".outputs.it_tag != '' }}"

// itUploadProblems reports how the integration-image job's artifact upload
// can still fail the job after the LAN push took the image.
func itUploadProblems(job digestJob) []string {
	f := imageFamilies["it"]
	push := slices.IndexFunc(job.Steps, func(s digestStep) bool { return s.ID == lanPushID })
	upload := slices.IndexFunc(job.Steps, func(s digestStep) bool {
		return strings.HasPrefix(s.Uses, uploadArtifactAction) && s.With["name"] == f.artifact
	})
	var problems []string
	if push < 0 {
		problems = append(problems, "integration-image has no step with id "+lanPushID)
	}
	if upload < 0 {
		return append(problems, "integration-image does not upload the artifact "+strconv.Quote(f.artifact))
	}
	if push >= 0 && push > upload {
		problems = append(problems, "integration-image uploads "+strconv.Quote(f.artifact)+
			" before its LAN push: the upload cannot know the registry holds the image, and a stalled upload fails the job")
	}
	if got := job.Steps[upload].ContinueOnError; got != itUploadContinue {
		problems = append(problems, "integration-image's upload of "+strconv.Quote(f.artifact)+
			" has continue-on-error "+strconv.Quote(got)+"; want "+itUploadContinue+
			": a stalled upload of an image the LAN CI registry holds would evict the merge group")
	}
	return problems
}

func readITJob(t *testing.T) digestJob {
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

func TestCIITUpload_StallAfterLANPushCannotFailTheJob(t *testing.T) {
	if p := itUploadProblems(readITJob(t)); len(p) != 0 {
		t.Fatal(strings.Join(p, "\n"))
	}
}

func TestCIITUpload_CanFail(t *testing.T) {
	base := readITJob(t)
	upload := slices.IndexFunc(base.Steps, func(s digestStep) bool { return strings.HasPrefix(s.Uses, uploadArtifactAction) })
	push := slices.IndexFunc(base.Steps, func(s digestStep) bool { return s.ID == lanPushID })
	if upload < 0 || push < 0 {
		t.Fatal("integration-image has no upload or no LAN push: the cases test nothing")
	}
	mutate := map[string]func(steps []digestStep){
		"no continue-on-error":     func(st []digestStep) { st[upload].ContinueOnError = "" },
		"always continue-on-error": func(st []digestStep) { st[upload].ContinueOnError = "true" },
		"the upload before the push": func(st []digestStep) {
			st[upload], st[push] = st[push], st[upload]
		},
		"no LAN push": func(st []digestStep) { st[push].ID = "push" },
	}
	for name, m := range mutate {
		t.Run(name, func(t *testing.T) {
			job := base
			job.Steps = slices.Clone(base.Steps)
			m(job.Steps)
			if p := itUploadProblems(job); len(p) == 0 {
				t.Fatalf("a job with %s passed the gate", name)
			}
		})
	}
}
