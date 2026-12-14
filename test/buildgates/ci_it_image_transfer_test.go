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

// #2375: the integration image's artifact upload (about 1.5 GB and more)
// stalled on a self-hosted runner and evicted a merge group (run
// 48776338759, #2195). The integration-image job pushes the image to the LAN
// CI registry first, and uploads the artifact only when that push left no
// tag: a hosted runner, no CI_REGISTRY, or a failed push. Every consumer
// pulls from the registry whenever registry_it_tag is set (the digest gate,
// ci_image_digest_test.go), so a pushed image never crosses the forge as an
// artifact, and an artifact is there exactly when a consumer reads it.

import (
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// itUploadIf is the condition the integration image's artifact upload runs
// under: the LAN push step (id lanPushID) set no tag.
const itUploadIf = "steps." + lanPushID + ".outputs.it_tag == ''"

// itTransferProblems returns every way body's integration-image job moves its
// image over the forge's artifact store when the LAN registry has it.
func itTransferProblems(body []byte) []string {
	var wf digestWorkflow
	if err := gocodecyaml.New[digestWorkflow]().Unmarshal(body, &wf); err != nil {
		return []string{"ci.yml is not a workflow this gate can read: " + err.Error()}
	}
	f := imageFamilies["it"]
	job, ok := wf.Jobs[f.producer]
	if !ok {
		return []string{"ci.yml has no " + f.producer + " job"}
	}
	push, upload := -1, -1
	var uploadIf string
	for i, s := range job.Steps {
		if s.ID == lanPushID {
			push = i
		}
		if strings.HasPrefix(s.Uses, uploadArtifactAction) && s.With["name"] == f.artifact {
			if upload >= 0 {
				return []string{f.producer + " uploads the artifact " + strconv.Quote(f.artifact) + " twice"}
			}
			upload, uploadIf = i, s.If
		}
	}
	var problems []string
	if push < 0 {
		problems = append(problems, f.producer+" has no LAN registry push (id "+lanPushID+")")
	}
	if upload < 0 {
		problems = append(problems, f.producer+" never uploads the artifact "+strconv.Quote(f.artifact)+
			": a hosted run's consumers would load nothing")
	}
	if push >= 0 && upload >= 0 && upload < push {
		problems = append(problems, f.producer+" uploads "+strconv.Quote(f.artifact)+
			" before its LAN registry push: the upload cannot know the push succeeded, so a pushed image still crosses the forge")
	}
	if upload >= 0 {
		terms, ok := condTerms(uploadIf)
		if !ok || len(terms) != 1 || terms[0] != itUploadIf {
			problems = append(problems, f.producer+"'s upload of "+strconv.Quote(f.artifact)+" runs under if: "+
				strconv.Quote(uploadIf)+"; want exactly "+itUploadIf+
				": the artifact is the path only for an image the LAN registry does not hold")
		}
	}
	return problems
}

func TestCIITImageTransfer_PushedImageUploadsNoArtifact(t *testing.T) {
	if p := itTransferProblems(readCIWorkflowBytes(t)); len(p) != 0 {
		t.Fatalf("ci.yml:\n  %s", strings.Join(p, "\n  "))
	}
}

// itTransferFixture is the integration-image job as #2375 left it.
const itTransferFixture = `jobs:
  integration-image:
    outputs:
      registry_it_tag: ${{ steps.registry.outputs.it_tag }}
    steps:
      - name: Save the integration image
        id: save
        run: scripts/ci-image.sh save "$IT_IMAGE" "$RUNNER_TEMP/it-image"
      - name: Push the integration image to the LAN CI registry
        id: registry
        if: ${{ env.CI_REGISTRY != '' && runner.environment != 'github-hosted' }}
        run: lan_push "$IT_IMAGE" it-image it_tag
      - name: Upload the integration image
        if: ${{ steps.registry.outputs.it_tag == '' }}
        uses: actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f # v6.0.0
        with:
          name: it-image
          path: ${{ runner.temp }}/it-image/image.tar
          if-no-files-found: error
`

// uploadFirst is itTransferFixture with its upload step, condition kept,
// moved ahead of the LAN push.
func uploadFirst() string {
	i := strings.Index(itTransferFixture, "      - name: Upload the integration image\n")
	j := strings.Index(itTransferFixture, "      - name: Push the integration image")
	if i < 0 || j < 0 || j > i {
		return itTransferFixture
	}
	return itTransferFixture[:j] + itTransferFixture[i:] + itTransferFixture[j:i]
}

func TestCIITImageTransfer_CanFail(t *testing.T) {
	if p := itTransferProblems([]byte(itTransferFixture)); len(p) != 0 {
		t.Fatalf("the fixture fails the gate: %s", strings.Join(p, "; "))
	}
	const (
		pushStep = `      - name: Push the integration image to the LAN CI registry
        id: registry
        if: ${{ env.CI_REGISTRY != '' && runner.environment != 'github-hosted' }}
        run: lan_push "$IT_IMAGE" it-image it_tag
`
		uploadIf = "        if: ${{ steps.registry.outputs.it_tag == '' }}\n"
	)
	// before #2375: the upload ran first and on every runner.
	before := strings.Replace(strings.Replace(itTransferFixture, uploadIf, "", 1), pushStep, "", 1) + pushStep
	cases := map[string]string{
		"main before #2375":         before,
		"an unconditional upload":   strings.Replace(itTransferFixture, uploadIf, "", 1),
		"an upload before the push": uploadFirst(),
		"an upload on another condition": strings.Replace(itTransferFixture, uploadIf,
			"        if: ${{ always() }}\n", 1),
		"an upload also gated on the runner": strings.Replace(itTransferFixture, uploadIf,
			"        if: ${{ steps.registry.outputs.it_tag == '' && runner.environment == 'github-hosted' }}\n", 1),
		"no upload":   strings.Replace(itTransferFixture, "name: it-image\n", "name: other\n", 1),
		"no LAN push": strings.Replace(itTransferFixture, "        id: registry\n", "", 1),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if body == itTransferFixture {
				t.Fatal("the mutation changed nothing: the case tests nothing")
			}
			if p := itTransferProblems([]byte(body)); len(p) == 0 {
				t.Fatalf("%s passed the gate", name)
			}
		})
	}
}
