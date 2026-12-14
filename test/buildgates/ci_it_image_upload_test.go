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

// #2375: the integration image's artifact upload stalled a merge group
// (run 48776338759, "Upload progress stalled." at about 1.5 GB) and evicted
// its PR. The integration-image job pushes the image to the LAN CI registry
// first, and uploads the artifact only when that push recorded no tag (a
// GitHub-hosted runner, no registry, a refused push): a pushed image reaches
// every consumer through the registry pull, checked against it_id, and no
// upload to GitHub stands between the build and the merge group. This gate
// holds ci.yml to that order and that condition.

import (
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// itUploadIf is the upload step's condition: no artifact once the push
// recorded its tag output.
const itUploadIf = "${{ steps." + lanPushID + ".outputs.it_tag == '' }}"

// itUploadProblems reports where the integration-image job of a ci.yml
// would upload the it-image artifact when its LAN push landed.
func itUploadProblems(body []byte) []string {
	var wf digestWorkflow
	if err := gocodecyaml.New[digestWorkflow]().Unmarshal(body, &wf); err != nil {
		return []string{"parse ci.yml: " + err.Error()}
	}
	f := imageFamilies["it"]
	job, ok := wf.Jobs[f.producer]
	if !ok {
		return []string{"ci.yml has no job " + f.producer}
	}
	push, upload := -1, -1
	for i, s := range job.Steps {
		if s.ID == lanPushID {
			push = i
		}
		if strings.HasPrefix(s.Uses, uploadArtifactAction) && s.With["name"] == f.artifact {
			if upload >= 0 {
				return []string{f.producer + " uploads " + strconv.Quote(f.artifact) + " twice"}
			}
			upload = i
		}
	}
	var problems []string
	if push < 0 {
		problems = append(problems, f.producer+" has no push step (id "+lanPushID+")")
	}
	if upload < 0 {
		problems = append(problems, f.producer+" has no upload of "+strconv.Quote(f.artifact)+
			": a run whose push did not land would hand its consumers no image")
	}
	if len(problems) != 0 {
		return problems
	}
	if upload < push {
		problems = append(problems, f.producer+" uploads "+strconv.Quote(f.artifact)+
			" before its LAN push: the upload cannot know the push landed")
	}
	if got := strings.TrimSpace(job.Steps[upload].If); got != itUploadIf {
		problems = append(problems, f.producer+"'s upload of "+strconv.Quote(f.artifact)+" runs under if: "+
			strconv.Quote(got)+"; want "+itUploadIf+": a pushed image would still upload its tar to GitHub")
	}
	if job.Steps[upload].ContinueOnError != "" {
		problems = append(problems, f.producer+"'s upload of "+strconv.Quote(f.artifact)+
			" sets continue-on-error: a failed upload would leave the consumers no image and pass")
	}
	return problems
}

func TestCIITImageUpload_SkippedWhenPushed(t *testing.T) {
	if p := itUploadProblems(readCIWorkflowBytes(t)); len(p) != 0 {
		t.Fatalf("ci.yml: %s", strings.Join(p, "; "))
	}
}

// TestCIITImageUpload_CanFail mutates the real ci.yml back to the shapes
// #2375 fixed and asserts the gate refuses each one.
func TestCIITImageUpload_CanFail(t *testing.T) {
	body := string(readCIWorkflowBytes(t))
	const ifLine = "        if: ${{ steps.registry.outputs.it_tag == '' }}\n"
	const uploadHead = "      - name: Upload the integration image\n"
	if !strings.Contains(body, uploadHead+ifLine) {
		t.Fatal("ci.yml has no conditioned it-image upload: the cases test nothing")
	}
	i := strings.Index(body, uploadHead)
	end := strings.Index(body[i:], "\n\n")
	if end < 0 {
		t.Fatal("cannot find the end of the it-image upload step")
	}
	uploadStep := body[i : i+end+2]
	pushHead := "      - name: Push the integration image to the LAN CI registry\n"
	j := strings.Index(body, pushHead)
	if j < 0 || j > i {
		t.Fatal("ci.yml has no LAN push before the upload: the cases test nothing")
	}
	cases := map[string]string{
		"an unconditioned upload (pre-#2375)": strings.Replace(body, uploadHead+ifLine, uploadHead, 1),
		"an upload on always()": strings.Replace(body, uploadHead+ifLine,
			uploadHead+"        if: ${{ always() }}\n", 1),
		"an upload before the push": func() string {
			moved := strings.Replace(body, uploadStep, "", 1)
			return moved[:j] + uploadStep + moved[j:]
		}(),
		"an upload that may fail": strings.Replace(body, uploadHead+ifLine,
			uploadHead+ifLine+"        continue-on-error: true\n", 1),
		"no upload at all": strings.Replace(body, uploadStep, "", 1),
	}
	for name, mutated := range cases {
		t.Run(name, func(t *testing.T) {
			if mutated == body {
				t.Fatal("the mutation changed nothing: the case tests nothing")
			}
			if p := itUploadProblems([]byte(mutated)); len(p) == 0 {
				t.Fatalf("%s passed the gate", name)
			}
		})
	}
}
