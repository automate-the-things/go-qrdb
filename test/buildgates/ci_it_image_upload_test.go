package buildgates

// CUSTOMIZE (go-qrdb, #2375): the integration-image job hands its image on
// through the LAN CI registry when the registry takes it, and uploads the
// Actions artifact only when it does not. A merge-group run on the
// self-hosted pool uploaded about 1.5 GB to the artifact store, which stalled
// (`Upload progress stalled.`), failed the job and evicted the group; the
// registry push is bounded and every consumer pulls from it first. So the
// push runs before the upload, and the upload runs only when the push set no
// tag.

import (
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// itUploadIf is the integration image upload's condition: no LAN tag.
const itUploadIf = "${{ steps.registry.outputs.it_tag == '' }}"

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
			`"`+uploadStep.If+`"; want `+itUploadIf+": no upload when the registry holds the image")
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
