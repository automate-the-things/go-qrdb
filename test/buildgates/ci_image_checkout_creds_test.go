// ci_image_checkout_creds_test.go holds ci.yml's image jobs to a checkout
// that leaves no token behind (#2192, ruling 1906). The old docker-build
// job checked out with the default persist-credentials, which wrote the
// workflow token into .git/config of a job that held packages: write; the
// image build then ran with that token on disk. The split jobs (toolchain,
// integration-image, publish) each check out with persist-credentials:
// false, and publish is the only one with packages: write. It fails when:
//
//   - one of imageCheckoutJobs is missing from ci.yml or has no checkout;
//   - a checkout step in one of them does not set persist-credentials: false.
package buildgates

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// imageCheckoutJobs are the ci.yml jobs that build or push the CI images.
var imageCheckoutJobs = []string{"toolchain", "integration-image", "publish"}

type imageCheckoutWorkflow struct {
	Jobs map[string]struct {
		Steps []struct {
			Uses string            `yaml:"uses"`
			With map[string]string `yaml:"with"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// imageCheckoutProblems reports each image job of the workflow body that is
// missing, has no checkout, or checks out leaving its token in git config.
func imageCheckoutProblems(body []byte) []string {
	var wf imageCheckoutWorkflow
	if err := gocodecyaml.New[imageCheckoutWorkflow]().Unmarshal(body, &wf); err != nil {
		return []string{"not parseable YAML: " + err.Error()}
	}
	var problems []string
	for _, name := range imageCheckoutJobs {
		job, ok := wf.Jobs[name]
		if !ok {
			problems = append(problems, name+": no such job")
			continue
		}
		checkouts := 0
		for i, s := range job.Steps {
			if !strings.HasPrefix(s.Uses, "actions/checkout@") {
				continue
			}
			checkouts++
			if s.With["persist-credentials"] != "false" {
				problems = append(problems, name+": step "+strconv.Itoa(i)+" checks out without persist-credentials: false; the token stays in .git/config")
			}
		}
		if checkouts == 0 {
			problems = append(problems, name+": no actions/checkout step")
		}
	}
	return problems
}

func TestCIImageJobsCheckoutWithoutCredentials(t *testing.T) {
	path := filepath.Join(repoRoot(t), ".github", "workflows", ciFile)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	for _, p := range imageCheckoutProblems(body) {
		t.Errorf("%s: %s", ciFile, p)
	}
}

func TestImageCheckoutProblems_CanFail(t *testing.T) {
	const checkout = "      - uses: actions/checkout@0000000000000000000000000000000000000000\n"
	const safe = checkout + "        with:\n          persist-credentials: false\n"
	const build = "      - run: make docker-build-toolchain\n"
	wf := func(toolchain, image, publish string) string {
		return "jobs:\n" +
			"  toolchain:\n    steps:\n" + toolchain +
			"  integration-image:\n    steps:\n" + image +
			"  publish:\n    steps:\n" + publish
	}
	cases := []struct {
		name string
		body string
		want bool
	}{
		{"valid", wf(safe+build, safe+build, safe+build), false},
		{"toolchain checkout with no with", wf(checkout+build, safe+build, safe+build), true},
		{"integration-image persist-credentials: true", wf(safe+build, checkout+"        with:\n          persist-credentials: true\n"+build, safe+build), true},
		{"publish with another with key only", wf(safe+build, safe+build, checkout+"        with:\n          fetch-depth: 0\n"+build), true},
		{"a second, unsafe checkout", wf(safe+build+checkout, safe+build, safe+build), true},
		{"a job with no checkout", wf(build, safe+build, safe+build), true},
		{"publish missing", "jobs:\n  toolchain:\n    steps:\n" + safe + "  integration-image:\n    steps:\n" + safe, true},
	}
	for _, tc := range cases {
		p := imageCheckoutProblems([]byte(tc.body))
		if got := len(p) != 0; got != tc.want {
			t.Errorf("%s: problems %v, want a problem: %v", tc.name, p, tc.want)
		}
	}
}
