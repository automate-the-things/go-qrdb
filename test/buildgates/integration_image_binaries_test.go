package buildgates

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// integrationStage is the CI image stage the containerized integration legs
// run in (`make docker-build-it`, then `make integration-test IT_IMAGE=...`).
const integrationStage = "integration"

// integrationBinary is one external program an integration test execs, and
// the apk package that puts it on PATH.
type integrationBinary struct {
	binary  string
	pkg     string
	callers string
}

// integrationBinaries is every external binary the integration tests exec
// other than the qrdb binaries they build, and go, which the Go base image
// provides. A test that execs a new program adds it here, so the image that
// runs the test carries it.
var integrationBinaries = []integrationBinary{
	{
		binary:  "bash",
		pkg:     "bash",
		callers: "TestCompletion_CLI_ProducesAScriptPerShell, TestQrdbdCompletion_CLI_ProducesAScriptPerShell (bash -n)",
	},
	// #2181: the standalone stack (test/integration/api/docker-compose.yml)
	// runs this image for its servers, whose bootstrap and healthchecks exec
	// these.
	{
		binary:  "curl",
		pkg:     "curl",
		callers: "docker-compose.yml qrdbd and qrdbd-shamir healthchecks and bootstrap",
	},
	{
		binary:  "jq",
		pkg:     "jq",
		callers: "docker-compose.yml qrdbd and qrdbd-shamir bootstrap",
	},
	{
		binary:  "openssl",
		pkg:     "openssl",
		callers: "docker-compose.yml qrdbd and qrdbd-shamir bootstrap",
	},
}

// stagePackages returns every apk package the named stage installs, its own
// and those of the stages it is built from.
func stagePackages(stages map[string]*dockerStage, name string) []string {
	var pkgs []string
	for seen := 0; seen <= len(stages); seen++ {
		s, ok := stages[name]
		if !ok {
			break
		}
		pkgs = append(pkgs, s.packages...)
		name = s.from
	}
	return pkgs
}

// integrationImageDefects reports each required binary the integration stage
// of the Dockerfile src does not install, and a missing integration stage.
func integrationImageDefects(src string, required []integrationBinary) []string {
	stages := dockerStages(src)
	if _, ok := stages[integrationStage]; !ok {
		return []string{"no `" + integrationStage + "` stage: the gate has nothing to check"}
	}
	pkgs := stagePackages(stages, integrationStage)
	var defects []string
	for _, b := range required {
		if !slices.Contains(pkgs, b.pkg) {
			defects = append(defects, "the `"+integrationStage+"` stage does not install "+b.pkg+
				", which puts "+b.binary+" on PATH for "+b.callers)
		}
	}
	return defects
}

func TestIntegrationImageCarriesEveryExecedBinary(t *testing.T) {
	if len(integrationBinaries) == 0 || integrationBinaries[0].binary != "bash" {
		t.Fatal("integrationBinaries must declare bash first")
	}
	data, err := os.ReadFile(filepath.Join(repoRoot(t), ciImageDockerfile))
	if err != nil {
		t.Fatalf("read %s: %v", ciImageDockerfile, err)
	}
	for _, d := range integrationImageDefects(string(data), integrationBinaries) {
		t.Errorf("%s: %s", ciImageDockerfile, d)
	}
}

func TestIntegrationImageDefectsFixtures(t *testing.T) {
	cases := []struct {
		name    string
		src     string
		defects int
		all     bool // check every integrationBinaries entry, not bash alone
	}{
		{
			name:    "no integration stage",
			src:     "FROM golang AS base\nRUN apk add --no-cache bash\n",
			defects: 1,
		},
		{
			name:    "bash only in a sibling stage",
			src:     "FROM golang AS base\nFROM base AS toolchain\nRUN apk add --no-cache bash make\nFROM base AS integration\n",
			defects: 1,
		},
		{
			name:    "bash inherited from base",
			src:     "FROM golang AS base\nRUN apk add --no-cache gcc bash\nFROM base AS integration\n",
			defects: 0,
		},
		{
			name:    "bash in the integration stage itself",
			src:     "FROM golang AS base\nFROM base AS integration\nRUN apk add --no-cache \\\n    bash\n",
			defects: 0,
		},
		{
			name:    "stack tools missing",
			src:     "FROM golang AS base\nRUN apk add --no-cache bash\nFROM base AS integration\nRUN apk add --no-cache curl\n",
			defects: 2, // jq, openssl
			all:     true,
		},
		{
			name:    "stack tools installed",
			src:     "FROM golang AS base\nRUN apk add --no-cache bash\nFROM base AS integration\nRUN set -eu; \\\n    apk upgrade --no-cache; \\\n    apk add --no-cache curl jq openssl\n",
			defects: 0,
			all:     true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The bash cases check bash alone (it is declared first); the
			// stack-tool cases check the whole list.
			required := integrationBinaries[:1]
			if tc.all {
				required = integrationBinaries
			}
			if got := integrationImageDefects(tc.src, required); len(got) != tc.defects {
				t.Errorf("defects = %q, want %d", got, tc.defects)
			}
		})
	}
}

func TestStagePackages(t *testing.T) {
	stages := dockerStages("FROM golang AS base\nRUN apk add --no-cache gcc\nFROM base AS integration\nRUN apk add --no-cache bash\n")
	if got := stagePackages(stages, integrationStage); !slices.Equal(got, []string{"bash", "gcc"}) {
		t.Errorf("stagePackages(integration) = %q, want [bash gcc]", got)
	}
	if got := stagePackages(stages, "missing"); len(got) != 0 {
		t.Errorf("stagePackages(missing) = %q, want none", got)
	}
}

// retiredIntegrationStage is the bookworm stage that compiled qrdbd and qrdb
// a third time per run for the standalone stack (#2181). The stack now runs
// the binaries its qrdb-bin service compiles once in the integration image.
const retiredIntegrationStage = "dev-integration"

// retiredStageDefects names every way src brings the retired stage back.
func retiredStageDefects(src string) []string {
	var defects []string
	if _, ok := dockerStages(src)[retiredIntegrationStage]; ok {
		defects = append(defects, "declares stage "+retiredIntegrationStage+
			": the standalone stack runs the binaries qrdb-bin compiles in the integration image (#2181)")
	}
	return defects
}

func TestNoRetiredIntegrationStage(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(repoRoot(t), ciImageDockerfile))
	if err != nil {
		t.Fatalf("read %s: %v", ciImageDockerfile, err)
	}
	for _, d := range retiredStageDefects(string(data)) {
		t.Errorf("%s: %s", ciImageDockerfile, d)
	}
}

func TestRetiredStageDefectsFixtures(t *testing.T) {
	bad := "FROM golang:1.27.4-bookworm AS dev\nFROM dev AS dev-integration\nRUN go build ./cmd/qrdbd\n"
	if len(retiredStageDefects(bad)) != 1 {
		t.Errorf("a Dockerfile with a %s stage passed", retiredIntegrationStage)
	}
	good := "FROM golang:1.27.4-bookworm AS dev\nFROM dev AS dev-deps\n"
	if d := retiredStageDefects(good); len(d) != 0 {
		t.Errorf("a Dockerfile without the stage failed: %v", d)
	}
}
