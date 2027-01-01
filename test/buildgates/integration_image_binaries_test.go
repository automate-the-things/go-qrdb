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

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"

	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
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

// integrationPrebuild is one build the integration stage runs so the feature
// runs find it in the build cache instead of compiling it (#2314): a shell
// command of one of the stage's RUN instructions starts with cmd and ends with
// pkg.
type integrationPrebuild struct {
	cmd string
	pkg string
	why string
}

// integrationPrebuilds is every build a feature run makes: the suite's test
// binary (go test, whose vet the -c build also caches) under IT_TAGS, and
// qrdbd and qrdb as qrdbdharness.BuildBinary builds them. The go vet stays
// the image's full compile gate.
var integrationPrebuilds = []integrationPrebuild{
	{cmd: `go vet -tags "${IT_TAGS}"`, pkg: "./test/integration", why: "the suite's compile gate"},
	{cmd: `go test -c -tags "${IT_TAGS}"`, pkg: "./test/integration", why: "the suite's test binary"},
	{cmd: `go build -buildvcs=false -tags "${IT_HARNESS_TAGS}"`, pkg: qrdbdharness.DaemonPackage, why: "qrdbdharness.DaemonPackage"},
	{cmd: `go build -buildvcs=false -tags "${IT_HARNESS_TAGS}"`, pkg: qrdbdharness.ClientPackage, why: "qrdbdharness.ClientPackage"},
}

// stageRunCommands returns the shell commands of every RUN instruction of the
// named stage, split on ; and &&.
func stageRunCommands(src, name string) []string {
	var cmds []string
	stage := ""
	for _, ins := range dockerInstructions(src) {
		fields := strings.Fields(ins)
		switch strings.ToUpper(fields[0]) {
		case "FROM":
			stage = ""
			if len(fields) >= 4 && strings.EqualFold(fields[len(fields)-2], "AS") {
				stage = fields[len(fields)-1]
			}
		case "RUN":
			if stage != name {
				continue
			}
			body := strings.TrimSpace(ins[len(fields[0]):])
			for _, part := range strings.Split(strings.ReplaceAll(body, "&&", ";"), ";") {
				if c := strings.Join(strings.Fields(part), " "); c != "" {
					cmds = append(cmds, c)
				}
			}
		}
	}
	return cmds
}

// prebuildMatches reports whether the shell command c is the prebuild w
// exactly: w.cmd, at most an output path (-o <path>), and w.pkg. Any other
// flag (a -race, -gcflags or -ldflags) asks for a different build than the
// feature run's, so its cache entries would never be hit.
func prebuildMatches(c string, w integrationPrebuild) bool {
	rest, ok := strings.CutPrefix(c, w.cmd+" ")
	if !ok {
		return false
	}
	f := strings.Fields(rest)
	switch {
	case len(f) == 1:
		return f[0] == w.pkg
	case len(f) == 3:
		return f[0] == "-o" && !strings.HasPrefix(f[1], "-") && f[2] == w.pkg
	}
	return false
}

// integrationPrebuildDefects reports each prebuild the integration stage of
// the Dockerfile src does not run.
func integrationPrebuildDefects(src string, want []integrationPrebuild) []string {
	cmds := stageRunCommands(src, integrationStage)
	var defects []string
	for _, w := range want {
		found := slices.ContainsFunc(cmds, func(c string) bool { return prebuildMatches(c, w) })
		if !found {
			defects = append(defects, "the `"+integrationStage+"` stage does not run `"+w.cmd+" ... "+w.pkg+
				"` ("+w.why+"), so every feature run compiles it again")
		}
	}
	return defects
}

func TestIntegrationImagePrebuildsFeatureBuilds(t *testing.T) {
	root := repoRoot(t)
	data, err := os.ReadFile(filepath.Join(root, ciImageDockerfile))
	if err != nil {
		t.Fatalf("read %s: %v", ciImageDockerfile, err)
	}
	for _, d := range integrationPrebuildDefects(string(data), integrationPrebuilds) {
		t.Errorf("%s: %s", ciImageDockerfile, d)
	}
	// The image builds qrdbd and qrdb under the Makefile's IT_HARNESS_TAGS: a
	// cache hit needs exactly the harness's tags.
	if got := makeOutput(t, root, "print-it-harness-tags"); got != qrdbdharness.DefaultBuildTags {
		t.Errorf("make print-it-harness-tags = %q, want qrdbdharness.DefaultBuildTags %q", got, qrdbdharness.DefaultBuildTags)
	}
}

// TestITTagHashesHarnessTags holds the integration image's content tag to its
// build arguments: IT_HARNESS_TAGS picks what the image prebuilds, so two
// values on one tree must name two images, or the second build reuses the
// first image's cache.
func TestITTagHashesHarnessTags(t *testing.T) {
	root := repoRoot(t)
	a := makeOutput(t, root, "it-hash", "IT_HARNESS_TAGS=codec_json raft")
	b := makeOutput(t, root, "it-hash", "IT_HARNESS_TAGS=codec_json raft qrdb_sql")
	if a == "" || a == b {
		t.Errorf("make it-hash gives %q under two IT_HARNESS_TAGS values, want two hashes", a)
	}
	if c := makeOutput(t, root, "it-hash", "IT_HARNESS_TAGS=codec_json raft"); c != a {
		t.Errorf("make it-hash is %q then %q for one IT_HARNESS_TAGS value, want one hash", a, c)
	}
}

// TestITTagHashesITTags holds the integration image's content tag to the tag
// set docker-build-it passes as --build-arg IT_TAGS: a command-line IT_TAGS
// changes what the image compiles, so it must change the image's name too, or
// docker-build-it reuses an image warmed for another tag set (#2471).
func TestITTagHashesITTags(t *testing.T) {
	root := repoRoot(t)
	plain := makeOutput(t, root, "it-hash")
	other := makeOutput(t, root, "it-hash", "IT_TAGS=codec_json,integration")
	if plain == "" || plain == other {
		t.Errorf("make it-hash gives %q plain and %q under IT_TAGS=codec_json,integration, want two hashes", plain, other)
	}
	def := makeOutput(t, root, "--eval=it-tags-probe: ; @echo '$(IT_TAGS)'", "it-tags-probe")
	if def == "" {
		t.Fatal("make prints an empty default IT_TAGS")
	}
	if same := makeOutput(t, root, "it-hash", "IT_TAGS="+def); same != plain {
		t.Errorf("make it-hash is %q plain and %q under the default IT_TAGS=%s, want one hash", plain, same, def)
	}
}

// TestITTagSeparatesTagLists pins #2513: IT_TAGS and IT_HARNESS_TAGS are
// separate build arguments, so moving a tag from the end of one list to the
// start of the other must name a new image.
func TestITTagSeparatesTagLists(t *testing.T) {
	root := repoRoot(t)
	a := makeOutput(t, root, "it-hash", "IT_TAGS=a qrdb_etcd", "IT_HARNESS_TAGS=b")
	b := makeOutput(t, root, "it-hash", "IT_TAGS=a", "IT_HARNESS_TAGS=qrdb_etcd b")
	if a == "" || a == b {
		t.Errorf("make it-hash gives %q and %q when qrdb_etcd moves from IT_TAGS to IT_HARNESS_TAGS, want two hashes", a, b)
	}
}

func TestIntegrationGocacheSeededFromImage(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), composeFile))
	if err != nil {
		t.Fatalf("read %s: %v", composeFile, err)
	}
	var doc gocacheComposeDoc
	if err := gocodecyaml.New[gocacheComposeDoc]().Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse %s: %v", composeFile, err)
	}
	svc, ok := doc.Services[integrationStage]
	if !ok {
		t.Fatalf("%s: no %s service", composeFile, integrationStage)
	}
	if !gocacheVolumeCopiesImage(svc.Volumes) {
		t.Errorf("%s: the %s service does not mount a named volume at /gocache that starts as a copy of the image's prebuilt cache (nocopy false)",
			composeFile, integrationStage)
	}
}

// gocacheComposeDoc is the part of compose.yaml the gocache check reads: each
// service's volumes, a short "src:dst" string or a long-form mapping.
type gocacheComposeDoc struct {
	Services map[string]struct {
		Volumes []any `yaml:"volumes"`
	} `yaml:"services"`
}

// gocacheVolumeCopiesImage reports whether one of vols mounts a named volume
// at /gocache without nocopy, so a new volume starts as the image's /gocache.
func gocacheVolumeCopiesImage(vols []any) bool {
	for _, v := range vols {
		switch v := v.(type) {
		case string:
			src, dst, ok := strings.Cut(v, ":")
			if ok && dst == "/gocache" && src != "" && !strings.HasPrefix(src, ".") && !strings.HasPrefix(src, "/") {
				return true
			}
		case map[string]any:
			typ, _ := v["type"].(string)
			source, _ := v["source"].(string)
			target, _ := v["target"].(string)
			noCopy := false
			if opts, ok := v["volume"].(map[string]any); ok {
				noCopy, _ = opts["nocopy"].(bool)
			}
			if typ == "volume" && source != "" && target == "/gocache" && !noCopy {
				return true
			}
		}
	}
	return false
}

func TestIntegrationPrebuildDefectsFixtures(t *testing.T) {
	full := "FROM golang AS base\nFROM base AS integration\nRUN set -eu; \\\n" +
		"    go vet -tags \"${IT_TAGS}\" ./test/integration; \\\n" +
		"    go test -c -tags \"${IT_TAGS}\" -o \"$out/x.test\" ./test/integration; \\\n" +
		"    go build -buildvcs=false -tags \"${IT_HARNESS_TAGS}\" -o \"$out/qrdbd\" ./cmd/qrdbd; \\\n" +
		"    go build -buildvcs=false -tags \"${IT_HARNESS_TAGS}\" -o \"$out/qrdb\" ./cmd/qrdb\n"
	cases := []struct {
		name    string
		src     string
		defects int
	}{
		{name: "every prebuild", src: full, defects: 0},
		{name: "vet only", src: "FROM golang AS base\nFROM base AS integration\nRUN go vet -tags \"${IT_TAGS}\" ./test/integration\n", defects: 3},
		{name: "prebuilds in a sibling stage", src: strings.Replace(full, "AS integration", "AS toolchain", 1), defects: 4},
		{name: "qrdb dropped", src: strings.Replace(full, "./cmd/qrdb\n", "./cmd/other\n", 1), defects: 1},
		{name: "daemon built with -race before -o", src: strings.Replace(full, "-tags \"${IT_HARNESS_TAGS}\" -o \"$out/qrdbd\"", "-tags \"${IT_HARNESS_TAGS}\" -race -o \"$out/qrdbd\"", 1), defects: 1},
		{name: "test binary with -gcflags", src: strings.Replace(full, "go test -c -tags \"${IT_TAGS}\" -o", "go test -c -tags \"${IT_TAGS}\" -gcflags=all=-N -o", 1), defects: 1},
		{name: "client with -ldflags after -o", src: strings.Replace(full, "-o \"$out/qrdb\" ./cmd/qrdb\n", "-o \"$out/qrdb\" -ldflags=-s ./cmd/qrdb\n", 1), defects: 1},
		{name: "daemon without the harness flags", src: strings.Replace(full, "-buildvcs=false -tags \"${IT_HARNESS_TAGS}\" -o \"$out/qrdbd\"", "-o \"$out/qrdbd\"", 1), defects: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := integrationPrebuildDefects(tc.src, integrationPrebuilds); len(got) != tc.defects {
				t.Errorf("defects = %q, want %d", got, tc.defects)
			}
		})
	}
}

func TestGocacheVolumeCopiesImageFixtures(t *testing.T) {
	cases := []struct {
		name string
		src  string
		want bool
	}{
		{name: "short named volume", src: "- /tmp\n- gocache:/gocache\n", want: true},
		{name: "long named volume", src: "- type: volume\n  source: gocache\n  target: /gocache\n", want: true},
		{name: "long nocopy", src: "- type: volume\n  source: gocache\n  target: /gocache\n  volume:\n    nocopy: true\n", want: false},
		{name: "bind mount", src: "- ./cache:/gocache\n", want: false},
		{name: "anonymous tmpfs", src: "- type: tmpfs\n  target: /gocache\n", want: false},
		{name: "no gocache", src: "- /tmp\n", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var vols []any
			if err := gocodecyaml.New[[]any]().Unmarshal([]byte(tc.src), &vols); err != nil {
				t.Fatalf("parse: %v", err)
			}
			if got := gocacheVolumeCopiesImage(vols); got != tc.want {
				t.Errorf("gocacheVolumeCopiesImage = %v, want %v", got, tc.want)
			}
		})
	}
}
