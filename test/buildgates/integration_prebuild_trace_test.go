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
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// The cache hits the integration image guarantees (#2314). Its prebuilds
// (integrationPrebuilds) put in the build cache every package compile of the
// suite's test binary under IT_TAGS and of qrdbd and qrdb as
// qrdbdharness.BuildBinary builds them by default, so a feature run on a fresh
// gocache volume (a copy of the image's cache) compiles none of them. The go
// linker still runs once per binary: go build never caches a link.
//
// A build an integration test asks for with any other option is a specialized
// build the image does not prebuild: it compiles what its option changes on
// every feature run that reaches it. integrationSpecializedBuilds declares
// each, so the guarantee states what it leaves out.

// integrationTraceEnv turns on TestIntegrationPrebuildTrace, which builds
// qrdbd and qrdb from an empty build cache. `make test-it-prebuild-trace`
// sets it; the lint-gates buildgates leg runs that target.
const integrationTraceEnv = "QRDB_IT_PREBUILD_TRACE"

// integrationSpecializedBuilds is, per file of test/integration, how many
// qrdbdharness.BuildBinary calls ask for a build other than the default
// DaemonPackage or ClientPackage one, and why.
var integrationSpecializedBuilds = map[string]struct {
	calls int
	why   string
}{
	"entity_bridge_test.go":               {1, "qrdbd-bridgetest under DefaultBuildTags plus qrdb_bridgetest"},
	"etcd_test.go":                        {1, "qrdbd under DefaultBuildTags plus qrdb_etcd"},
	"feature_data_manifest_test.go":       {3, "qrdbd at a release version (-ldflags -X), under DefaultBuildTags and without qrdb_ts, and the lean qrdbd of the release test/integration/testdata/released-lean pins"},
	"objstore_credentials_cli_test.go":    {2, "qrdbd under DefaultBuildTags plus awss3 (storage engine)"},
	"released_binary_helpers_test.go":     {1, "the released qrdbd test/integration/testdata/released pins, from its own module"},
	"rolling_upgrade_helpers_test.go":     {2, "qrdbd at release N, and qrdbd-next under qrdb_upgrade_probe at release N+1"},
	"rolling_upgrade_mixed_cli_test.go":   {1, "the key-delivery peer package at each release version"},
	"rolling_upgrade_version_cli_test.go": {1, "qrdbd at a release version (-ldflags -X)"},
	"seal_drain_cli_test.go":              {1, "qrdbd-sealtest under DefaultBuildTags plus qrdb_sealtest"},
}

// defaultBuildCall matches a BuildBinary call that takes the default build of
// the daemon or the client: the package and no option.
var defaultBuildCall = regexp.MustCompile(`^BuildBinary\(qrdbdharness\.(DaemonPackage|ClientPackage)\)`)

// specializedBuildCalls counts the BuildBinary calls of src that are not a
// default build of DaemonPackage or ClientPackage.
func specializedBuildCalls(src string) int {
	n := 0
	for _, part := range strings.Split(src, "qrdbdharness.BuildBinary(")[1:] {
		if !defaultBuildCall.MatchString("BuildBinary(" + part) {
			n++
		}
	}
	return n
}

func TestIntegrationSpecializedBuildsDeclared(t *testing.T) {
	dir := filepath.Join(repoRoot(t), "test", "integration")
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("list %s: %v (%d files)", dir, err, len(files))
	}
	seen := map[string]bool{}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		name := filepath.Base(f)
		got := specializedBuildCalls(string(data))
		if got > 0 {
			seen[name] = true
		}
		if want := integrationSpecializedBuilds[name].calls; got != want {
			t.Errorf("test/integration/%s: %d BuildBinary call(s) other than a default DaemonPackage or ClientPackage build, integrationSpecializedBuilds declares %d: "+
				"declare each specialized build (the image does not prebuild it), or use the default build", name, got, want)
		}
	}
	for name := range integrationSpecializedBuilds {
		if !seen[name] {
			t.Errorf("integrationSpecializedBuilds declares test/integration/%s, which has no specialized build", name)
		}
	}
}

func TestSpecializedBuildCallsFixtures(t *testing.T) {
	cases := []struct {
		src  string
		want int
	}{
		{"qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage)", 0},
		{"qrdbdharness.BuildBinary(qrdbdharness.ClientPackage)\nx := 1", 0},
		{"qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage,\n\tqrdbdharness.WithBuildTags(qrdbdharness.DefaultBuildTags+\" awss3\"))", 1},
		{"qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage, qrdbdharness.WithReleaseVersion(v))", 1},
		{"qrdbdharness.BuildBinary(peerPackage)", 1},
	}
	for _, tc := range cases {
		if got := specializedBuildCalls(tc.src); got != tc.want {
			t.Errorf("specializedBuildCalls(%q) = %d, want %d", tc.src, got, tc.want)
		}
	}
}

// compileOrLink matches a go -x trace line that runs the compiler or the
// linker; the -x trace names each tool by its path.
var compileOrLink = regexp.MustCompile(`/(compile|link)(\.exe)?( |$)`)

// traceCounts counts the compiler and linker runs of a go -x trace.
func traceCounts(trace string) (compiles, links int) {
	for _, line := range strings.Split(trace, "\n") {
		switch m := compileOrLink.FindStringSubmatch(line); {
		case m == nil:
		case m[1] == "compile":
			compiles++
		default:
			links++
		}
	}
	return compiles, links
}

func TestTraceCountsFixtures(t *testing.T) {
	trace := "WORK=/tmp/x\n/usr/local/go/pkg/tool/linux_amd64/compile -o $WORK/b001/_pkg_.a -p main\n" +
		"/usr/local/go/pkg/tool/linux_amd64/link -o $WORK/b001/exe/a.out\ncp $WORK/b001/exe/a.out qrdbd\n"
	if c, l := traceCounts(trace); c != 1 || l != 1 {
		t.Errorf("traceCounts = %d compiles %d links, want 1 and 1", c, l)
	}
	if c, l := traceCounts("mkdir -p $WORK/b001/\ncat >/tmp/importcfg << 'EOF'\npackagefile fmt=/c/x\n"); c != 0 || l != 0 {
		t.Errorf("traceCounts of a cached build = %d compiles %d links, want none", c, l)
	}
}

// TestIntegrationPrebuildTrace is the fresh-volume check: from an empty build
// cache it runs the integration image's prebuilds of qrdbd and qrdb (each
// integrationPrebuilds go build, IT_HARNESS_TAGS from the Makefile), then
// builds both as a feature run does, through qrdbdharness.BuildBinary's
// default build, with go -x tracing every tool it runs. The feature run's
// builds must compile nothing (every package a cache hit) and link once per
// binary.
func TestIntegrationPrebuildTrace(t *testing.T) {
	if os.Getenv(integrationTraceEnv) != "1" {
		t.Skipf("%s=1 builds qrdbd and qrdb from an empty cache; make test-it-prebuild-trace sets it", integrationTraceEnv)
	}
	root := repoRoot(t)
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	harnessTags := makeOutput(t, root, "print-it-harness-tags")
	scratch := t.TempDir()
	t.Setenv("GOCACHE", filepath.Join(scratch, "gocache"))

	// The image's prebuilds, as TestIntegrationImagePrebuildsFeatureBuilds
	// holds the Dockerfile to them: cmd, -o, then the package.
	for _, p := range integrationPrebuilds {
		if !strings.HasPrefix(p.cmd, "go build ") {
			continue
		}
		args := strings.Fields(strings.ReplaceAll(strings.TrimPrefix(p.cmd, "go "), `"${IT_HARNESS_TAGS}"`, "\x00"))
		for i, a := range args {
			if a == "\x00" {
				args[i] = harnessTags
			}
		}
		args = append(args, "-o", filepath.Join(scratch, "prebuilt", path.Base(p.pkg)), p.pkg)
		cmd := exec.Command(goBin, args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("prebuild go %s: %v\n%s", strings.Join(args, " "), err, out)
		}
	}

	// A go on PATH that traces: BuildBinary runs `go build ...`, and this
	// runs it with -x, the trace going to the log.
	traceLog := filepath.Join(scratch, "trace.log")
	wrapDir := filepath.Join(scratch, "bin")
	if err := os.MkdirAll(wrapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	wrapper := "#!/bin/sh\nsub=$1; shift\nexec '" + goBin + "' \"$sub\" -x \"$@\" 2>>'" + traceLog + "'\n"
	if err := os.WriteFile(filepath.Join(wrapDir, "go"), []byte(wrapper), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", wrapDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Cleanup(func() { _ = qrdbdharness.RemoveBuilds() })

	pkgs := []string{qrdbdharness.DaemonPackage, qrdbdharness.ClientPackage}
	for _, pkg := range pkgs {
		if _, err := qrdbdharness.BuildBinary(pkg, qrdbdharness.WithRepoRoot(root)); err != nil {
			t.Fatalf("BuildBinary(%s): %v", pkg, err)
		}
	}
	trace, err := os.ReadFile(traceLog)
	if err != nil {
		t.Fatalf("read the go -x trace: %v", err)
	}
	compiles, links := traceCounts(string(trace))
	if compiles != 0 {
		t.Errorf("the default builds of %v compiled %d package(s) after the image's prebuilds: the prebuilds and qrdbdharness.BuildBinary request different builds", pkgs, compiles)
	}
	if links != len(pkgs) {
		t.Errorf("the default builds of %v ran the linker %d time(s), want %d (one per binary)", pkgs, links, len(pkgs))
	}
}
