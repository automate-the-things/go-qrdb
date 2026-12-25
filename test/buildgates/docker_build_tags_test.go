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

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// docker_build_tags_test.go closes go-qrdb#555: the standalone integration
// stage's qrdbd and qrdb binaries were baked from a literal, narrower tag
// list in build/docker/devcontainer/Dockerfile ('codec_json raft qrdb_ts qrdb_vector' for
// qrdbd, 'qrdb_ts qrdb_vector' for qrdb) that nothing kept in step with the
// Makefile's BUILD_TAGS. Fourteen standalone tests failed on "unknown flag"
// for --sql-concurrency, --etcd, --mysql, --postgresql and update-raft
// because the server and the CLI that drove it had each compiled a
// different, incomplete feature set.
//
// The fix made the tag set one Makefile variable, BUILD_TAGS. Since #2181
// the standalone stack compiles qrdbd and qrdb itself, once per run, in its
// one-shot qrdb-bin service (test/integration/api/docker-compose.yml): both
// `go build` lines take `-tags "$${QRDB_BUILD_TAGS}"`, and the service
// REQUIRES that variable (`${QRDB_BUILD_TAGS:?...}`, no default), which the
// Makefile exports as $(strip $(BUILD_TAGS)). There is no second, literal
// copy of the list left to drift; this gate holds that: the variable must
// be required, the value make hands the stack must be exactly the set
// `make -s print-build-tags` prints, and both binaries must take it.

// stackComposePath is the standalone stack's compose file, whose qrdb-bin
// service builds the binaries, relative to the repo root.
func stackComposePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(repoRoot(t), "test", "integration", "api", "docker-compose.yml")
}

func readStackCompose(t *testing.T) string {
	t.Helper()
	path := stackComposePath(t)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

// exportedBuildTags is the QRDB_BUILD_TAGS value a make recipe (and so the
// `docker compose` it runs) sees in its environment, read through make
// itself rather than by parsing the Makefile.
func exportedBuildTags(t *testing.T) string {
	t.Helper()
	cmd := exec.Command("make", "-s",
		"--eval", `_buildgates_qrdb_build_tags: ; @printf '%s' "$$QRDB_BUILD_TAGS"`,
		"_buildgates_qrdb_build_tags")
	cmd.Dir = repoRoot(t)
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("make -s _buildgates_qrdb_build_tags: %v\n%s", err, errOut.String())
	}
	return out.String()
}

// TestDockerBuildTags_ArgDefaultMatchesMakefile asserts the tag set the
// standalone stack builds with is exactly the set `make -s
// print-build-tags` prints -- byte for byte -- and that the stack has no
// fallback of its own: qrdb-bin requires QRDB_BUILD_TAGS, so a run that
// skips make fails loudly instead of baking a stale, narrower list.
func TestDockerBuildTags_ArgDefaultMatchesMakefile(t *testing.T) {
	compose := readStackCompose(t)
	re := regexp.MustCompile(`(?m)^\s*- QRDB_BUILD_TAGS=\$\{QRDB_BUILD_TAGS:\?[^}]*\}\s*$`)
	if !re.MatchString(compose) {
		t.Fatalf("%s: no `- QRDB_BUILD_TAGS=${QRDB_BUILD_TAGS:?...}` environment line; the qrdb-bin "+
			"service must require the Makefile's BUILD_TAGS (no default: a default is a second copy "+
			"of the list that drifts, the go-qrdb#555 failure)", stackComposePath(t))
	}
	if strings.Contains(compose, "${QRDB_BUILD_TAGS:-") || strings.Contains(compose, "${QRDB_BUILD_TAGS-") {
		t.Fatalf("%s gives QRDB_BUILD_TAGS a default; it must require it", stackComposePath(t))
	}
	want := strings.Join(fullBuildTags(t), " ")
	if got := exportedBuildTags(t); got != want {
		t.Fatalf("make hands the integration stack QRDB_BUILD_TAGS=%q, but `make -s print-build-tags` "+
			"prints %q. These must agree, or the stack's qrdbd and qrdb compile a different feature "+
			"set from the one the Makefile builds and tests.", got, want)
	}
}

// TestDockerBuildTags_BothBinariesShareTheArg asserts both `go build`
// invocations in the qrdb-bin service use `-tags "$${QRDB_BUILD_TAGS}"`
// rather than a literal list -- the qrdbd daemon and the qrdb CLI must
// compile the same feature set, or the CLI offers a flag the server it
// drives never compiled a handler for (or refuses one the server supports).
func TestDockerBuildTags_BothBinariesShareTheArg(t *testing.T) {
	const wantCount = 2 // qrdbd and qrdb
	if got := strings.Count(readStackCompose(t), `-tags "$${QRDB_BUILD_TAGS}"`); got != wantCount {
		t.Fatalf("found %d `go build ... -tags \"$${QRDB_BUILD_TAGS}\"` invocations in "+
			"%s, want %d (qrdbd and qrdb). A count below %d means at least one binary's `-tags` was "+
			"replaced with a literal list, reintroducing the drift go-qrdb#555 fixed; a count above means "+
			"this gate's floor needs raising for a newly added binary.", got, stackComposePath(t), wantCount, wantCount)
	}
}
