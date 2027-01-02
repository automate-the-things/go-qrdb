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
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/semver"
)

// patchItemRE matches a numbered patch item in the README's "## Patches"
// section, for example "1. **quic-go v0.65.0 `HTTPStream`**".
var patchItemRE = regexp.MustCompile(`^(\d+)\. \*\*`)

// webTransportCopyReadmeProblems checks the patched webtransport-go copy's
// README: it must have a "## Dropping this copy" section, and every numbered
// patch under "## Patches" must carry an "Upstream:" line before the next
// patch or section. It returns one message per problem.
func webTransportCopyReadmeProblems(readme string) []string {
	var problems []string
	lines := strings.Split(readme, "\n")

	hasDrop := false
	inPatches := false
	sawPatches := false
	current := ""
	currentHasUpstream := false
	closeItem := func() {
		if current != "" && !currentHasUpstream {
			problems = append(problems, fmt.Sprintf("patch %s has no Upstream: line", current))
		}
		current = ""
		currentHasUpstream = false
	}

	for _, line := range lines {
		if strings.HasPrefix(line, "## ") {
			heading := strings.TrimSpace(strings.TrimPrefix(line, "## "))
			if inPatches {
				closeItem()
			}
			inPatches = heading == "Patches"
			if inPatches {
				sawPatches = true
			}
			if heading == "Dropping this copy" {
				hasDrop = true
			}
			continue
		}
		if !inPatches {
			continue
		}
		if m := patchItemRE.FindStringSubmatch(line); m != nil {
			closeItem()
			current = m[1]
			continue
		}
		if current != "" && strings.HasPrefix(strings.TrimSpace(line), "Upstream:") {
			currentHasUpstream = true
		}
	}
	if inPatches {
		closeItem()
	}

	if !sawPatches {
		problems = append(problems, `no "## Patches" section`)
	}
	if !hasDrop {
		problems = append(problems, `no "## Dropping this copy" section`)
	}
	return problems
}

// TestWebTransportCopy_ReadmeTracksUpstream holds internal/webtransport's
// README to an upstream status line per patch and a documented step to drop
// the copy once upstream ships the fixes.
func TestWebTransportCopy_ReadmeTracksUpstream(t *testing.T) {
	path := filepath.Join(repoRoot(t), "internal", "webtransport", "README.md")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	readme := string(data)
	if !patchItemRE.MatchString(firstPatchLine(readme)) {
		t.Fatalf("%s lists no numbered patch under ## Patches", path)
	}
	for _, p := range webTransportCopyReadmeProblems(readme) {
		t.Errorf("%s: %s", path, p)
	}
}

// firstPatchLine returns the first numbered patch line of the README, or "".
func firstPatchLine(readme string) string {
	for _, line := range strings.Split(readme, "\n") {
		if patchItemRE.MatchString(line) {
			return line
		}
	}
	return ""
}

// TestWebTransportCopy_ReadmeTracksUpstream_Detects proves the check reports
// the patch that lacks an Upstream: line and a missing drop section.
func TestWebTransportCopy_ReadmeTracksUpstream_Detects(t *testing.T) {
	readme := strings.Join([]string{
		"# copy",
		"",
		"## Patches",
		"",
		"1. **First** (`a.go`). Text.",
		"   Upstream: none filed (2026-11-23).",
		"2. **Second** (`b.go`). Text",
		"   continues.",
		"3. **Third** (`c.go`). Text.",
		"   Upstream: none filed (2026-11-23).",
		"",
		"## Tests",
		"",
		"Upstream: a stray line outside Patches counts for nothing.",
		"",
	}, "\n")

	got := webTransportCopyReadmeProblems(readme)
	want := []string{
		"patch 2 has no Upstream: line",
		`no "## Dropping this copy" section`,
	}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("problems = %q, want %q", got, want)
	}

	fixed := strings.Replace(readme, "   continues.", "   continues.\n   Upstream: issue #1 open.", 1) +
		"## Dropping this copy\n\nSteps.\n"
	if got := webTransportCopyReadmeProblems(fixed); len(got) != 0 {
		t.Fatalf("problems on a complete README = %q, want none", got)
	}
}

const (
	webTransportWatchSection   = "Upstream watch"
	watchedReleaseKey          = "Watched release:"
	adaptedQuicGoKey           = "Adapted to quic-go:"
	trackerReadKey             = "Tracker read to:"
	quicGoModulePath           = "github.com/quic-go/quic-go"
	upstreamWebTransportModule = "github.com/quic-go/webtransport-go"
	rootGoModPath              = "go.mod"
)

// webTransportWatchKeys are the README's watch lines, in the order they are
// reported.
var webTransportWatchKeys = []string{watchedReleaseKey, adaptedQuicGoKey, trackerReadKey}

// webTransportCopyGoMods are the go.mod files of the modules that build the
// copy: none of them may require upstream webtransport-go as well.
var webTransportCopyGoMods = []string{
	rootGoModPath,
	"sdk/go/go.mod",
	"sdk/go/gorm/conformance/go.mod",
	"test/clusterproof/go.mod",
}

var trackerItemRE = regexp.MustCompile(`^#[0-9]+$`)

// isWatchVersion reports whether v is "v" plus a semantic version, written in
// full (v1.2.3, v1.2.3-rc.1), as go.mod writes a required version.
func isWatchVersion(v string) bool {
	return semver.IsValid(v) && semver.Canonical(v) == v
}

// namesVersionRE matches prefix followed by version v as a whole token: a
// trailing sentence period counts, a longer version (v0.14.01, v0.14.0.1)
// does not.
func namesVersionRE(prefix, v string) *regexp.Regexp {
	return regexp.MustCompile(prefix + regexp.QuoteMeta(v) + `(?:$|[^0-9A-Za-z.+-]|\.(?:$|[^0-9A-Za-z]))`)
}

// webTransportWatchLines returns the values of the watch lines in the
// README's "## Upstream watch" section, by key, in the order they appear.
func webTransportWatchLines(readme string) map[string][]string {
	values := map[string][]string{}
	inWatch := false
	for _, line := range strings.Split(readme, "\n") {
		if strings.HasPrefix(line, "## ") {
			inWatch = strings.TrimSpace(strings.TrimPrefix(line, "## ")) == webTransportWatchSection
			continue
		}
		if !inWatch {
			continue
		}
		for _, key := range webTransportWatchKeys {
			if strings.HasPrefix(line, key) {
				values[key] = append(values[key], strings.TrimSpace(strings.TrimPrefix(line, key)))
			}
		}
	}
	return values
}

// patchesNotNamingRelease returns, in README order, the number of every patch
// under "## Patches" whose Upstream: text, from its Upstream: line to the next
// patch or section, does not name release.
func patchesNotNamingRelease(readme, release string) []string {
	releaseRE := namesVersionRE(`(?:^|[^0-9A-Za-z.])`, release)
	var missing []string
	inPatches := false
	current := ""
	inUpstream := false
	var text strings.Builder
	closeItem := func() {
		if current != "" && !releaseRE.MatchString(text.String()) {
			missing = append(missing, current)
		}
		current = ""
		inUpstream = false
		text.Reset()
	}
	for _, line := range strings.Split(readme, "\n") {
		if strings.HasPrefix(line, "## ") {
			if inPatches {
				closeItem()
			}
			inPatches = strings.TrimSpace(strings.TrimPrefix(line, "## ")) == "Patches"
			continue
		}
		if !inPatches {
			continue
		}
		if m := patchItemRE.FindStringSubmatch(line); m != nil {
			closeItem()
			current = m[1]
			continue
		}
		if current != "" && strings.HasPrefix(strings.TrimSpace(line), "Upstream:") {
			inUpstream = true
		}
		if inUpstream {
			text.WriteString(line)
			text.WriteString("\n")
		}
	}
	if inPatches {
		closeItem()
	}
	return missing
}

// webTransportCopyWatchProblems checks the copy's upstream watch: the
// README's "## Upstream watch" lines against the root go.mod's quic-go, NOTICE
// and every patch's Upstream: text, and the go.mod of every module that builds
// the copy against a requirement of upstream webtransport-go. goMods holds the
// go.mod texts by path relative to the repository root ("go.mod" is the root
// module). Each problem starts with the plan's condition, (a) to (e).
func webTransportCopyWatchProblems(readme, notice string, goMods map[string]string) []string {
	var problems []string
	watch := webTransportWatchLines(readme)

	// (a) Each watch line once, well-formed.
	valid := map[string]string{}
	for _, key := range webTransportWatchKeys {
		values := watch[key]
		switch {
		case len(values) == 0:
			problems = append(problems, fmt.Sprintf(`(a) no %q line under "## %s"`, key, webTransportWatchSection))
			continue
		case len(values) > 1:
			problems = append(problems, fmt.Sprintf(`(a) %q appears %d times under "## %s"`, key, len(values), webTransportWatchSection))
			continue
		}
		v := values[0]
		ok := isWatchVersion(v)
		want := `"v" plus a semantic version`
		if key == trackerReadKey {
			ok = trackerItemRE.MatchString(v)
			want = `"#" plus a number`
		}
		if !ok {
			problems = append(problems, fmt.Sprintf("(a) %q has value %q, want %s", key, v, want))
			continue
		}
		valid[key] = v
	}

	// (b) The quic-go the copy is adapted to is the one go.mod requires.
	quicGo := ""
	if text, ok := goMods[rootGoModPath]; !ok {
		problems = append(problems, "(b) no root go.mod to read the quic-go requirement from")
	} else if f, err := modfile.ParseLax(rootGoModPath, []byte(text), nil); err != nil {
		problems = append(problems, fmt.Sprintf("(b) parse %s: %v", rootGoModPath, err))
	} else {
		for _, r := range f.Require {
			if r.Mod.Path == quicGoModulePath {
				quicGo = r.Mod.Version
			}
		}
		if quicGo == "" {
			problems = append(problems, fmt.Sprintf("(b) %s requires no %s", rootGoModPath, quicGoModulePath))
		}
	}
	if adapted, ok := valid[adaptedQuicGoKey]; ok && quicGo != "" && adapted != quicGo {
		problems = append(problems, fmt.Sprintf("(b) README %q %s, but %s requires %s %s: run the README's upstream review",
			adaptedQuicGoKey, adapted, rootGoModPath, quicGoModulePath, quicGo))
	}

	// (c) NOTICE names quic-go at the version go.mod requires.
	if quicGo != "" && !namesVersionRE(`\bquic-go\s+`, quicGo).MatchString(notice) {
		problems = append(problems, fmt.Sprintf("(c) NOTICE does not name quic-go %s", quicGo))
	}

	// (d) Every patch's Upstream: text names the watched release.
	if release, ok := valid[watchedReleaseKey]; ok {
		for _, n := range patchesNotNamingRelease(readme, release) {
			problems = append(problems, fmt.Sprintf("(d) patch %s's Upstream: text does not name the watched release %s", n, release))
		}
	}

	// (e) No module that builds the copy requires upstream webtransport-go.
	paths := make([]string, 0, len(goMods))
	for p := range goMods {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		f, err := modfile.ParseLax(p, []byte(goMods[p]), nil)
		if err != nil {
			problems = append(problems, fmt.Sprintf("(e) parse %s: %v", p, err))
			continue
		}
		for _, r := range f.Require {
			if r.Mod.Path == upstreamWebTransportModule {
				problems = append(problems, fmt.Sprintf("(e) %s requires %s %s beside the copy", p, upstreamWebTransportModule, r.Mod.Version))
			}
		}
	}
	return problems
}

// readWebTransportWatchInputs reads the copy's README and NOTICE and the
// go.mod of every module that builds the copy, from the repository root.
func readWebTransportWatchInputs(t *testing.T) (readme, notice string, goMods map[string]string) {
	t.Helper()
	root := repoRoot(t)
	read := func(rel string) string {
		path := filepath.Join(root, filepath.FromSlash(rel))
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		return string(data)
	}
	goMods = map[string]string{}
	for _, rel := range webTransportCopyGoMods {
		goMods[rel] = read(rel)
	}
	return read("internal/webtransport/README.md"), read("internal/webtransport/NOTICE"), goMods
}

// TestWebTransportCopy_WatchTracksGoMod holds the copy's upstream watch
// (ruling 1957) to the repository: the README's watch lines, once each and
// well-formed; the quic-go they name equal to the root go.mod's; NOTICE at
// that version; every patch's Upstream: text against the watched release; and
// no module requiring upstream webtransport-go beside the copy. It reads only
// files in the repository, so a quic-go bump fails it until the README's
// upstream review is made.
func TestWebTransportCopy_WatchTracksGoMod(t *testing.T) {
	readme, notice, goMods := readWebTransportWatchInputs(t)
	for _, p := range webTransportCopyWatchProblems(readme, notice, goMods) {
		t.Errorf("internal/webtransport upstream watch: %s", p)
	}
}

// TestWebTransportCopy_WatchTracksGoMod_Detects feeds one flawed fixture per
// condition and checks that each is reported under its condition alone, and
// that the repository's own files report nothing.
func TestWebTransportCopy_WatchTracksGoMod_Detects(t *testing.T) {
	readme, notice, goMods := readWebTransportWatchInputs(t)
	if got := webTransportCopyWatchProblems(readme, notice, goMods); len(got) != 0 {
		t.Fatalf("problems on the repository's files = %q, want none", got)
	}

	fixReadme := strings.Join([]string{
		"# copy",
		"",
		"## Patches",
		"",
		"1. **First** (`a.go`). Text.",
		"   Upstream: issue #1 open. v1.4.0: absent.",
		"2. **Second** (`b.go`). Text.",
		"   Upstream: none found (tracker read to #9). v1.4.0:",
		"   present.",
		"",
		"## Upstream watch",
		"",
		"Watched release: v1.4.0",
		"",
		"Adapted to quic-go: v0.70.1",
		"",
		"Tracker read to: #9",
		"",
		"## Dropping this copy",
		"",
		"Steps.",
		"",
	}, "\n")
	fixNotice := "This package contains code from webtransport-go, patched to build\nagainst quic-go v0.70.1.\n"
	fixGoMods := func() map[string]string {
		return map[string]string{
			"go.mod":        "module example.com/root\n\ngo 1.25\n\nrequire github.com/quic-go/quic-go v0.70.1\n",
			"sdk/go/go.mod": "module example.com/root/sdk/go\n\ngo 1.25\n\nrequire example.com/root v0.0.0\n",
		}
	}
	if got := webTransportCopyWatchProblems(fixReadme, fixNotice, fixGoMods()); len(got) != 0 {
		t.Fatalf("problems on the sound fixture = %q, want none", got)
	}

	withGoMod := func(path, text string) map[string]string {
		m := fixGoMods()
		m[path] = text
		return m
	}
	cases := []struct {
		name      string
		condition string
		// also is a condition the same flaw reports too: a quic-go bump in
		// go.mod leaves NOTICE behind as well.
		also   string
		readme string
		notice string
		goMods map[string]string
	}{
		{"line missing", "(a)", "", strings.Replace(fixReadme, "Tracker read to: #9\n", "", 1), fixNotice, fixGoMods()},
		{"line repeated", "(a)", "", strings.Replace(fixReadme, "Tracker read to: #9\n", "Tracker read to: #9\nTracker read to: #9\n", 1), fixNotice, fixGoMods()},
		{"line outside the section", "(a)", "", strings.Replace(strings.Replace(fixReadme, "Tracker read to: #9\n", "", 1), "Steps.", "Tracker read to: #9", 1), fixNotice, fixGoMods()},
		{"malformed version", "(a)", "", strings.Replace(fixReadme, "Adapted to quic-go: v0.70.1", "Adapted to quic-go: 0.70", 1), fixNotice, fixGoMods()},
		{"short version", "(a)", "", strings.Replace(fixReadme, "Watched release: v1.4.0", "Watched release: v1.4", 1), fixNotice, fixGoMods()},
		{"malformed tracker item", "(a)", "", strings.Replace(fixReadme, "Tracker read to: #9", "Tracker read to: 9", 1), fixNotice, fixGoMods()},
		{"quic-go mismatch", "(b)", "(c)", fixReadme, fixNotice, withGoMod("go.mod", "module example.com/root\n\ngo 1.25\n\nrequire github.com/quic-go/quic-go v0.71.0\n")},
		{"no quic-go requirement", "(b)", "", fixReadme, fixNotice, withGoMod("go.mod", "module example.com/root\n\ngo 1.25\n")},
		{"NOTICE behind", "(c)", "", fixReadme, strings.Replace(fixNotice, "v0.70.1", "v0.70.0", 1), fixGoMods()},
		{"NOTICE names a longer version", "(c)", "", fixReadme, strings.Replace(fixNotice, "v0.70.1.", "v0.70.10.", 1), fixGoMods()},
		{"patch line without the watched release", "(d)", "", strings.Replace(fixReadme, "v1.4.0:\n   present.", "v1.3.0:\n   present.", 1), fixNotice, fixGoMods()},
		{"patch release only before its Upstream line", "(d)", "", strings.Replace(fixReadme, "1. **First** (`a.go`). Text.\n   Upstream: issue #1 open. v1.4.0: absent.", "1. **First** (`a.go`). Since v1.4.0.\n   Upstream: issue #1 open.", 1), fixNotice, fixGoMods()},
		{"upstream requirement in the root module", "(e)", "", fixReadme, fixNotice, withGoMod("go.mod", "module example.com/root\n\ngo 1.25\n\nrequire (\n\tgithub.com/quic-go/quic-go v0.70.1\n\tgithub.com/quic-go/webtransport-go v1.4.0\n)\n")},
		{"upstream requirement in the SDK module", "(e)", "", fixReadme, fixNotice, withGoMod("sdk/go/go.mod", "module example.com/root/sdk/go\n\ngo 1.25\n\nrequire github.com/quic-go/webtransport-go v1.4.0 // indirect\n")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := webTransportCopyWatchProblems(tc.readme, tc.notice, tc.goMods)
			reported := false
			for _, p := range got {
				switch {
				case strings.HasPrefix(p, tc.condition+" "):
					reported = true
				case tc.also != "" && strings.HasPrefix(p, tc.also+" "):
				default:
					t.Errorf("problem %q, want only %s problems", p, tc.condition)
				}
			}
			if !reported {
				t.Errorf("problems = %q, want one under %s", got, tc.condition)
			}
		})
	}
}
