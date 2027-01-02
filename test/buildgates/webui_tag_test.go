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

// One build tag, webui, is the whole difference between the two builds of
// qrdbd (row web-console-switch, #3210): with it the staged console is
// embedded, without it nothing is. The desktop tag has the same rule for the
// window of qrdb. A build that embeds a front end does not compile without
// one, so no build can hold the tag and lack the files.

import (
	"bytes"
	"errors"
	"go/build/constraint"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
)

// webUITag is the build tag that embeds the console in qrdbd.
const webUITag = "webui"

// oldWebUINames are the names webui replaced. Each is written in two parts,
// so this file does not hold the names it looks for.
var oldWebUINames = []string{
	"qrdbd" + "_webui",
	"qrdb" + "_console",
	"WITH_QRDBD" + "_WEBUI",
}

// mayNameOldWebUITags reports whether file, a slash-separated path from the
// repository root, is a record of what was: the changelog, the
// specification, the roadmap or a plan.
func mayNameOldWebUITags(file string) bool {
	switch file {
	case "CHANGELOG.md", "docs/SPEC.md", "ROADMAP.md":
		return true
	}
	return strings.HasPrefix(file, "docs/plans/")
}

// oldWebUINamesIn returns "file: name" for every old name the content of
// file holds, or nothing for a file that may hold them.
func oldWebUINamesIn(file string, content []byte) []string {
	if mayNameOldWebUITags(file) {
		return nil
	}
	var found []string
	for _, name := range oldWebUINames {
		if bytes.Contains(content, []byte(name)) {
			found = append(found, file+": "+name)
		}
	}
	return found
}

// trackedFiles returns the repository's tracked files that are in the
// checkout, as slash-separated paths from its root. A symbolic link is left
// out: its target is listed itself when it is tracked.
func trackedFiles(t *testing.T, repo *os.Root) []string {
	t.Helper()
	cmd := exec.Command("git", "ls-files", "-z")
	cmd.Dir = repo.Name()
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("git ls-files: %v\n%s", err, errOut.String())
	}
	var files []string
	for _, file := range strings.Split(strings.TrimRight(string(out), "\x00"), "\x00") {
		info, err := repo.Lstat(filepath.FromSlash(file))
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed in the checkout, not yet in the index
		}
		if err != nil {
			t.Fatalf("stat %s: %v", file, err)
		}
		if info.Mode().IsRegular() {
			files = append(files, file)
		}
	}
	// The floor keeps an empty or partial listing from passing as clean.
	if len(files) < 1000 {
		t.Fatalf("git ls-files lists %d files; the repository has thousands", len(files))
	}
	return files
}

// openRepo opens the repository root for reading.
func openRepo(t *testing.T) *os.Root {
	t.Helper()
	repo, err := os.OpenRoot(repoRoot(t))
	if err != nil {
		t.Fatalf("open the repository root: %v", err)
	}
	t.Cleanup(func() { _ = repo.Close() })
	return repo
}

func TestWebUITag_OldNamesAreGone(t *testing.T) {
	repo := openRepo(t)
	var found []string
	for _, file := range trackedFiles(t, repo) {
		content, err := repo.ReadFile(filepath.FromSlash(file))
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		found = append(found, oldWebUINamesIn(file, content)...)
	}
	sort.Strings(found)
	if len(found) > 0 {
		t.Errorf("the build tag is %s and its make variable WITH_WEBUI; these files hold an old name:\n  %s",
			webUITag, strings.Join(found, "\n  "))
	}
}

// TestWebUITag_OldNamesAreGone_CanFail proves the check sees each old name,
// and that only the records may hold one.
func TestWebUITag_OldNamesAreGone_CanFail(t *testing.T) {
	for _, name := range oldWebUINames {
		content := []byte("a line with " + name + " in it\n")
		for _, file := range []string{"Makefile", "docs/release/architecture.md", "changelog.d/1-x.md"} {
			if got := oldWebUINamesIn(file, content); len(got) != 1 || got[0] != file+": "+name {
				t.Errorf("%s with %s: got %q", file, name, got)
			}
		}
		for _, file := range []string{"CHANGELOG.md", "docs/SPEC.md", "ROADMAP.md", "docs/plans/3210.md"} {
			if got := oldWebUINamesIn(file, content); len(got) != 0 {
				t.Errorf("%s may hold %s: got %q", file, name, got)
			}
		}
	}
	if got := oldWebUINamesIn("Makefile", []byte("WITH_WEBUI ?= 0 # webui, qrdb-console\n")); len(got) != 0 {
		t.Errorf("the names of today are refused: %q", got)
	}
}

// copyBuildTree copies into a new directory the tracked files a build of the
// commands reads, and returns it. What a developer staged in the checkout is
// not tracked, so the copy has no front end.
func copyBuildTree(t *testing.T) string {
	t.Helper()
	repo := openRepo(t)
	dir := t.TempDir()
	for _, file := range trackedFiles(t, repo) {
		top, _, nested := strings.Cut(file, "/")
		switch {
		case !nested && file != "go.mod" && file != "go.sum":
			continue
		case nested && top != "cmd" && top != "pkg" && top != "internal" && top != "sdk":
			continue
		case strings.HasSuffix(file, "_test.go"):
			continue
		}
		content, err := repo.ReadFile(filepath.FromSlash(file))
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		target := filepath.Join(dir, filepath.FromSlash(file))
		if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// featureTags returns the Makefile's build tags without webui, which a
// caller's WITH_WEBUI=1 adds to them.
func featureTags(t *testing.T) []string {
	t.Helper()
	return slices.DeleteFunc(fullBuildTags(t), func(tag string) bool { return tag == webUITag })
}

// tagsEnv returns the environment of a go command that builds with tags,
// keeping the caller's other GOFLAGS.
func tagsEnv(tags []string) []string {
	flags := strings.TrimSpace(os.Getenv("GOFLAGS") + " -tags=" + strings.Join(tags, ","))
	return append(os.Environ(), "GOFLAGS="+flags)
}

// TestWebUITag_BuildNeedsABundle builds a copy of the tree in which nothing
// is staged: the compiler stops at the directory the tag embeds.
func TestWebUITag_BuildNeedsABundle(t *testing.T) {
	dir := copyBuildTree(t)
	tags := featureTags(t)
	for _, tc := range []struct{ tag, cmd, staged string }{
		{webUITag, "cmd/qrdbd", "webui_dist"},
		{"desktop", "cmd/qrdb", "frontend/dist"},
	} {
		t.Run(tc.tag, func(t *testing.T) {
			if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(path.Join(tc.cmd, tc.staged)))); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("%s/%s is tracked: a build's front end is never committed (stat: %v)", tc.cmd, tc.staged, err)
			}
			build := exec.Command("go", "build", "-o", os.DevNull, ".")
			build.Dir = filepath.Join(dir, filepath.FromSlash(tc.cmd))
			build.Env = tagsEnv(append(slices.Clone(tags), tc.tag))
			out, err := build.CombinedOutput()
			if err == nil {
				t.Fatalf("go build -tags %s ./%s succeeds with nothing staged in %s", tc.tag, tc.cmd, tc.staged)
			}
			if !strings.Contains(string(out), "pattern ") || !strings.Contains(string(out), tc.staged) {
				t.Fatalf("go build -tags %s ./%s fails, but not because %s is missing: %v\n%s", tc.tag, tc.cmd, tc.staged, err, out)
			}
		})
	}
}

// TestWebUITag_HeadlessEmbedsNothing lists qrdbd under every feature tag of
// the build and no webui: it embeds no file, whatever is staged, and compiles
// the file that says there is no console.
func TestWebUITag_HeadlessEmbedsNothing(t *testing.T) {
	const format = `{{range .EmbedPatterns}}embeds {{.}}{{"\n"}}{{end}}{{range .GoFiles}}{{.}}{{"\n"}}{{end}}`
	list := exec.Command("go", "list", "-f", format, "./cmd/qrdbd")
	list.Dir = repoRoot(t)
	list.Env = tagsEnv(featureTags(t))
	var errOut bytes.Buffer
	list.Stderr = &errOut
	out, err := list.Output()
	if err != nil {
		t.Fatalf("go list ./cmd/qrdbd: %v\n%s", err, errOut.String())
	}
	files := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if pattern, ok := strings.CutPrefix(line, "embeds "); ok {
			t.Errorf("qrdbd without %s embeds %s", webUITag, pattern)
		}
		files[line] = true
	}
	if !files["webui.go"] || files["webui_embed.go"] {
		t.Errorf("qrdbd without %s must compile webui.go and not webui_embed.go", webUITag)
	}
}

// headlessOnlyFiles and webUIOnlyFiles are the whole difference between the
// two builds: the files only one of them compiles, and the pattern the webui
// build embeds.
var (
	headlessOnlyFiles = []string{
		"cmd/qrdbd/webui.go",
		"pkg/api/rest/webui_headless.go",
		"pkg/server/webui_headless.go",
	}
	webUIOnlyFiles = []string{
		"cmd/qrdbd embeds webui_dist/*",
		"cmd/qrdbd/webui_embed.go",
		"pkg/api/rest/webui.go",
		"pkg/server/webui.go",
	}
)

// buildFiles returns every file go list says a build with tags compiles, in
// every package of the module, and every pattern one of them embeds. Paths are
// from the module's root. The list needs no staged console: -e reports a
// pattern that matches no file and lists the package's files all the same.
func buildFiles(t *testing.T, tags []string) []string {
	t.Helper()
	const module = "github.com/jeremyhahn/go-qrdb/"
	const format = `{{$p := .ImportPath}}` +
		`{{range .GoFiles}}{{$p}}/{{.}}{{"\n"}}{{end}}{{range .CgoFiles}}{{$p}}/{{.}}{{"\n"}}{{end}}` +
		`{{range .CFiles}}{{$p}}/{{.}}{{"\n"}}{{end}}{{range .HFiles}}{{$p}}/{{.}}{{"\n"}}{{end}}` +
		`{{range .SFiles}}{{$p}}/{{.}}{{"\n"}}{{end}}{{range .EmbedPatterns}}{{$p}} embeds {{.}}{{"\n"}}{{end}}`
	list := exec.Command("go", "list", "-e", "-f", format, "./...")
	list.Dir = repoRoot(t)
	list.Env = tagsEnv(tags)
	var errOut bytes.Buffer
	list.Stderr = &errOut
	out, err := list.Output()
	if err != nil {
		t.Fatalf("go list -e ./...: %v\n%s", err, errOut.String())
	}
	var files []string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		files = append(files, strings.TrimPrefix(line, module))
	}
	// The floor keeps an empty or partial listing from passing as no
	// difference.
	if len(files) < 1000 {
		t.Fatalf("go list names %d files; the module has thousands", len(files))
	}
	return files
}

// onlyIn returns the sorted entries of a that b does not have.
func onlyIn(a, b []string) []string {
	have := make(map[string]bool, len(b))
	for _, entry := range b {
		have[entry] = true
	}
	var only []string
	for _, entry := range a {
		if !have[entry] {
			only = append(only, entry)
		}
	}
	sort.Strings(only)
	return only
}

// constraintNames reports whether the build constraint of a Go source file
// names tag, negated or not.
func constraintNames(src []byte, tag string) bool {
	for _, line := range strings.Split(string(src), "\n") {
		if strings.HasPrefix(line, "package ") {
			return false
		}
		if !constraint.IsGoBuild(line) {
			continue
		}
		expr, err := constraint.Parse(line)
		if err != nil {
			return false
		}
		named := false
		// Eval may stop at the first operand that decides an expression, so
		// each answer is tried for the other tags.
		for _, others := range []bool{false, true} {
			expr.Eval(func(name string) bool {
				named = named || name == tag
				return others
			})
		}
		return named
	}
	return false
}

// TestWebUITag_SelectsOnlyTheConsoleFiles compares the files of every package
// under both tag sets. The tag selects the console's files and nothing else,
// so what the headless suites prove of any other package holds for the webui
// build too. The second half reads the constraint of every tracked file, which
// covers the repository's other modules and files for another platform.
func TestWebUITag_SelectsOnlyTheConsoleFiles(t *testing.T) {
	tags := featureTags(t)
	headless := buildFiles(t, tags)
	webui := buildFiles(t, append(slices.Clone(tags), webUITag))
	if got := onlyIn(headless, webui); !slices.Equal(got, headlessOnlyFiles) {
		t.Errorf("files only the headless build compiles:\n  %s\nwant:\n  %s",
			strings.Join(got, "\n  "), strings.Join(headlessOnlyFiles, "\n  "))
	}
	if got := onlyIn(webui, headless); !slices.Equal(got, webUIOnlyFiles) {
		t.Errorf("files only the webui build compiles:\n  %s\nwant:\n  %s",
			strings.Join(got, "\n  "), strings.Join(webUIOnlyFiles, "\n  "))
	}

	repo := openRepo(t)
	var named []string
	for _, file := range trackedFiles(t, repo) {
		if !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			continue
		}
		src, err := repo.ReadFile(filepath.FromSlash(file))
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		if constraintNames(src, webUITag) {
			named = append(named, file)
		}
	}
	want := slices.Concat(headlessOnlyFiles, webUIOnlyFiles)
	want = slices.DeleteFunc(want, func(entry string) bool { return strings.Contains(entry, " embeds ") })
	sort.Strings(named)
	sort.Strings(want)
	if !slices.Equal(named, want) {
		t.Errorf("files whose build constraint names %s:\n  %s\nwant:\n  %s",
			webUITag, strings.Join(named, "\n  "), strings.Join(want, "\n  "))
	}
}

// TestWebUITag_SelectsOnlyTheConsoleFiles_CanFail proves the comparison sees a
// file on either side, and the reading of a constraint each way to name a tag.
func TestWebUITag_SelectsOnlyTheConsoleFiles_CanFail(t *testing.T) {
	if got := onlyIn([]string{"c", "a", "b"}, []string{"b"}); !slices.Equal(got, []string{"a", "c"}) {
		t.Errorf("onlyIn = %q, want a and c", got)
	}
	for src, want := range map[string]bool{
		"// x\n\n//go:build webui\n\npackage p\n":                   true,
		"//go:build !webui\n\npackage p\n":                          true,
		"//go:build linux && (raft || !webui)\n\npackage p\n":       true,
		"//go:build raft || webui\n\npackage p\n":                   true,
		"//go:build !webui_x\n\npackage p\n":                        false,
		"package p\n\n// a comment\n//go:build webui\n":             false,
		"// the tag webui is not in a constraint here\npackage p\n": false,
	} {
		if got := constraintNames([]byte(src), webUITag); got != want {
			t.Errorf("constraintNames(%q) = %v, want %v", src, got, want)
		}
	}
}
