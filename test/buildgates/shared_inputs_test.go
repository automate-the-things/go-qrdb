// Copyright (c) 2025 Automate The Things, LLC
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
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

// This file holds the inputs the gates of this package share (#3103): one answer per distinct
// `go list` over the repository, and one read and one parse of its Go files. Each gate once made
// its own, and together those reached the package's time limit on a slow runner.
//
// Sharing is sound because no test changes the repository's own files. A test that changes its
// inputs does so in a copy, and a test of what make does when the go command misbehaves passes its
// own GO= command around realGo, which never reads the shared answers.

const (
	// goListShimDir holds the `go` script that answers a repeated `go list` from the first one's
	// output. TestMain puts it first on the PATH of this process, and so of every command it runs.
	goListShimDir = "testdata/golist"
	// realGoEnv and goListAnswersEnv tell that script the go command it stands in for and the
	// directory that keeps its answers.
	realGoEnv        = "BUILDGATES_REAL_GO"
	goListAnswersEnv = "BUILDGATES_GO_LIST_ANSWERS"
)

// realGo is the go command itself, for a test that must not get a shared answer.
var realGo string

// TestMain shares the run's go list answers and removes them afterwards.
func TestMain(m *testing.M) {
	os.Exit(runWithGoListShim(m))
}

func runWithGoListShim(m *testing.M) int {
	answers, err := os.MkdirTemp("", "buildgates-go-list-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "buildgates: make the go list answers directory: %v\n", err)
		return 1
	}
	defer func() { _ = os.RemoveAll(answers) }()
	if err := useGoListShim(answers); err != nil {
		fmt.Fprintf(os.Stderr, "buildgates: use the go list shim: %v\n", err)
		return 1
	}
	return m.Run()
}

// useGoListShim sets realGo and makes the shim this process's go command, with its answers in
// answers. In a run that a command of another such run started, PATH already finds a shim: the
// real go command is then the one that run found.
func useGoListShim(answers string) error {
	realGo = os.Getenv(realGoEnv)
	if realGo == "" {
		var err error
		if realGo, err = exec.LookPath("go"); err != nil {
			return err
		}
	}
	shim, err := filepath.Abs(goListShimDir)
	if err != nil {
		return err
	}
	for name, value := range map[string]string{
		realGoEnv:        realGo,
		goListAnswersEnv: answers,
		"PATH":           shim + string(os.PathListSeparator) + os.Getenv("PATH"),
	} {
		if err := os.Setenv(name, value); err != nil {
			return err
		}
	}
	if found, err := exec.LookPath("go"); err != nil || found != filepath.Join(shim, "go") {
		return fmt.Errorf("PATH finds %q (%v), want the shim in %s", found, err, shim)
	}
	return nil
}

// repoFile is one entry of the repository walk: a Go file and its source, or a path the walk could
// not read. Which of them matter, and which errors are tolerated, is each gate's own rule.
type repoFile struct {
	path, rel string // absolute, and slash-separated relative to the repository root
	walkErr   error
	src       []byte
	readErr   error
}

// under reports whether the entry lies in a directory named by a path component in names.
func (f repoFile) under(names map[string]bool) bool {
	dirs := strings.Split(f.rel, "/")
	return slices.ContainsFunc(dirs[:len(dirs)-1], func(d string) bool { return names[d] })
}

var repoGoFilesOnce struct {
	sync.Once
	files []repoFile
	err   error
}

// repoGoFiles reads every .go file of the repository outside .git and node_modules, once per run,
// in walk order. Callers must not change what it returns.
func repoGoFiles(t *testing.T) []repoFile {
	t.Helper()
	root := repoRoot(t)
	s := &repoGoFilesOnce
	s.Do(func() { s.files, s.err = readGoFiles(root) })
	if s.err != nil {
		t.Fatalf("read the Go files of %s: %v", root, s.err)
	}
	return s.files
}

// readGoFiles is repoGoFiles for the tree at root.
func readGoFiles(root string) ([]repoFile, error) {
	// Rooted at root so a file read cannot be redirected by a symlink swapped in between the
	// walk's directory read and the read of the file (G122).
	rootFS, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rootFS.Close() }()
	var files []repoFile
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}
		f := repoFile{path: path, rel: filepath.ToSlash(rel), walkErr: err}
		switch {
		case err != nil:
			files = append(files, f)
			if d != nil && d.IsDir() {
				return filepath.SkipDir
			}
		case d.IsDir():
			if d.Name() == ".git" || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
		case strings.HasSuffix(path, ".go"):
			files = append(files, f)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	inParallel(len(files), func(i int) {
		if files[i].walkErr == nil {
			files[i].src, files[i].readErr = rootFS.ReadFile(filepath.FromSlash(files[i].rel))
		}
	})
	return files, nil
}

// repoSyntax is the parse of repoGoFiles: files[i] is the AST of entry i, nil for one that is
// generated, unread or does not parse.
type repoSyntax struct {
	fset      *token.FileSet
	files     []*ast.File
	generated []bool
}

var repoSyntaxOnce struct {
	sync.Once
	syntax repoSyntax
}

// repoGoSyntax parses the files repoGoFiles read, comments included, once per run. Callers must not
// change what it returns.
func repoGoSyntax(t *testing.T) ([]repoFile, repoSyntax) {
	t.Helper()
	src := repoGoFiles(t)
	s := &repoSyntaxOnce
	s.Do(func() { s.syntax = parseGoFiles(src) })
	return src, s.syntax
}

func parseGoFiles(src []repoFile) repoSyntax {
	s := repoSyntax{fset: token.NewFileSet(), files: make([]*ast.File, len(src)), generated: make([]bool, len(src))}
	inParallel(len(src), func(i int) {
		f := src[i]
		if f.walkErr != nil || f.readErr != nil {
			return
		}
		if s.generated[i] = generatedHeader.Match(f.src); s.generated[i] {
			return
		}
		if file, err := parser.ParseFile(s.fset, f.path, f.src, parser.ParseComments|parser.SkipObjectResolution); err == nil {
			s.files[i] = file
		}
	})
	return s
}

// inParallel calls do(0) to do(n-1) from GOMAXPROCS goroutines and returns when all have returned.
func inParallel(n int, do func(i int)) {
	next := make(chan int)
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for i := range next {
				do(i)
			}
		})
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
}

// TestGoListShim proves the shim changes no answer: it repeats the go command's stdout for the same
// question only, asks again for another directory, argument or go environment, stores no failure,
// and passes every other go command through.
func TestGoListShim(t *testing.T) {
	t.Parallel()
	answers, log := t.TempDir(), filepath.Join(t.TempDir(), "runs")
	fake, err := filepath.Abs("testdata/golistfake/go")
	if err != nil {
		t.Fatal(err)
	}
	a, b := t.TempDir(), t.TempDir()
	for _, step := range []struct {
		name, dir, env string
		args           []string
		runs           bool // the real go command runs
		status         int
	}{
		{"first", a, "GOFLAGS=", []string{"list", "./x"}, true, 0},
		{"repeated", a, "GOFLAGS=", []string{"list", "./x"}, false, 0},
		{"repeated with a Makefile variable", a, "GO_TEST_PKGS=./x", []string{"list", "./x"}, false, 0},
		{"other directory", b, "GOFLAGS=", []string{"list", "./x"}, true, 0},
		{"other arguments", a, "GOFLAGS=", []string{"list", "-e", "./x"}, true, 0},
		{"arguments joined", a, "GOFLAGS=", []string{"list", "-e ./x"}, true, 0},
		{"other go environment", a, "GOFLAGS=-mod=mod", []string{"list", "./x"}, true, 0},
		{"failure", a, "GOFLAGS=", []string{"list", "./broken"}, true, 3},
		{"failure repeated", a, "GOFLAGS=", []string{"list", "./broken"}, true, 3},
		{"not a list", a, "GOFLAGS=", []string{"env", "./x"}, true, 0},
		{"not a list, repeated", a, "GOFLAGS=", []string{"env", "./x"}, true, 0},
	} {
		if err := os.WriteFile(log, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		// The arguments hold no quote; stderr is the shim's own business, not part of the answer.
		out, err := runStep(step.dir, "go '"+strings.Join(step.args, "' '")+"' 2>/dev/null",
			realGoEnv+"="+fake, goListAnswersEnv+"="+answers, "BUILDGATES_FAKE_GO_LOG="+log, "GOFLAGS=", step.env)
		status := 0
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			status = exit.ExitCode()
		} else if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if status != step.status {
			t.Errorf("%s: exit status %d (%v), want %d", step.name, status, err, step.status)
		}
		real, err := filepath.EvalSymlinks(step.dir)
		if err != nil {
			t.Fatal(err)
		}
		flags, _ := strings.CutPrefix(step.env, "GOFLAGS=")
		if strings.HasPrefix(step.env, "GO_") {
			flags = ""
		}
		if want := real + " " + strings.Join(step.args, " ") + " " + flags + "\n"; out != want {
			t.Errorf("%s: printed %q, want %q", step.name, out, want)
		}
		ran, err := os.ReadFile(log)
		if err != nil {
			t.Fatal(err)
		}
		if (len(ran) != 0) != step.runs {
			t.Errorf("%s: the go command ran = %v, want %v", step.name, len(ran) != 0, step.runs)
		}
	}
}

// TestReadGoFiles proves the shared read and parse hand each gate what its own walk found: every
// .go file outside .git and node_modules, vendored, generated and broken ones marked as such, and
// a file that cannot be read as an error rather than as absent.
func TestReadGoFiles(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for rel, src := range map[string]string{
		"a.go":                  "package a\n",
		"broken.go":             "packag a\n",
		"gen.go":                "// Code generated by x. DO NOT EDIT.\npackage a\n",
		"notes.md":              "not Go\n",
		"vendor/v/v.go":         "package v\n",
		"web/node_modules/n.go": "package n\n",
		".git/g.go":             "package g\n",
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(root, "missing"), filepath.Join(root, "link.go")); err != nil {
		t.Fatal(err)
	}
	files, err := readGoFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	syntax := parseGoFiles(files)
	var got []string
	for i, f := range files {
		got = append(got, fmt.Sprintf("%s read=%v generated=%v parsed=%v vendored=%v",
			f.rel, f.readErr == nil, syntax.generated[i], syntax.files[i] != nil, f.under(skipDirs)))
	}
	want := []string{
		"a.go read=true generated=false parsed=true vendored=false",
		"broken.go read=true generated=false parsed=false vendored=false",
		"gen.go read=true generated=true parsed=false vendored=false",
		"link.go read=false generated=false parsed=false vendored=false",
		"vendor/v/v.go read=true generated=false parsed=true vendored=true",
	}
	if !slices.Equal(got, want) {
		t.Errorf("read\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if gone, err := readGoFiles(filepath.Join(root, "gone")); err == nil {
		t.Errorf("reading a missing tree returned %v and no error", gone)
	}
}
