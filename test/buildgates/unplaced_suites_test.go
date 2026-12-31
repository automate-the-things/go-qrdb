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

// Every test suite of the repository runs in the merge queue or at night, or
// is listed in unplaced_suites.yml with the reason it does not (#3288).
//
// A suite is one of these, each found in the tree:
//
//   - `module <dir>`: a Go module that has tests;
//   - `tags <build constraint> in <dir>`: the test files of one directory
//     under test/integration that share a build constraint;
//   - `feature <name>`: a feature test/integration/features.mk maps files to;
//   - `typescript <dir>`: a TypeScript package that has tests.
//
// What runs is read from the workflows, never from a list kept here: every
// workflow with a merge_group or schedule trigger, every job and step whose
// `if:` does not rule that event out, every matrix entry, and what `make -n`
// prints for the goals those steps call. A condition this gate cannot decide
// (a variable, a needs output) counts as true. A script a recipe calls is not
// read, so a suite only such a script runs is reported as one that does not.
//
// A module runs when one of its tests does: the unit and FIPS leg gates hold
// the packages. The other Go suites run when every one of their tests does.

import (
	"bytes"
	"errors"
	"fmt"
	"go/build"
	"go/build/constraint"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/testfs"
)

const (
	unplacedSuitesFile = "test/buildgates/unplaced_suites.yml"
	workflowsDir       = ".github/workflows"
	integrationDir     = "test/integration"

	// unresolved stands for a value the workflow or script only has when it
	// runs: a secret, an output, a command substitution.
	unresolved = "\x00"
)

// placedEvents are the triggers whose jobs count: the merge queue, the night.
var placedEvents = []string{"merge_group", "schedule"}

// The kinds of suite, the first word of a suite's name.
const (
	moduleSuite     = "module"
	tagsSuite       = "tags"
	featureSuite    = "feature"
	typescriptSuite = "typescript"
)

// goTest is one Test, Fuzz, Example or Benchmark function.
type goTest struct{ dir, file, name string }

// testSuite is one suite of the tree. Dir is a TypeScript package's folder.
type testSuite struct {
	kind, name, dir string
	tests           []goTest
}

// placedSuite is a suite with the first job that runs it, or the tests no job
// runs.
type placedSuite struct {
	testSuite
	job    string
	missed []string
}

// unplacedSuite is one entry of unplaced_suites.yml.
type unplacedSuite struct {
	Suite  string `yaml:"suite"`
	Reason string `yaml:"reason"`
}

// ---- The suites of the tree ----

var goTestFuncPattern = regexp.MustCompile(`(?m)^func ((?:Test|Fuzz|Example|Benchmark)[A-Za-z0-9_]*)\(`)

// goTestsIn returns the test functions of the Go test files under root, by
// the module that holds them. TestMain is no test.
func goTestsIn(t *testing.T, root string, modules []string) map[string][]goTest {
	t.Helper()
	out := map[string][]goTest{}
	tree, err := os.OpenRoot(root)
	if err != nil {
		t.Fatalf("read the Go test files: %v", err)
	}
	defer func() { _ = tree.Close() }()
	err = fs.WalkDir(tree.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if p != "." && (name == "vendor" || name == "node_modules" || name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, "_test.go") {
			return nil
		}
		b, err := tree.ReadFile(p)
		if err != nil {
			return err
		}
		dir := path.Dir(p)
		mod := moduleOf(modules, dir)
		for _, m := range goTestFuncPattern.FindAllSubmatch(b, -1) {
			if fn := string(m[1]); fn != "TestMain" {
				out[mod] = append(out[mod], goTest{dir, name, fn})
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read the Go test files: %v", err)
	}
	return out
}

// moduleOf returns the module directory that holds dir, "" for none.
func moduleOf(modules []string, dir string) string {
	best := ""
	for _, m := range modules {
		if (m == "." || dir == m || strings.HasPrefix(dir, m+"/")) && (best == "" || best == "." || len(m) > len(best)) {
			best = m
		}
	}
	return best
}

// buildConstraint returns a Go file's //go:build expression, "" for none.
func buildConstraint(t *testing.T, file string) string {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf("read %s: %v", file, err)
	}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "package ") {
			break
		}
		if !constraint.IsGoBuild(line) {
			continue
		}
		x, err := constraint.Parse(line)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		return x.String()
	}
	return ""
}

var typescriptTestFile = regexp.MustCompile(`\.(test|spec)\.[cm]?[jt]sx?$`)

// typescriptPackages returns the folders with a package.json and at least one
// test file below it.
func typescriptPackages(t *testing.T, root string) []string {
	t.Helper()
	var packages, tests []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if n := d.Name(); n == ".git" || n == "vendor" || n == "node_modules" || n == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, filepath.Dir(p))
		if err != nil {
			return err
		}
		if d.Name() == "package.json" {
			packages = append(packages, filepath.ToSlash(rel))
		}
		if typescriptTestFile.MatchString(d.Name()) {
			tests = append(tests, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("find the TypeScript packages: %v", err)
	}
	return slices.DeleteFunc(packages, func(p string) bool {
		return !slices.ContainsFunc(tests, func(dir string) bool { return moduleOf(packages, dir) == p })
	})
}

// repositorySuites returns every suite of the tree at root, sorted by name.
func repositorySuites(t *testing.T, root string, modules []string) []testSuite {
	t.Helper()
	var suites []testSuite
	byModule := goTestsIn(t, root, modules)
	for mod, tests := range byModule {
		suites = append(suites, testSuite{kind: moduleSuite, name: moduleSuite + " " + mod, tests: tests})
	}

	tagSets := map[string][]goTest{}
	constraints := map[string]string{}
	inDir := map[string]goTest{}
	for _, gt := range byModule["."] {
		if gt.dir != integrationDir && !strings.HasPrefix(gt.dir, integrationDir+"/") {
			continue
		}
		file := path.Join(gt.dir, gt.file)
		c, seen := constraints[file]
		if !seen {
			if c = buildConstraint(t, filepath.Join(root, file)); c == "" {
				c = "(none)"
			}
			constraints[file] = c
		}
		name := fmt.Sprintf("%s %s in %s", tagsSuite, c, gt.dir)
		tagSets[name] = append(tagSets[name], gt)
		if gt.dir == integrationDir {
			inDir[gt.name] = gt
		}
	}
	for name, tests := range tagSets {
		suites = append(suites, testSuite{kind: tagsSuite, name: name, tests: tests})
	}

	for feature, names := range featureTests(t, root, makefileFeatures(t, root)) {
		s := testSuite{kind: featureSuite, name: featureSuite + " " + feature}
		for _, n := range names {
			s.tests = append(s.tests, inDir[n])
		}
		suites = append(suites, s)
	}
	for _, dir := range typescriptPackages(t, root) {
		suites = append(suites, testSuite{kind: typescriptSuite, name: typescriptSuite + " " + dir, dir: dir})
	}
	slices.SortFunc(suites, func(a, b testSuite) int { return strings.Compare(a.name, b.name) })
	return suites
}

// ---- Shell text ----

// shellCommand is one simple command: its words, the variables known where it
// runs, and the directory it runs in ("" when that is not known).
type shellCommand struct {
	words []string
	env   map[string]string
	dir   string
}

type shellTokenKind int

const (
	shellEnd shellTokenKind = iota
	shellWord
	shellOperator
	shellRedirect
)

// shellReader reads the commands of a script. It expands the variables it
// knows and puts unresolved for the rest. It reads what the workflows and
// recipes use, not all of the shell: a loop variable has no value, and both
// branches of an if are read.
type shellReader struct {
	src      string
	pos      int
	env      map[string]string
	dir      string
	outer    []string
	heredocs []string
	out      []shellCommand
}

// shellCommands returns the simple commands of script. The scripts a command
// hands to `sh -c`, `eval` or in-toolchain-image.sh are read in its place.
func shellCommands(script string, env map[string]string, dir string) []shellCommand {
	r := &shellReader{src: script, env: maps.Clone(env), dir: dir}
	if r.env == nil {
		r.env = map[string]string{}
	}
	var words []string
	for {
		kind, text := r.next()
		switch kind {
		case shellWord:
			words = append(words, text)
			continue
		case shellRedirect:
			if _, target := r.next(); text == "<<" {
				r.heredocs = append(r.heredocs, target)
			}
			continue
		case shellEnd:
			r.command(words)
			return r.out
		}
		r.command(words)
		words = nil
		switch text {
		case "(":
			r.outer = append(r.outer, r.dir)
		case ")":
			if n := len(r.outer); n > 0 {
				r.dir, r.outer = r.outer[n-1], r.outer[:n-1]
			}
		}
	}
}

// next returns the next token of the script.
func (r *shellReader) next() (shellTokenKind, string) {
	for r.pos < len(r.src) {
		switch rest := r.src[r.pos:]; {
		case rest[0] == ' ' || rest[0] == '\t' || rest[0] == '\r':
			r.pos++
		case strings.HasPrefix(rest, "\\\n"):
			r.pos += 2
		case rest[0] == '#':
			r.skipLine()
		case rest[0] == '\n':
			r.pos++
			r.skipHeredocs()
			return shellOperator, "\n"
		case strings.HasPrefix(rest, "&>"):
			r.pos++
			return r.redirect()
		case rest[0] == '<' || rest[0] == '>':
			return r.redirect()
		case strings.ContainsRune(";&|()", rune(rest[0])):
			r.pos++
			return shellOperator, rest[:1]
		default:
			if text, isWord := r.word(); isWord {
				return shellWord, text
			}
			return r.redirect()
		}
	}
	return shellEnd, ""
}

func (r *shellReader) skipLine() {
	if i := strings.IndexByte(r.src[r.pos:], '\n'); i >= 0 {
		r.pos += i
		return
	}
	r.pos = len(r.src)
}

func (r *shellReader) skipHeredocs() {
	for _, end := range r.heredocs {
		for r.pos < len(r.src) {
			line, _, _ := strings.Cut(r.src[r.pos:], "\n")
			r.pos = min(r.pos+len(line)+1, len(r.src))
			if strings.TrimSpace(line) == end {
				break
			}
		}
	}
	r.heredocs = nil
}

// redirect reads a redirection operator. The word after it is its target.
func (r *shellReader) redirect() (shellTokenKind, string) {
	start := r.pos
	for r.pos < len(r.src) && strings.IndexByte("<>&|", r.src[r.pos]) >= 0 {
		r.pos++
	}
	op := r.src[start:r.pos]
	if op == "<<" && strings.HasPrefix(r.src[r.pos:], "-") {
		r.pos++
	}
	return shellRedirect, op
}

// word reads one word. It is no word when it is the descriptor number of a
// redirection.
func (r *shellReader) word() (string, bool) {
	var b strings.Builder
	start := r.pos
	for r.pos < len(r.src) {
		switch c := r.src[r.pos]; c {
		case ' ', '\t', '\r', '\n', ';', '&', '|', '(', ')':
			return b.String(), true
		case '<', '>':
			return b.String(), strings.Trim(r.src[start:r.pos], "0123456789") != ""
		case '\'':
			text, _, _ := strings.Cut(r.src[r.pos+1:], "'")
			b.WriteString(text)
			r.pos = min(r.pos+len(text)+2, len(r.src))
		case '"':
			r.pos++
			r.quoted(&b)
		case '\\':
			if r.pos+1 < len(r.src) && r.src[r.pos+1] != '\n' {
				b.WriteByte(r.src[r.pos+1])
			}
			r.pos = min(r.pos+2, len(r.src))
		case '$', '`':
			b.WriteString(r.expansion())
		default:
			b.WriteByte(c)
			r.pos++
		}
	}
	return b.String(), true
}

// quoted reads the rest of a double-quoted string into b.
func (r *shellReader) quoted(b *strings.Builder) {
	for r.pos < len(r.src) {
		switch c := r.src[r.pos]; c {
		case '"':
			r.pos++
			return
		case '\\':
			if r.pos+1 == len(r.src) {
				r.pos++
				return
			}
			next := r.src[r.pos+1]
			if strings.IndexByte("$`\"\\\n", next) < 0 {
				b.WriteByte(c)
			}
			if next != '\n' {
				b.WriteByte(next)
			}
			r.pos += 2
		case '$', '`':
			b.WriteString(r.expansion())
		default:
			b.WriteByte(c)
			r.pos++
		}
	}
}

var shellName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*`)

// expansion reads a $ or ` expansion and returns its value.
func (r *shellReader) expansion() string {
	rest := r.src[r.pos:]
	if rest[0] == '`' {
		text, _, _ := strings.Cut(rest[1:], "`")
		r.pos = min(r.pos+len(text)+2, len(r.src))
		return unresolved
	}
	if strings.HasPrefix(rest, "$(") {
		r.pos += closing(rest[1:], '(', ')') + 1
		return unresolved
	}
	if strings.HasPrefix(rest, "${") {
		end := closing(rest[1:], '{', '}')
		r.pos += end + 1
		return r.parameter(strings.TrimSuffix(rest[2:end+1], "}"))
	}
	if name := shellName.FindString(rest[1:]); name != "" {
		r.pos += 1 + len(name)
		return r.value(name)
	}
	if len(rest) > 1 && strings.IndexByte("?@*#$!-0123456789", rest[1]) >= 0 {
		r.pos += 2
		return unresolved
	}
	r.pos++
	return "$"
}

func (r *shellReader) value(name string) string {
	if v, ok := r.env[name]; ok {
		return v
	}
	return unresolved
}

// parameter returns the value of a ${...} expansion. A variable with no known
// value takes its default.
func (r *shellReader) parameter(text string) string {
	name := shellName.FindString(text)
	op := text[len(name):]
	value, known := r.env[name]
	switch {
	case name == "":
		return unresolved
	case op == "":
		return r.value(name)
	case strings.HasPrefix(op, ":-"):
		if known && value != "" {
			return value
		}
		return r.expand(op[2:])
	case strings.HasPrefix(op, ":+"):
		if value == "" {
			return ""
		}
		return r.expand(op[2:])
	default:
		return unresolved
	}
}

func (r *shellReader) expand(text string) string {
	sub := &shellReader{src: text, env: r.env}
	var b strings.Builder
	sub.quoted(&b)
	return b.String()
}

// closing returns the length of the bracketed text src starts with, its
// quoted parts aside, or all of src when it does not close.
func closing(src string, open, end byte) int {
	depth := 0
	for i := 0; i < len(src); i++ {
		switch c := src[i]; c {
		case '\\':
			i++
		case '\'', '"':
			for i++; i < len(src) && src[i] != c; i++ {
				if c == '"' && src[i] == '\\' {
					i++
				}
			}
		case open:
			depth++
		case end:
			if depth--; depth == 0 {
				return i + 1
			}
		}
	}
	return len(src)
}

var (
	shellAssignment = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_]*)=((?s).*)$`)
	shellPrefixes   = []string{"if", "then", "elif", "else", "while", "until", "do", "!", "{", "time", "exec", "env", "export", unresolved}
)

// command records one simple command, or follows it into the script it runs.
func (r *shellReader) command(words []string) {
	set := map[string]string{}
	for len(words) > 0 {
		if m := shellAssignment.FindStringSubmatch(words[0]); m != nil {
			set[m[1]] = m[2]
		} else if !slices.Contains(shellPrefixes, words[0]) {
			break
		}
		words = words[1:]
	}
	env := r.env
	if len(words) > 0 {
		env = maps.Clone(r.env)
	}
	for name, value := range set {
		if strings.Contains(value, unresolved) {
			delete(env, name)
			continue
		}
		env[name] = value
	}
	if len(words) == 0 {
		return
	}
	switch base := path.Base(words[0]); {
	case base == "echo" || base == "printf":
	case base == "for" && len(words) > 1:
		delete(r.env, words[1])
	case base == "cd" && len(words) > 1:
		r.dir = joinDir(r.dir, words[1])
	case base == "eval":
		r.out = append(r.out, shellCommands(strings.Join(words[1:], " "), env, r.dir)...)
	case (base == "sh" || base == "bash") && len(words) > 2 && strings.HasPrefix(words[1], "-") && strings.HasSuffix(words[1], "c"):
		r.out = append(r.out, shellCommands(words[2], env, r.dir)...)
	case base == "in-toolchain-image.sh" && len(words) == 3:
		r.out = append(r.out, shellCommands(words[2], env, r.dir)...)
	case base == "in-toolchain-image.sh" && len(words) > 3:
		r.command(words[2:])
	default:
		r.out = append(r.out, shellCommand{words: words, env: env, dir: r.dir})
	}
}

// joinDir returns to seen from dir, "" when it is not known or not below the
// repository.
func joinDir(dir, to string) string {
	if dir == "" || path.IsAbs(to) || strings.Contains(to, unresolved) {
		return ""
	}
	if dir = path.Join(dir, to); dir == ".." || strings.HasPrefix(dir, "../") {
		return ""
	}
	return dir
}

// ---- Test commands ----

// testRun is one `go test` or package test command a job reaches.
type testRun struct {
	job, dir         string
	npm              bool
	tags             []string
	packages         []string
	run, skip, bench *regexp.Regexp
}

// goTestSwitches are go test's flags without a value.
var goTestSwitches = []string{"a", "asan", "benchmem", "cover", "failfast", "fullpath", "json", "msan", "race", "short", "v", "work", "x"}

// goTestRun reads a `go test` command's arguments. It returns false for a
// command that runs no test, or one whose selection is no literal.
func goTestRun(args []string, job, dir string) (testRun, bool) {
	tr := testRun{job: job, dir: dir}
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		if arg == "" {
			continue
		}
		if !strings.HasPrefix(arg, "-") {
			tr.packages = append(tr.packages, arg)
			continue
		}
		name, value, has := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name == "args" {
			break
		}
		if !has && !slices.Contains(goTestSwitches, name) && name != "c" && name != "n" && len(args) > 0 {
			value, args = args[0], args[1:]
		}
		switch name {
		case "c", "n", "list", "exec":
			return testRun{}, false
		case "tags":
			tr.tags = strings.FieldsFunc(value, func(c rune) bool { return c == ',' || c == ' ' })
		case "run", "skip", "bench":
			// Subtests are not told apart: the first element names the test.
			top, _, _ := strings.Cut(value, "/")
			re, err := regexp.Compile(top)
			if err != nil || strings.Contains(value, unresolved) {
				return testRun{}, false
			}
			switch {
			case name == "run":
				tr.run = re
			case name == "bench" && value != "":
				tr.bench = re
			case name == "skip" && value != "" && top == value:
				tr.skip = re
			}
		}
	}
	if len(tr.packages) == 0 {
		tr.packages = []string{"."}
	}
	return tr, true
}

// testRuns returns the test commands among cmds, those of a compose service
// they start included.
func testRuns(t *testing.T, root, job string, cmds []shellCommand) []testRun {
	t.Helper()
	var out []testRun
	for _, c := range cmds {
		if c.dir == "" {
			continue
		}
		w := c.words
		for i := range len(w) - 1 {
			if path.Base(w[i]) == "go" && w[i+1] == "test" {
				if tr, ok := goTestRun(w[i+2:], job, c.dir); ok {
					out = append(out, tr)
				}
				break
			}
		}
		switch joined := strings.Join(w[:min(3, len(w))], " "); {
		case strings.HasPrefix(joined+" ", "npm test "), joined == "npm run test",
			strings.HasPrefix(joined+" ", "npx vitest "), strings.HasPrefix(joined+" ", "npx jest "):
			out = append(out, testRun{job: job, dir: c.dir, npm: true})
		}
		if len(w) > 2 && w[0] == "docker" && w[1] == "compose" {
			out = append(out, testRuns(t, root, job, composeCommands(t, root, c))...)
		}
	}
	return out
}

// suiteCompose is the part of a compose file that decides what runs.
type suiteCompose struct {
	Services map[string]struct {
		Command     any `yaml:"command"`
		Environment any `yaml:"environment"`
	} `yaml:"services"`
}

// composeCommands returns the commands `docker compose up` starts in the
// services it names. A service's working directory is the repository: the
// integration image is built from it.
func composeCommands(t *testing.T, root string, c shellCommand) []shellCommand {
	t.Helper()
	up := slices.Index(c.words, "up")
	if up < 0 {
		return nil
	}
	var files []string
	for i, w := range c.words[:up] {
		if w == "-f" {
			files = append(files, c.words[i+1])
		}
	}
	if files == nil {
		files = []string{"docker-compose.yml"}
	}
	commands := map[string]string{}
	env := maps.Clone(c.env)
	for _, f := range files {
		b, err := os.ReadFile(filepath.Join(root, c.dir, f))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatalf("read the compose file of %q: %v", strings.Join(c.words, " "), err)
		}
		var doc suiteCompose
		if err := gocodecyaml.New[suiteCompose]().Unmarshal(b, &doc); err != nil {
			t.Fatalf("parse %s: %v", path.Join(c.dir, f), err)
		}
		for name, s := range doc.Services {
			if !slices.Contains(c.words[up:], name) {
				continue
			}
			if command, ok := s.Command.(string); ok {
				commands[name] = command
			}
			environment, _ := s.Environment.([]any)
			for _, kv := range environment {
				if k, v, ok := strings.Cut(fmt.Sprint(kv), "="); ok {
					env[k] = (&shellReader{env: c.env}).expand(v)
				}
			}
		}
	}
	var out []shellCommand
	for _, cmd := range commands {
		out = append(out, shellCommands(strings.ReplaceAll(cmd, "$$", "$"), env, ".")...)
	}
	return out
}

// selects reports whether the command's flags select the test.
func (tr *testRun) selects(gt goTest) bool {
	if strings.HasPrefix(gt.name, "Benchmark") {
		return tr.bench != nil && tr.bench.MatchString(gt.name)
	}
	return (tr.run == nil || tr.run.MatchString(gt.name)) && (tr.skip == nil || !tr.skip.MatchString(gt.name))
}

// names reports whether the command's package arguments name dir. Arguments
// only the script knows name every package when any is true.
func (tr *testRun) names(dir string, any bool) bool {
	for _, p := range tr.packages {
		if strings.Contains(p, unresolved) {
			if any {
				return true
			}
			continue
		}
		base, tree := strings.CutSuffix(p, "...")
		base = path.Join(tr.dir, base)
		if dir == base || tree && (base == "." || strings.HasPrefix(dir, base+"/")) {
			return true
		}
	}
	return false
}

// ---- What the workflows run ----

// suiteWorkflow is the part of a workflow that decides what runs.
type suiteWorkflow struct {
	Env  map[string]string `yaml:"env"`
	Jobs map[string]struct {
		If       string            `yaml:"if"`
		Uses     string            `yaml:"uses"`
		Env      map[string]string `yaml:"env"`
		Strategy struct {
			Matrix any `yaml:"matrix"`
		} `yaml:"strategy"`
		Steps []struct {
			If  string            `yaml:"if"`
			Run string            `yaml:"run"`
			Env map[string]string `yaml:"env"`
			Dir string            `yaml:"working-directory"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// makeCall is one make command a step runs.
type makeCall struct {
	job, dir string
	args     []string
	env      []string
}

// matrixEntries returns the jobs a matrix makes, as GitHub does: the product
// of its lists, then each include added to the entries it fits, or an entry
// of its own. An entry holds only the literal values.
func matrixEntries(matrix any) []map[string]string {
	entries := []map[string]string{{}}
	lists, _ := matrix.(map[string]any)
	include, _ := lists["include"].([]any)
	exclude, _ := lists["exclude"].([]any)
	axes := map[string]bool{}
	for _, key := range slices.Sorted(maps.Keys(lists)) {
		values, ok := lists[key].([]any)
		if !ok || key == "include" || key == "exclude" {
			continue
		}
		axes[key] = true
		var next []map[string]string
		for _, e := range entries {
			for _, v := range values {
				n := maps.Clone(e)
				maps.Copy(n, scalars(map[string]any{key: v}))
				next = append(next, n)
			}
		}
		entries = next
	}
	fits := func(e, with map[string]string) bool {
		for k, v := range with {
			if axes[k] && e[k] != v {
				return false
			}
		}
		return true
	}
	for _, x := range exclude {
		entries = slices.DeleteFunc(entries, func(e map[string]string) bool { return fits(e, scalars(x)) })
	}
	if len(axes) == 0 && len(include) > 0 {
		entries = nil
	}
	made := len(entries)
	for _, x := range include {
		add, used := scalars(x), false
		for _, e := range entries[:made] {
			if fits(e, add) {
				maps.Copy(e, add)
				used = true
			}
		}
		if !used {
			entries = append(entries, add)
		}
	}
	return entries
}

// scalars returns a mapping's scalar values.
func scalars(mapping any) map[string]string {
	out := map[string]string{}
	values, _ := mapping.(map[string]any)
	for k, v := range values {
		switch v.(type) {
		case nil, []any, map[string]any:
		default:
			out[k] = fmt.Sprint(v)
		}
	}
	return out
}

var workflowExpression = regexp.MustCompile(`\$\{\{\s*(.*?)\s*\}\}`)

// withValues puts known's values for the ${{ }} expressions of text, and
// unresolved for the others.
func withValues(text string, known map[string]string) string {
	return workflowExpression.ReplaceAllStringFunc(text, func(x string) string {
		if v, ok := known[workflowExpression.FindStringSubmatch(x)[1]]; ok {
			return v
		}
		return unresolved
	})
}

var conditionToken = regexp.MustCompile(`'(?:[^']|'')*'|&&|\|\||==|!=|<=|>=|[!()<>,]|[^\s!()<>,=&|']+`)

// ruledOut reports whether an `if:` is false whatever the values not in known
// are.
func ruledOut(cond string, known map[string]string) bool {
	cond = strings.TrimSpace(cond)
	if cond == "" {
		return false
	}
	cond = strings.TrimSuffix(strings.TrimPrefix(cond, "${{"), "}}")
	c := conditionReader{tokens: conditionToken.FindAllString(cond, -1), known: known}
	v := c.or()
	return v.known && !v.truth()
}

// conditionValue is an expression's value, when it is known.
type conditionValue struct {
	known bool
	text  string
}

func (v conditionValue) truth() bool { return v.text != "" && v.text != "false" && v.text != "0" }

func conditionBool(b bool) conditionValue {
	return conditionValue{known: true, text: fmt.Sprint(b)}
}

type conditionReader struct {
	tokens []string
	known  map[string]string
}

func (c *conditionReader) take(token string) bool {
	if len(c.tokens) > 0 && c.tokens[0] == token {
		c.tokens = c.tokens[1:]
		return true
	}
	return false
}

func (c *conditionReader) or() conditionValue {
	v := c.and()
	for c.take("||") {
		switch w := c.and(); {
		case v.known && v.truth():
		case v.known, w.known && w.truth():
			v = w
		default:
			v = conditionValue{}
		}
	}
	return v
}

func (c *conditionReader) and() conditionValue {
	v := c.equal()
	for c.take("&&") {
		switch w := c.equal(); {
		case v.known && !v.truth():
		case v.known, w.known && !w.truth():
			v = w
		default:
			v = conditionValue{}
		}
	}
	return v
}

func (c *conditionReader) equal() conditionValue {
	v := c.operand()
	for {
		switch {
		case c.take("=="):
			w := c.operand()
			v = conditionValue{known: v.known && w.known, text: fmt.Sprint(strings.EqualFold(v.text, w.text))}
		case c.take("!="):
			w := c.operand()
			v = conditionValue{known: v.known && w.known, text: fmt.Sprint(!strings.EqualFold(v.text, w.text))}
		case c.take("<"), c.take(">"), c.take("<="), c.take(">="):
			c.operand()
			v = conditionValue{}
		default:
			return v
		}
	}
}

func (c *conditionReader) operand() conditionValue {
	if c.take("!") {
		v := c.operand()
		return conditionValue{known: v.known, text: fmt.Sprint(!v.truth())}
	}
	if c.take("(") {
		v := c.or()
		c.take(")")
		return v
	}
	if len(c.tokens) == 0 {
		return conditionValue{}
	}
	token := c.tokens[0]
	c.tokens = c.tokens[1:]
	if c.take("(") {
		for len(c.tokens) > 0 && !c.take(")") {
			if !c.take(",") {
				c.or()
			}
		}
		return conditionValue{}
	}
	if text, ok := strings.CutPrefix(token, "'"); ok {
		return conditionValue{known: true, text: strings.ReplaceAll(strings.TrimSuffix(text, "'"), "''", "'")}
	}
	if token == "true" || token == "false" {
		return conditionBool(token == "true")
	}
	text, ok := c.known[token]
	return conditionValue{known: ok, text: text}
}

// workflowCommands returns the commands file runs on event, the workflows it
// calls included.
func workflowCommands(t *testing.T, root, file, event string) map[string][]shellCommand {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, workflowsDir, file))
	if err != nil {
		t.Fatalf("read the workflow: %v", err)
	}
	var wf suiteWorkflow
	if err := gocodecyaml.New[suiteWorkflow]().Unmarshal(b, &wf); err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	out := map[string][]shellCommand{}
	for id, job := range wf.Jobs {
		name := file + " job " + id
		for _, entry := range matrixEntries(job.Strategy.Matrix) {
			known := map[string]string{"github.event_name": event}
			for k, v := range entry {
				if !strings.Contains(v, "${{") {
					known["matrix."+k] = v
				}
			}
			if ruledOut(job.If, known) {
				continue
			}
			if called, ok := strings.CutPrefix(job.Uses, "./"+workflowsDir+"/"); ok {
				maps.Copy(out, workflowCommands(t, root, called, event))
			}
			jobEnv := withEnv(withEnv(nil, wf.Env, known), job.Env, known)
			for _, step := range job.Steps {
				if step.Run == "" || ruledOut(step.If, known) {
					continue
				}
				dir := joinDir(".", withValues(step.Dir, known))
				out[name] = append(out[name], shellCommands(withValues(step.Run, known), withEnv(jobEnv, step.Env, known), dir)...)
			}
		}
	}
	return out
}

// withEnv returns env with the values of add that are known.
func withEnv(env, add, known map[string]string) map[string]string {
	out := map[string]string{}
	maps.Copy(out, env)
	for k, v := range add {
		if v = withValues(v, known); strings.Contains(v, unresolved) {
			delete(out, k)
			continue
		}
		out[k] = v
	}
	return out
}

// makeCallOf reads a make command: its goals and its variables with a known
// value. It returns false for a command that is no make command, or has no
// goal with a known name.
func makeCallOf(c shellCommand, job string) (makeCall, bool) {
	if path.Base(c.words[0]) != "make" {
		return makeCall{}, false
	}
	call := makeCall{job: job, dir: c.dir}
	goals := false
	for i := 1; i < len(c.words); i++ {
		w := c.words[i]
		switch {
		case w == "-C" && i+1 < len(c.words):
			i++
			call.dir = joinDir(call.dir, c.words[i])
		case strings.HasPrefix(w, "-"), strings.Contains(w, unresolved):
		default:
			goals = goals || !shellAssignment.MatchString(w)
			call.args = append(call.args, w)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(c.env)) {
		if k != "PATH" && k != "HOME" && !strings.Contains(c.env[k], unresolved) {
			call.env = append(call.env, k+"="+c.env[k])
		}
	}
	return call, goals && call.dir != ""
}

// dryRunShell writes the shell and the make a dry run uses to dir. `make -n`
// runs a recipe line that calls $(MAKE), all of it: a container start, a test
// run, an rm. Under this shell such a line finds no tool but date and the
// make that prints what it would run in turn. The other lines are printed.
func dryRunShell(t *testing.T, dir string) (shell, mk string) {
	t.Helper()
	realMake, err := exec.LookPath("make")
	if err != nil {
		t.Fatalf("find make: %v", err)
	}
	date, err := exec.LookPath("date")
	if err != nil {
		t.Fatalf("find date: %v", err)
	}
	tools := filepath.Join(dir, "tools")
	if err := os.Mkdir(tools, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(date, filepath.Join(tools, "date")); err != nil {
		t.Fatal(err)
	}
	shell, mk = filepath.Join(dir, "sh"), filepath.Join(dir, "make")
	for name, body := range map[string]string{
		"sh":   fmt.Sprintf("#!/bin/sh\ncase \"$*\" in *'%s'*) PATH='%s'; export PATH ;; esac\nexec /bin/sh \"$@\"\n", mk, tools),
		"make": fmt.Sprintf("#!/bin/sh\nPATH='%s'; export PATH\nexec '%s' \"$@\"\n", os.Getenv("PATH"), realMake),
	} {
		if err := testfs.WriteFile(dir, name, []byte(body), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return shell, mk
}

// recipeCommands returns the commands the recipe lines in a dry run's output
// hold.
func recipeCommands(output string) []shellCommand {
	var cmds []shellCommand
	var recipe strings.Builder
	for line := range strings.Lines(output) {
		recipe.WriteString(line)
		if !strings.HasSuffix(line, "\\\n") {
			cmds = append(cmds, shellCommands(recipe.String(), nil, ".")...)
			recipe.Reset()
		}
	}
	return append(cmds, shellCommands(recipe.String(), nil, ".")...)
}

// placedRuns returns every test command the merge queue and the nightly run
// of the repository at root reach.
func placedRuns(t *testing.T, root string) []testRun {
	t.Helper()
	files, err := os.ReadDir(filepath.Join(root, workflowsDir))
	if err != nil {
		t.Fatalf("read the workflows: %v", err)
	}
	var runs []testRun
	calls := map[string]makeCall{}
	for _, f := range files {
		if ext := path.Ext(f.Name()); ext != ".yml" && ext != ".yaml" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(root, workflowsDir, f.Name()))
		if err != nil {
			t.Fatalf("read the workflow: %v", err)
		}
		var wf workflowFile
		if err := gocodecyaml.New[workflowFile]().Unmarshal(b, &wf); err != nil {
			t.Fatalf("parse %s: %v", f.Name(), err)
		}
		for _, event := range onTriggers(wf.On) {
			if !slices.Contains(placedEvents, event) {
				continue
			}
			for job, cmds := range workflowCommands(t, root, f.Name(), event) {
				runs = append(runs, testRuns(t, root, job, cmds)...)
				for _, c := range cmds {
					if call, ok := makeCallOf(c, job); ok {
						key := strings.Join(slices.Concat([]string{call.dir}, call.args, call.env), "\n")
						if first, seen := calls[key]; !seen || job < first.job {
							calls[key] = call
						}
					}
				}
			}
		}
	}

	shell, mk := dryRunShell(t, t.TempDir())
	var mu sync.Mutex
	var wg sync.WaitGroup
	slots := make(chan struct{}, runtime.GOMAXPROCS(0))
	for _, call := range calls {
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			cmd := exec.Command("make", "-n", "-i", "-k")
			cmd.Args = append(cmd.Args, "SHELL="+shell, "MAKE="+mk)
			cmd.Args = append(cmd.Args, call.args...)
			cmd.Dir = filepath.Join(root, call.dir)
			cmd.Env = scopeEnv(call.env...)
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			err := cmd.Run()
			found := testRuns(t, root, call.job, recipeCommands(stdout.String()))
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				t.Logf("%s: make -n %s: %v\n%s", call.job, strings.Join(call.args, " "), err, stderr.String())
			}
			runs = append(runs, found...)
		})
	}
	wg.Wait()
	slices.SortStableFunc(runs, func(a, b testRun) int { return strings.Compare(a.job, b.job) })
	return runs
}

// ---- The check ----

// placeSuites finds the job that runs each suite.
func placeSuites(t *testing.T, root string, modules []string, suites []testSuite, runs []testRun) []placedSuite {
	t.Helper()
	built := map[string]bool{}
	builds := func(tr *testRun, gt goTest) bool {
		key := strings.Join(tr.tags, ",") + " " + path.Join(gt.dir, gt.file)
		ok, seen := built[key]
		if !seen {
			ctx := build.Default
			ctx.GOOS, ctx.GOARCH, ctx.CgoEnabled, ctx.BuildTags = "linux", "amd64", true, tr.tags
			var err error
			if ok, err = ctx.MatchFile(filepath.Join(root, gt.dir), gt.file); err != nil {
				t.Fatalf("read the build constraint of %s: %v", path.Join(gt.dir, gt.file), err)
			}
			built[key] = ok
		}
		return ok
	}
	jobOf := func(s testSuite, gt goTest) string {
		mod := moduleOf(modules, gt.dir)
		for i := range runs {
			tr := &runs[i]
			if !tr.npm && moduleOf(modules, tr.dir) == mod && tr.names(gt.dir, s.kind == moduleSuite) && tr.selects(gt) && builds(tr, gt) {
				return tr.job
			}
		}
		return ""
	}
	out := make([]placedSuite, 0, len(suites))
	for _, s := range suites {
		p := placedSuite{testSuite: s}
		if s.kind == typescriptSuite {
			if i := slices.IndexFunc(runs, func(tr testRun) bool { return tr.npm && tr.dir == s.dir }); i >= 0 {
				p.job = runs[i].job
			}
		}
		for _, gt := range s.tests {
			job := jobOf(s, gt)
			if job == "" {
				p.missed = append(p.missed, gt.name)
				continue
			}
			p.job = job
			if s.kind == moduleSuite {
				p.missed = nil
				break
			}
		}
		out = append(out, p)
	}
	return out
}

// runs reports whether a job runs the suite.
func (p *placedSuite) runs() bool { return p.job != "" && len(p.missed) == 0 }

// unplacedSuiteProblems compares the suites with the list.
func unplacedSuiteProblems(suites []placedSuite, list []unplacedSuite) []string {
	var problems []string
	listed := map[string]bool{}
	for _, e := range list {
		if listed[e.Suite] {
			problems = append(problems, fmt.Sprintf("%s lists %q twice", unplacedSuitesFile, e.Suite))
			continue
		}
		listed[e.Suite] = true
		if strings.TrimSpace(e.Reason) == "" {
			problems = append(problems, fmt.Sprintf("%s lists %q without a reason", unplacedSuitesFile, e.Suite))
		}
		i := slices.IndexFunc(suites, func(p placedSuite) bool { return p.name == e.Suite })
		switch {
		case i < 0:
			problems = append(problems, fmt.Sprintf("%s lists %q, and the tree has no such suite: take the entry off", unplacedSuitesFile, e.Suite))
		case suites[i].runs():
			problems = append(problems, fmt.Sprintf("%s lists %q, and %s runs it: take the entry off", unplacedSuitesFile, e.Suite, suites[i].job))
		}
	}
	for _, p := range suites {
		if p.runs() || listed[p.name] {
			continue
		}
		what := "no job of the merge queue or the nightly run runs it"
		if p.job != "" {
			what = fmt.Sprintf("no job of the merge queue or the nightly run runs %d of its %d tests: %s", len(p.missed), len(p.tests), strings.Join(p.missed[:min(5, len(p.missed))], ", "))
		}
		problems = append(problems, fmt.Sprintf("test suite %q: %s. Give it a job, or list it in %s with the reason", p.name, what, unplacedSuitesFile))
	}
	return problems
}

func readUnplacedSuites(t *testing.T, root string) []unplacedSuite {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, unplacedSuitesFile))
	if err != nil {
		t.Fatalf("read the list: %v", err)
	}
	var list []unplacedSuite
	if err := gocodecyaml.New[[]unplacedSuite]().Unmarshal(b, &list); err != nil {
		t.Fatalf("parse %s: %v", unplacedSuitesFile, err)
	}
	return list
}

// placedSuitesAt returns the suites of the tree at root with the jobs that
// run them.
func placedSuitesAt(t *testing.T, root string) []placedSuite {
	t.Helper()
	modules, err := goModuleDirs(root)
	if err != nil {
		t.Fatalf("find the Go modules: %v", err)
	}
	return placeSuites(t, root, modules, repositorySuites(t, root, modules), placedRuns(t, root))
}

// TestEverySuiteRunsOrIsListed holds the repository to the rule at the top of
// this file.
func TestEverySuiteRunsOrIsListed(t *testing.T) {
	root := repoRoot(t)
	suites := placedSuitesAt(t, root)
	list := readUnplacedSuites(t, root)
	for _, p := range unplacedSuiteProblems(suites, list) {
		t.Error(p)
	}

	// A kind with no suite, or none that runs, is a search that broke.
	for _, kind := range []string{moduleSuite, tagsSuite, featureSuite, typescriptSuite} {
		if !slices.ContainsFunc(suites, func(p placedSuite) bool { return p.kind == kind && p.runs() }) {
			t.Errorf("found no %s suite that runs: the search for suites or for jobs is broken", kind)
		}
	}

	// Each entry is needed: the check fails without it.
	for i, e := range list {
		rest := slices.Delete(slices.Clone(list), i, i+1)
		if !slices.ContainsFunc(unplacedSuiteProblems(suites, rest), func(p string) bool { return strings.HasPrefix(p, fmt.Sprintf("test suite %q:", e.Suite)) }) {
			t.Errorf("the check passes without the entry %q", e.Suite)
		}
	}
}

// TestUnplacedSuiteProblems is each way the list and the jobs can disagree.
func TestUnplacedSuiteProblems(t *testing.T) {
	suites := []placedSuite{
		{testSuite: testSuite{name: "module a"}, job: "ci.yml job unit"},
		{testSuite: testSuite{name: "module b"}},
		{testSuite: testSuite{name: "feature c", tests: make([]goTest, 3)}, job: "ci.yml job integration", missed: []string{"TestLeft"}},
	}
	entries := func(names ...string) []unplacedSuite {
		var out []unplacedSuite
		for _, n := range names {
			out = append(out, unplacedSuite{Suite: n, Reason: "needs a GPU"})
		}
		return out
	}
	cases := []struct {
		name string
		list []unplacedSuite
		want []string
	}{
		{"every suite runs or is listed", entries("module b", "feature c"), nil},
		{"an entry is taken off", entries("feature c"), []string{`test suite "module b": no job of the merge queue or the nightly run runs it.`}},
		{"a suite runs in part", entries("module b"), []string{`test suite "feature c": no job of the merge queue or the nightly run runs 1 of its 3 tests: TestLeft.`}},
		{"a listed suite does not exist", entries("module b", "feature c", "module gone"), []string{`lists "module gone", and the tree has no such suite`}},
		{"an entry has no reason", append(entries("module b"), unplacedSuite{Suite: "feature c", Reason: " \n"}), []string{`lists "feature c" without a reason`}},
		{"a listed suite runs in a job", entries("module a", "module b", "feature c"), []string{`lists "module a", and ci.yml job unit runs it`}},
		{"an entry is there twice", entries("module b", "feature c", "module b"), []string{`lists "module b" twice`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := unplacedSuiteProblems(suites, tc.list)
			if len(got) != len(tc.want) {
				t.Fatalf("got %d problems, want %d: %q", len(got), len(tc.want), got)
			}
			for i, want := range tc.want {
				if !strings.Contains(got[i], want) {
					t.Errorf("problem %d is %q, want it to hold %q", i, got[i], want)
				}
			}
		})
	}
}

// suiteTree is a small repository with a suite for each way to run or not.
var suiteTree = map[string]string{
	"go.mod":                           "module example.test/root\n",
	"root_test.go":                     "package root\n\nfunc TestRoot(t *testing.T) {}\n",
	"queued/go.mod":                    "module example.test/queued\n",
	"queued/a_test.go":                 "package queued\n\nfunc TestA(t *testing.T) {}\n",
	"nightly/go.mod":                   "module example.test/nightly\n",
	"nightly/a_test.go":                "package nightly\n\nfunc TestA(t *testing.T) {}\n",
	"pronly/go.mod":                    "module example.test/pronly\n",
	"pronly/a_test.go":                 "package pronly\n\nfunc TestA(t *testing.T) {}\n",
	"byhand/go.mod":                    "module example.test/byhand\n",
	"byhand/a_test.go":                 "package byhand\n\nfunc TestA(t *testing.T) {}\n",
	"vetted/go.mod":                    "module example.test/vetted\n",
	"vetted/a_test.go":                 "package vetted\n\nfunc TestA(t *testing.T) {}\n",
	"compiled/go.mod":                  "module example.test/compiled\n",
	"compiled/a_test.go":               "package compiled\n\nfunc TestA(t *testing.T) {}\n",
	"bench/go.mod":                     "module example.test/bench\n",
	"bench/a_test.go":                  "package bench\n\nfunc BenchmarkA(b *testing.B) {}\n",
	"empty/go.mod":                     "module example.test/empty\n",
	"tagged/go.mod":                    "module example.test/tagged\n",
	"tagged/a_test.go":                 "//go:build special\n\npackage tagged\n\nfunc TestA(t *testing.T) {}\n",
	"web/package.json":                 "{}",
	"web/src/a.test.ts":                "",
	"site/package.json":                "{}",
	"site/a.spec.tsx":                  "",
	"plain/package.json":               "{}",
	"test/integration/one_test.go":     "//go:build integration\n\npackage integration\n\nfunc TestMain(m *testing.M) {}\n\nfunc TestOne(t *testing.T) {}\n",
	"test/integration/two_test.go":     "//go:build integration\n\npackage integration\n\nfunc TestTwo(t *testing.T) {}\n\nfunc TestTwoMore(t *testing.T) {}\n",
	"test/integration/api/a_test.go":   "//go:build integration\n\npackage api\n\nfunc TestAPI(t *testing.T) {}\n",
	"test/integration/api/gpu_test.go": "//go:build integration && gpu\n\npackage api\n\nfunc TestGPU(t *testing.T) {}\n",
	"test/integration/api/docker-compose.yml": `services:
  server:
    command: go test -tags gpu ./...
  tests:
    environment:
      - TAGS=${TAGS:-none}
      - PKGS=${PKGS:-./...}
      - RUN=${RUN:-}
    command: >
      sh -c "
      echo \"tests of $$PKGS\" &&
      go test -v -tags=$$TAGS $$PKGS -run \"$$RUN\"
      "
`,
	featuresMapFile: "INTTEST_one := one_test.go\nINTTEST_two := two_test.go\n",
	"Makefile": `.PHONY: unit queued feature api down vetted compiled bench tagged web
print-integration-features:
	@echo one two
unit:
	pkgs=$$(go list ./...); \
	(cd . && go test $$pkgs)
queued:
	cd queued && go test -race ./...
both-features:
	@for f in $(FEATURES); do $(MAKE) -s feature F=$$f; done
feature:
	docker compose run --rm integration go test -tags "integration" -run '^($(if $(filter one,$(F)),TestOne,TestTwo))$$' ./test/integration
api:
	@cd test/integration/api && touch ran && docker version && \
		PKGS='./test/integration/api/...' TAGS='integration' \
		docker compose -p x up --abort-on-container-exit tests; \
		$(MAKE) down
down:
	docker compose down
vetted:
	cd vetted && go vet ./...
compiled:
	cd compiled && go test -run '^$$' ./...
bench:
	cd bench && go test ./...
tagged:
	cd tagged && go test ./...
web:
	cd web && npm ci && npm test
`,
	".github/workflows/ci.yml": `on:
  pull_request:
  merge_group:
  workflow_dispatch:
jobs:
  unit:
    strategy:
      matrix:
        goal: [unit, queued]
    steps:
      - env:
          GOAL: ${{ matrix.goal }}
        run: scripts/in-toolchain-image.sh "$IMAGE" "make $GOAL TAGS='$TAGS'"
  features:
    env:
      FEATURES: ${{ matrix.features }}
    strategy:
      matrix:
        include:
          - group: all
            features: one two
    steps:
      - run: make both-features FEATURES="$FEATURES"
  api:
    if: ${{ !cancelled() && vars.API != 'off' }}
    steps:
      - run: |
          rc=0
          make api || rc=$?
          exit $rc
  others:
    steps:
      - run: make vetted compiled bench tagged web
      - run: |
          echo "run make pronly, or: go test ./..."
          cat <<EOF
          cd pronly && go test ./...
          EOF
      - if: github.event_name == 'pull_request'
        run: cd pronly && go test ./...
  pull:
    if: github.event_name != 'merge_group'
    steps:
      - run: cd pronly && go test ./...
`,
	".github/workflows/nightly.yml": `on:
  schedule:
    - cron: "0 1 * * *"
jobs:
  call:
    uses: ./.github/workflows/called.yml
`,
	".github/workflows/called.yml": `on: workflow_call
jobs:
  nightly:
    steps:
      - working-directory: nightly
        run: go test ./...
`,
	".github/workflows/batch.yml": `on: workflow_dispatch
jobs:
  byhand:
    steps:
      - run: cd byhand && go test ./...
`,
}

// TestSuitesAndJobsAreDerived runs the search on suiteTree.
func TestSuitesAndJobsAreDerived(t *testing.T) {
	root := t.TempDir()
	for name, body := range suiteTree {
		file := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(file), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const none = "no job"
	want := map[string]string{
		"module .":                             "ci.yml job unit",
		"module queued":                        "ci.yml job unit",
		"module nightly":                       "called.yml job nightly",
		"module pronly":                        none,
		"module byhand":                        none,
		"module vetted":                        none,
		"module compiled":                      none,
		"module bench":                         none,
		"module tagged":                        none,
		"feature one":                          "ci.yml job features",
		"feature two":                          "ci.yml job features, without TestTwoMore",
		"typescript web":                       "ci.yml job others",
		"typescript site":                      none,
		"tags integration in test/integration": "ci.yml job features, without TestTwoMore",
		"tags integration in test/integration/api":        "ci.yml job api",
		"tags integration && gpu in test/integration/api": none,
	}
	got := map[string]string{}
	for _, p := range placedSuitesAt(t, root) {
		state := none
		if p.job != "" {
			state = p.job
			if len(p.missed) > 0 {
				state += ", without " + strings.Join(p.missed, " ")
			}
		}
		got[p.name] = state
	}
	for _, name := range slices.Sorted(maps.Keys(want)) {
		if got[name] != want[name] {
			t.Errorf("suite %q: got %q, want %q", name, got[name], want[name])
		}
		delete(got, name)
	}
	if len(got) > 0 {
		t.Errorf("found suites the tree does not have: %v", got)
	}
	if _, err := os.Stat(filepath.Join(root, integrationDir, "api", "ran")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the dry run ran a tool of a recipe line that calls make: stat gives %v", err)
	}
}

// TestShellCommands is what the reader makes of the shell text the workflows
// and recipes hold.
func TestShellCommands(t *testing.T) {
	env := map[string]string{"LEG": "rest", "NONE": ""}
	cases := []struct {
		name, script string
		want         []string
	}{
		{"operators part commands", "a 1; b 2 && c | d || e &\nf", []string{". a 1", ". b 2", ". c", ". d", ". e", ". f"}},
		{"quotes", `a 'x $LEG' "y $LEG" z\ z "\"q\" \w"`, []string{`. a|x $LEG|y rest|z z|"q" \w`}},
		{"a line goes on", "a \\\n  b", []string{". a b"}},
		{"comments", "a b#c # d; e\nf", []string{". a b#c", ". f"}},
		{"redirections", "a >out 2>&1 b <in &>all; c 2", []string{". a b", ". c 2"}},
		{"a here document", "a <<'EOF'\nb; c\nEOF\nd", []string{". a", ". d"}},
		{"an unclosed quote ends with the text", "a 'b c", []string{". a|b c"}},
		{"parameters", "a ${LEG} ${LEG:-x} ${NO:-d $LEG} ${LEG:+-p $LEG} ${LEG#r} $1", []string{". a|rest|rest|d rest|-p rest|?|?"}},
		{"an empty parameter", `a "${NONE:-d}" "${NONE:+x}" "$NONE"`, []string{". a|d||"}},
		{"substitutions", "a $(b \"$(c ')')\") `d e` $((1 + 2)) 5$", []string{". a ? ? ? 5$"}},
		{"assignments last", "X=1; a $X; X=$(b); a $X; X=2 a $X; a $X", []string{". a 1", ". a ?", ". a ?", ". a ?"}},
		{"a loop variable has no value", "LEG=1\nfor LEG in a b; do c $LEG; done", []string{". c ?", ". done"}},
		{"prefixes", "if ! A=1 env B=2 a; then exec b; fi", []string{". a", ". b", ". fi"}},
		{"directories", "cd x && a; (cd y && b); c; cd ../.. && d; cd $NO; e", []string{"x a", "x/y b", "x c", " d", " e"}},
		{"scripts in arguments", `sh -c "a $LEG"; bash -ec 'b; c'; eval "d e" f; x/in-toolchain-image.sh "$I" "cd z && g '$LEG'"; in-toolchain-image.sh i h 1`,
			[]string{". a rest", ". b", ". c", ". d e f", "z g rest", ". h 1"}},
		{"text a command prints", `echo "a; b"; printf '%s' "make x"`, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			for _, c := range shellCommands(tc.script, env, ".") {
				sep := " "
				if slices.ContainsFunc(c.words, func(w string) bool { return w == "" || strings.Contains(w, " ") }) {
					sep = "|"
				}
				got = append(got, c.dir+" "+strings.ReplaceAll(strings.Join(c.words, sep), unresolved, "?"))
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

// TestGoTestRun is which `go test` commands run a test, and which.
func TestGoTestRun(t *testing.T) {
	cases := []struct {
		args string
		test string
		want bool
	}{
		{"-race ./a", "TestX", true},
		{"-v -tags=t ./a -run TestX -timeout 5m", "TestX", true},
		{"-run ^TestX$/sub ./a", "TestX", true},
		{"-run ^TestY$ ./a", "TestX", false},
		{"-skip ^TestX ./a", "TestX", false},
		{"-skip ^TestX$/slow ./a", "TestX", true},
		{"-run $^ ./a -args -run TestX", "TestX", false},
		{"-c ./a", "TestX", false},
		{"-exec /bin/true ./a", "TestX", false},
		{"-list . ./a", "TestX", false},
		{"-run " + unresolved + " ./a", "TestX", false},
		{"-run ( ./a", "TestX", false},
		{"-bench=. ./a", "BenchmarkX", true},
		{"./a", "BenchmarkX", false},
		{"./b", "TestX", false},
		{"", "TestX", false},
		{"./...", "TestX", true},
		{unresolved, "TestX", false},
	}
	for _, tc := range cases {
		tr, ok := goTestRun(strings.Fields(tc.args), "job", ".")
		if got := ok && tr.names("a", false) && tr.selects(goTest{"a", "x_test.go", tc.test}); got != tc.want {
			t.Errorf("go test %s: runs %s is %v, want %v", tc.args, tc.test, got, tc.want)
		}
	}
}

// TestRuledOut is which conditions keep a job out of a merge_group run.
func TestRuledOut(t *testing.T) {
	known := map[string]string{"github.event_name": "merge_group", "matrix.leg": "3"}
	for cond, want := range map[string]bool{
		"":                                   false,
		"false":                              true,
		"always()":                           false,
		"${{ github.event_name == 'push' }}": true,
		"github.event_name != 'push'":        false,
		"github.event_name == 'MERGE_GROUP'": false,
		"!cancelled() && github.event_name == 'schedule'":                                           true,
		"github.event_name == 'schedule' || github.event_name == 'merge_group'":                     false,
		"github.event_name == 'schedule' || github.event_name == 'push'":                            true,
		"github.event_name == 'schedule' || needs.a.outputs.b == 'true'":                            false,
		"(github.event_name == 'push' || github.event_name == 'schedule') && vars.X":                true,
		"!(github.event_name == 'merge_group')":                                                     true,
		"!vars.X":                                                                                   false,
		"matrix.leg == '3' && env.X != ''":                                                          false,
		"env.X != '' && matrix.leg == '1'":                                                          true,
		"contains(fromJSON('[1, 2]'), 'it''s') && github.event_name == 'push'":                      true,
		"needs.a.outputs.n > 3 && github.event_name == 'merge_group'":                               false,
		"github.event_name == 'merge_group' && github.event_name":                                   false,
		"needs.a.result == 'success' && needs.b.result == 'success' || github.event_name == 'push'": false,
	} {
		if got := ruledOut(cond, known); got != want {
			t.Errorf("ruledOut(%q) = %v, want %v", cond, got, want)
		}
	}
}

// TestMatrixEntries is the jobs GitHub makes of a matrix.
func TestMatrixEntries(t *testing.T) {
	cases := []struct {
		name, matrix string
		want         []map[string]string
	}{
		{"none", "", []map[string]string{{}}},
		{"an expression", "${{ fromJSON(needs.a.outputs.m) }}", []map[string]string{{}}},
		{"a product", "{a: [1, 2], b: [x]}", []map[string]string{{"a": "1", "b": "x"}, {"a": "2", "b": "x"}}},
		{"an exclude", "{a: [1, 2], exclude: [{a: 1}]}", []map[string]string{{"a": "2"}}},
		{"only includes", "{include: [{a: 1}, {a: 2, c: y}]}", []map[string]string{{"a": "1"}, {"a": "2", "c": "y"}}},
		{"an include that fits and one that does not", "{a: [1, 2], include: [{a: 1, c: y}, {a: 3}]}", []map[string]string{{"a": "1", "c": "y"}, {"a": "2"}, {"a": "3"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var matrix any
			if err := gocodecyaml.New[any]().Unmarshal([]byte(tc.matrix), &matrix); err != nil {
				t.Fatal(err)
			}
			if got := matrixEntries(matrix); !slices.EqualFunc(got, tc.want, maps.Equal[map[string]string, map[string]string]) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}
