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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// #2314 (R-D1): the integration stage of the CI image builds the
// test/integration test binary and every binary the suites build through
// qrdbdharness.BuildBinary, so each feature run starts from a warm /gocache
// instead of compiling them again. This gate holds the stage's builds to the
// suites' calls: a suite that builds a new package or tag set adds the
// matching `go build` to the stage, or its feature runs go cold again.

// integrationSuiteDir is the package whose test binary the stage builds.
const integrationSuiteDir = "test/integration"

// warmBuild is one harness build: a package under one tag set.
type warmBuild struct {
	pkg  string
	tags string
}

func (b warmBuild) String() string { return b.pkg + ` -tags "` + b.tags + `"` }

var (
	// warmTestBuild is the stage's build of the suites' test binary, under
	// the tag set make docker-build-it passes as IT_TAGS.
	warmTestBuild = regexp.MustCompile(`go test -c -tags "\$\{IT_TAGS\}" -o \S+ \./test/integration(?:[\s;]|$)`)
	// warmHarnessBuild is one of the stage's builds the way BuildBinary runs
	// them: go build -buildvcs=false -tags <set> from the source root.
	warmHarnessBuild = regexp.MustCompile(`go build -buildvcs=false -tags "([^"]*)" -o \S+ (\S+?);`)
)

// releasedBuildStage builds the packages a suite names by import path: those of
// a release pinned in a module of its own (test/integration/testdata/released),
// which no change of the tree rebuilds. The integration stage is built FROM it
// (integration_image_deps_test.go), so its /gocache holds them.
const releasedBuildStage = "integration-deps"

// stageRuns returns the RUN instructions of the named stage of src.
func stageRuns(src, stage string) []string {
	var runs []string
	in := false
	for _, ins := range dockerInstructions(src) {
		fields := strings.Fields(ins)
		switch strings.ToUpper(fields[0]) {
		case "FROM":
			args := slices.DeleteFunc(fields[1:], func(f string) bool { return strings.HasPrefix(f, "--") })
			in = len(args) == 3 && strings.EqualFold(args[1], "AS") && args[2] == stage
		case "RUN":
			if in {
				runs = append(runs, ins)
			}
		}
	}
	return runs
}

// integrationWarmDefects reports what the integration stage of the
// Dockerfile src does not build of the test binary and the required harness
// builds.
func integrationWarmDefects(src string, required []warmBuild) []string {
	runs := stageRuns(src, integrationStage)
	if len(runs) == 0 {
		return []string{"the `" + integrationStage + "` stage runs nothing: no build warms /gocache"}
	}
	var defects []string
	all := strings.Join(runs, "\n")
	if !warmTestBuild.MatchString(all) {
		defects = append(defects, "the `"+integrationStage+"` stage does not build the "+integrationSuiteDir+
			` test binary (go test -c -tags "${IT_TAGS}" -o <file> ./test/integration)`)
	}
	harnessBuilt := func(runs string) []warmBuild {
		var built []warmBuild
		for _, m := range warmHarnessBuild.FindAllStringSubmatch(runs, -1) {
			// ${IT_HARNESS_TAGS} is the Makefile's IT_HARNESS_TAGS, which
			// TestIntegrationImagePrebuildsFeatureBuilds holds to
			// qrdbdharness.DefaultBuildTags.
			tags := strings.ReplaceAll(m[1], "${IT_HARNESS_TAGS}", qrdbdharness.DefaultBuildTags)
			built = append(built, warmBuild{pkg: m[2], tags: tags})
		}
		return built
	}
	built := harnessBuilt(all)
	released := harnessBuilt(strings.Join(stageRuns(src, releasedBuildStage), "\n"))
	for _, b := range required {
		stage, in := integrationStage, built
		if !strings.HasPrefix(b.pkg, "./") {
			stage, in = releasedBuildStage, released
		}
		if !slices.Contains(in, b) {
			defects = append(defects, "the `"+stage+"` stage does not build "+b.String()+
				" (go build -buildvcs=false -tags \"<set>\" -o <file> <pkg>;), which a suite builds through qrdbdharness.BuildBinary")
		}
	}
	return defects
}

// harnessBuilds returns every package and tag set the Go files of dir build
// through qrdbdharness.BuildBinary, and each call it cannot resolve.
func harnessBuilds(dir string) ([]warmBuild, []string, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		return nil, nil, err
	}
	fset := token.NewFileSet()
	var files []*ast.File
	consts := map[string]string{}
	for _, p := range paths {
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, nil, err
		}
		files = append(files, f)
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok || g.Tok != token.CONST {
				continue
			}
			for _, spec := range g.Specs {
				vs := spec.(*ast.ValueSpec)
				for i, name := range vs.Names {
					if i < len(vs.Values) {
						if s, ok := stringLit(vs.Values[i]); ok {
							consts[name.Name] = s
						}
					}
				}
			}
		}
	}
	harness := map[string]string{
		"DaemonPackage":    qrdbdharness.DaemonPackage,
		"ClientPackage":    qrdbdharness.ClientPackage,
		"DefaultBuildTags": qrdbdharness.DefaultBuildTags,
	}
	resolve := func(e ast.Expr) (string, bool) {
		switch x := e.(type) {
		case *ast.SelectorExpr:
			if id, ok := x.X.(*ast.Ident); ok && id.Name == "qrdbdharness" {
				v, ok := harness[x.Sel.Name]
				return v, ok
			}
		case *ast.Ident:
			v, ok := consts[x.Name]
			return v, ok
		case *ast.BasicLit:
			return stringLit(x)
		}
		return "", false
	}
	var builds []warmBuild
	var unresolved []string
	for _, f := range files {
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || !isHarnessCall(call, "BuildBinary") || len(call.Args) == 0 {
				return true
			}
			at := fset.Position(call.Pos()).String()
			pkg, ok := resolve(call.Args[0])
			if !ok {
				unresolved = append(unresolved, at+": the package argument is not a constant")
				return true
			}
			b := warmBuild{pkg: pkg, tags: qrdbdharness.DefaultBuildTags}
			for _, opt := range call.Args[1:] {
				oc, ok := opt.(*ast.CallExpr)
				if !ok || !isHarnessCall(oc, "WithBuildTags") || len(oc.Args) != 1 {
					continue
				}
				tags, ok := constConcat(oc.Args[0], resolve)
				if !ok {
					unresolved = append(unresolved, at+": the WithBuildTags argument is not a constant")
					return true
				}
				b.tags = tags
			}
			if !slices.Contains(builds, b) {
				builds = append(builds, b)
			}
			return true
		})
	}
	return builds, unresolved, nil
}

// isHarnessCall reports whether call is qrdbdharness.<name>(...).
func isHarnessCall(call *ast.CallExpr, name string) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	return ok && id.Name == "qrdbdharness"
}

// constConcat evaluates a constant string expression: operands resolve
// alone, joined by +.
func constConcat(e ast.Expr, resolve func(ast.Expr) (string, bool)) (string, bool) {
	if bin, ok := e.(*ast.BinaryExpr); ok && bin.Op == token.ADD {
		l, ok := constConcat(bin.X, resolve)
		if !ok {
			return "", false
		}
		r, ok := constConcat(bin.Y, resolve)
		return l + r, ok
	}
	if p, ok := e.(*ast.ParenExpr); ok {
		return constConcat(p.X, resolve)
	}
	return resolve(e)
}

// stringLit returns the value of a string literal.
func stringLit(e ast.Expr) (string, bool) {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(lit.Value)
	return s, err == nil
}

func TestIntegrationImageWarmsEveryHarnessBuild(t *testing.T) {
	root := repoRoot(t)
	required, unresolved, err := harnessBuilds(filepath.Join(root, integrationSuiteDir))
	if err != nil {
		t.Fatalf("scan %s: %v", integrationSuiteDir, err)
	}
	for _, u := range unresolved {
		t.Errorf("%s: this gate cannot tell what it builds; pass constants so the image can warm it", u)
	}
	daemon := warmBuild{pkg: qrdbdharness.DaemonPackage, tags: qrdbdharness.DefaultBuildTags}
	if !slices.Contains(required, daemon) {
		t.Fatalf("found no BuildBinary(%s) under the default tags in %s; the scan is broken (found %v)",
			daemon.pkg, integrationSuiteDir, required)
	}
	data, err := os.ReadFile(filepath.Join(root, ciImageDockerfile))
	if err != nil {
		t.Fatalf("read %s: %v", ciImageDockerfile, err)
	}
	for _, d := range integrationWarmDefects(string(data), required) {
		t.Errorf("%s: %s", ciImageDockerfile, d)
	}
}

func TestIntegrationWarmDefectsFixtures(t *testing.T) {
	required := []warmBuild{
		{pkg: "./cmd/qrdbd", tags: "a b"},
		{pkg: "./cmd/qrdbd", tags: "a b c"},
		{pkg: "./cmd/qrdb", tags: "a b"},
	}
	const head = "FROM golang AS base\nFROM base AS integration\nARG IT_TAGS\n"
	const vetOnly = head + "RUN set -eu; \\\n    go vet -tags \"${IT_TAGS}\" ./test/integration; \\\n    chmod -R a+rwX /gocache\n"
	const warm = head + "RUN set -eu; \\\n" +
		"    go vet -tags \"${IT_TAGS}\" ./test/integration; \\\n" +
		"    go test -c -tags \"${IT_TAGS}\" -o /tmp/w/it.test ./test/integration; \\\n" +
		"    go build -buildvcs=false -tags \"a b\" -o /tmp/w/qrdbd ./cmd/qrdbd; \\\n" +
		"    go build -buildvcs=false -tags \"a b c\" -o /tmp/w/qrdbd-c ./cmd/qrdbd; \\\n" +
		"    go build -buildvcs=false -tags \"a b\" -o /tmp/w/qrdb ./cmd/qrdb; \\\n" +
		"    chmod -R a+rwX /gocache\n"
	cases := []struct {
		name string
		src  string
		want int
	}{
		{name: "no integration stage", src: "FROM golang AS base\nRUN true\n", want: 1},
		{name: "vet only (before #2314)", src: vetOnly, want: 1 + len(required)},
		{name: "every build warmed", src: warm, want: 0},
		{name: "a tag set missing", src: strings.Replace(warm, `"a b c"`, `"a b d"`, 1), want: 1},
		{name: "builds in a sibling stage", src: strings.Replace(warm, "AS integration", "AS toolchain", 1) + "FROM base AS integration\nRUN true\n", want: 1 + len(required)},
		{name: "test binary under other tags", src: strings.Replace(warm, `go test -c -tags "${IT_TAGS}"`, `go test -c -tags "x"`, 1), want: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := integrationWarmDefects(tc.src, required); len(got) != tc.want {
				t.Errorf("defects = %q, want %d", got, tc.want)
			}
		})
	}

	// A package named by import path is a pinned release's, built in
	// releasedBuildStage and nowhere else.
	release := []warmBuild{{pkg: "example.com/mod/cmd/d", tags: "a b"}}
	const releaseBuild = "    go build -buildvcs=false -tags \"a b\" -o /tmp/w/d example.com/mod/cmd/d; \\\n"
	const depsHead = "FROM golang AS base\nFROM base AS integration-deps\nRUN set -eu; \\\n"
	const suite = "    true\nFROM integration-deps AS integration\nRUN go test -c -tags \"${IT_TAGS}\" -o /tmp/w/it.test ./test/integration; \\\n"
	for _, tc := range []struct {
		name string
		src  string
		want int
	}{
		{name: "release built in the dependency stage", src: depsHead + releaseBuild + suite + "    true\n", want: 0},
		{name: "release not built", src: depsHead + suite + "    true\n", want: 1},
		{name: "release built in the integration stage", src: depsHead + suite + releaseBuild + "    true\n", want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := integrationWarmDefects(tc.src, release); len(got) != tc.want {
				t.Errorf("defects = %q, want %d", got, tc.want)
			}
		})
	}

	// ${IT_HARNESS_TAGS} stands for qrdbdharness.DefaultBuildTags.
	harness := []warmBuild{
		{pkg: "./cmd/qrdbd", tags: qrdbdharness.DefaultBuildTags},
		{pkg: "./cmd/qrdbd", tags: qrdbdharness.DefaultBuildTags + " qrdb_etcd"},
	}
	const viaVar = head + "RUN set -eu; \\\n" +
		"    go test -c -tags \"${IT_TAGS}\" -o \"$out/it.test\" ./test/integration; \\\n" +
		"    go build -buildvcs=false -tags \"${IT_HARNESS_TAGS}\" -o \"$out/qrdbd\" ./cmd/qrdbd; \\\n" +
		"    go build -buildvcs=false -tags \"${IT_HARNESS_TAGS} qrdb_etcd\" -o \"$out/qrdbd-etcd\" ./cmd/qrdbd; \\\n" +
		"    chmod -R a+rwX /gocache\n"
	for _, tc := range []struct {
		name string
		src  string
		want int
	}{
		{name: "harness tags by variable", src: viaVar, want: 0},
		{name: "extra tag missing", src: strings.Replace(viaVar, " qrdb_etcd\"", "\"", 1), want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := integrationWarmDefects(tc.src, harness); len(got) != tc.want {
				t.Errorf("defects = %q, want %d", got, tc.want)
			}
		})
	}
}

func TestHarnessBuildsResolvesCalls(t *testing.T) {
	dir := t.TempDir()
	src := `package x

import "github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"

const peer = "./internal/peer"

func f(v string) {
	qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage)
	qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage, qrdbdharness.WithReleaseVersion(v))
	qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage,
		qrdbdharness.WithBuildTags(qrdbdharness.DefaultBuildTags+" extra"),
		qrdbdharness.WithBinaryName("d2"))
	qrdbdharness.BuildBinary(qrdbdharness.ClientPackage)
	qrdbdharness.BuildBinary(peer)
	qrdbdharness.BuildBinary(v)
}
`
	if err := os.WriteFile(filepath.Join(dir, "x_test.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	got, unresolved, err := harnessBuilds(dir)
	if err != nil {
		t.Fatal(err)
	}
	def := qrdbdharness.DefaultBuildTags
	want := []warmBuild{
		{pkg: qrdbdharness.DaemonPackage, tags: def},
		{pkg: qrdbdharness.DaemonPackage, tags: def + " extra"},
		{pkg: qrdbdharness.ClientPackage, tags: def},
		{pkg: "./internal/peer", tags: def},
	}
	if !slices.Equal(got, want) {
		t.Errorf("builds = %v, want %v", got, want)
	}
	if len(unresolved) != 1 {
		t.Errorf("unresolved = %q, want the one BuildBinary(v)", unresolved)
	}
}
