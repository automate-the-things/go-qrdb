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

//go:build etcdconformance

// Package storage runs the storage tests the Kubernetes API server exports,
// k8s.io/apiserver/pkg/storage/testing, against go-qrdb's etcd listener, with
// each supported minor's own etcd3 store.
package storage

import (
	"encoding/json"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const upstreamHelpers = "k8s.io/apiserver/pkg/storage/testing"

// TestStorageHelpers_EveryUpstreamHelperIsRun fails when a minor's API server
// exports a storage helper this package does not call when built for that
// minor, so a helper upstream adds cannot be missed.
func TestStorageHelpers_EveryUpstreamHelperIsRun(t *testing.T) {
	data, err := os.ReadFile("../versions.json")
	if err != nil {
		t.Fatal(err)
	}
	var versions struct {
		Minors []struct {
			Minor string `json:"minor"`
		} `json:"minors"`
	}
	if err := json.Unmarshal(data, &versions); err != nil || len(versions.Minors) == 0 {
		t.Fatalf("the versions file names %d minors (%v)", len(versions.Minors), err)
	}
	for _, v := range versions.Minors {
		t.Run(v.Minor, func(t *testing.T) {
			t.Parallel()
			exported, called := upstream(t, v.Minor), calls(t, v.Minor)
			if len(exported) == 0 {
				t.Fatalf("found no exported helper in %s", upstreamHelpers)
			}
			for _, name := range slices.Sorted(maps.Keys(exported)) {
				if !called[name] {
					t.Errorf("%s.%s is not run for Kubernetes %s", upstreamHelpers, name, v.Minor)
				}
			}
		})
	}
}

// TestReached_CountsOnlyWhatTheTestRuns holds the count to the lists
// TestStorageHelpers runs: a helper called only from another list is not run.
func TestReached_CountsOnlyWhatTheTestRuns(t *testing.T) {
	src := `package storage
import st "` + upstreamHelpers + `"
var run = append(list, func() { st.RunListed() })
var list = []func(){func() { nested() }}
func nested() { st.RunNested() }
var forgotten = []func(){func() { st.RunForgotten() }}
func TestStorageHelpers() { for _, h := range run { h() } }
`
	f, err := parser.ParseFile(token.NewFileSet(), "src.go", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := slices.Sorted(maps.Keys(reached([]*ast.File{f}))), []string{"RunListed", "RunNested"}; !slices.Equal(got, want) {
		t.Errorf("reached = %v, want %v", got, want)
	}
}

// upstream is every exported Run function of the helper package the minor's
// modfile pins, but for its RunBenchmark functions: they measure, and assert
// nothing about the server.
func upstream(t *testing.T, minor string) map[string]bool {
	t.Helper()
	const module = "k8s.io/apiserver"
	cmd := exec.Command("go", "mod", "download", "-modfile=k8s/"+minor+".mod", "-json", module)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	var mod struct{ Dir string }
	if err == nil {
		err = json.Unmarshal(out, &mod)
	}
	if err != nil || mod.Dir == "" {
		t.Fatalf("locate %s: %v\n%s", module, err, out)
	}
	names := map[string]bool{}
	for _, f := range parse(t, filepath.Join(mod.Dir, strings.TrimPrefix(upstreamHelpers, module)), func(name string) bool { return !strings.HasSuffix(name, "_test.go") }) {
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Run") && !strings.HasPrefix(fn.Name.Name, "RunBenchmark") {
				names[fn.Name.Name] = true
			}
		}
	}
	return names
}

// calls is every function of the helper package TestStorageHelpers calls when
// built for minor against the cluster.
func calls(t *testing.T, minor string) map[string]bool {
	t.Helper()
	ctx := build.Default
	ctx.BuildTags = []string{"etcdconformance", "etcdconformance_cluster", "k8s_" + strings.ReplaceAll(minor, ".", "_")}
	return reached(parse(t, ".", func(name string) bool {
		match, err := ctx.MatchFile(".", name)
		if err != nil {
			t.Fatal(err)
		}
		return match
	}))
}

// reached is every function of the helper package that TestStorageHelpers
// calls, itself or through the declarations of files it names. A call in a
// list the test does not run is not counted.
func reached(files []*ast.File) map[string]bool {
	type decl struct {
		node  ast.Node
		alias string
	}
	decls := map[string][]decl{}
	for _, f := range files {
		alias := ""
		for _, imp := range f.Imports {
			if path, _ := strconv.Unquote(imp.Path.Value); path == upstreamHelpers && imp.Name != nil {
				alias = imp.Name.Name
			}
		}
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				decls[d.Name.Name] = append(decls[d.Name.Name], decl{d, alias})
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					if v, ok := spec.(*ast.ValueSpec); ok {
						for _, name := range v.Names {
							decls[name.Name] = append(decls[name.Name], decl{v, alias})
						}
					}
				}
			}
		}
	}
	names := map[string]bool{}
	for todo := []string{"TestStorageHelpers"}; len(todo) > 0; {
		found := decls[todo[0]]
		delete(decls, todo[0])
		todo = todo[1:]
		for _, d := range found {
			ast.Inspect(d.node, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.Ident:
					todo = append(todo, n.Name)
				case *ast.CallExpr:
					if sel, ok := n.Fun.(*ast.SelectorExpr); ok {
						if pkg, ok := sel.X.(*ast.Ident); ok && d.alias != "" && pkg.Name == d.alias {
							names[sel.Sel.Name] = true
						}
					}
				}
				return true
			})
		}
	}
	return names
}

func parse(t *testing.T, dir string, keep func(name string) bool) []*ast.File {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	var files []*ast.File
	for _, p := range paths {
		if !keep(filepath.Base(p)) {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), p, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	return files
}
