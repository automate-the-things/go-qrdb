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

package main

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	repoMod     = `"Module": {"Path": "github.com/jeremyhahn/go-qrdb", "Main": true}`
	depMod      = `"Module": {"Path": "example.com/dep", "Version": "v1.0.0"}`
	replacedMod = `"Module": {"Path": "github.com/jeremyhahn/go-qrdb/sdk/go", "Version": "v0.0.0", "Replace": {"Path": "./sdk/go"}}`
	versionRepl = `"Module": {"Path": "example.com/fork", "Version": "v1.0.0", "Replace": {"Path": "example.com/fork2", "Version": "v1.0.1"}}`
)

// listing joins go list -json objects into one stream.
func listing(objs ...string) string { return strings.Join(objs, "\n") + "\n" }

func TestDependencyImports(t *testing.T) {
	tests := []struct {
		name    string
		listing string
		want    []string
		wantErr string
	}{
		{
			name: "a repository package's external imports are kept",
			listing: listing(
				`{"ImportPath": "fmt", "Standard": true}`,
				`{"ImportPath": "example.com/dep/b", `+depMod+`, "Deps": ["fmt"]}`,
				`{"ImportPath": "example.com/dep/a", `+depMod+`, "Imports": ["fmt"], "Deps": ["fmt"]}`,
				`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["example.com/dep/b", "example.com/dep/a", "fmt"], "Deps": ["example.com/dep/a", "example.com/dep/b", "fmt"]}`,
				`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdb", `+repoMod+`, "Imports": ["example.com/dep/a"], "Deps": ["example.com/dep/a", "fmt"]}`,
			),
			want: []string{"example.com/dep/a", "example.com/dep/b", "fmt"},
		},
		{
			name: "an external package that depends on a repository package is left out",
			listing: listing(
				`{"ImportPath": "example.com/dep/a", `+depMod+`}`,
				`{"ImportPath": "example.com/hook", "Module": {"Path": "example.com/hook", "Version": "v0.1.0"}, "Imports": ["github.com/jeremyhahn/go-qrdb/pkg/x"], "Deps": ["github.com/jeremyhahn/go-qrdb/pkg/x"]}`,
				`{"ImportPath": "github.com/jeremyhahn/go-qrdb/pkg/x", `+repoMod+`}`,
				`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["example.com/dep/a", "example.com/hook", "github.com/jeremyhahn/go-qrdb/pkg/x"]}`,
			),
			want: []string{"example.com/dep/a"},
		},
		{
			name: "standard-library internal and vendored imports, unlisted imports and test variants are left out",
			listing: listing(
				`{"ImportPath": "fmt", "Standard": true}`,
				`{"ImportPath": "internal/abi", "Standard": true}`,
				`{"ImportPath": "net/http/internal/testcert", "Standard": true}`,
				`{"ImportPath": "vendor/golang.org/x/net/http2/hpack", "Standard": true}`,
				`{"ImportPath": "fmt [github.com/jeremyhahn/go-qrdb/cmd/qrdbd.test]", "Standard": true}`,
				`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["C", "fmt", "internal/abi", "net/http/internal/testcert", "vendor/golang.org/x/net/http2/hpack", "fmt [github.com/jeremyhahn/go-qrdb/cmd/qrdbd.test]"]}`,
			),
			want: []string{"fmt"},
		},
		{
			name: "a module replaced by a directory counts as the repository",
			listing: listing(
				`{"ImportPath": "example.com/dep/a", `+depMod+`}`,
				`{"ImportPath": "example.com/fork/f", `+versionRepl+`}`,
				`{"ImportPath": "github.com/jeremyhahn/go-qrdb/sdk/go/client", `+replacedMod+`, "Imports": ["example.com/dep/a", "example.com/fork/f"]}`,
				`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["github.com/jeremyhahn/go-qrdb/sdk/go/client"]}`,
			),
			want: []string{"example.com/dep/a", "example.com/fork/f"},
		},
		{
			name: "a package without a module is the repository's",
			listing: listing(
				`{"ImportPath": "example.com/dep/a", `+depMod+`}`,
				`{"ImportPath": "local/cmd", "Imports": ["example.com/dep/a"]}`,
			),
			want: []string{"example.com/dep/a"},
		},
		{
			name: "a listing with no such import is an error",
			listing: listing(
				`{"ImportPath": "internal/abi", "Standard": true}`,
				`{"ImportPath": "example.com/dep/a", `+depMod+`, "Imports": ["internal/abi"]}`,
				`{"ImportPath": "github.com/jeremyhahn/go-qrdb/internal/x", `+repoMod+`, "Deps": ["internal/abi"]}`,
				`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["C", "github.com/jeremyhahn/go-qrdb/internal/x", "internal/abi"]}`,
			),
			wantErr: "names no package outside the repository",
		},
		{
			name:    "an empty listing is an error",
			listing: "",
			wantErr: "names no package outside the repository",
		},
		{
			name:    "a listing that is not JSON is an error",
			listing: `{"ImportPath": `,
			wantErr: "read the go list -json listing",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := dependencyImports(strings.NewReader(tt.listing))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("dependencyImports error = %v, want one containing %q (imports %q)", err, tt.wantErr, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("dependencyImports: %v", err)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("dependencyImports = %q, want %q", got, tt.want)
			}
		})
	}
}

func readDir(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		files[e.Name()] = string(b)
	}
	return files
}

func TestRunWritesThePackage(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "out", "it")
	in := listing(
		`{"ImportPath": "fmt", "Standard": true}`,
		`{"ImportPath": "example.com/dep/a", `+depMod+`}`,
		`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["fmt", "example.com/dep/a"]}`,
	)
	var stdout, stderr bytes.Buffer
	if code := run([]string{dir}, strings.NewReader(in), &stdout, &stderr); code != 0 {
		t.Fatalf("run = %d, stderr %q", code, stderr.String())
	}
	want := map[string]string{
		"deps.go":      "// Code generated by scripts/itdeps. DO NOT EDIT.\n\npackage itdeps\n\nimport (\n\t_ \"example.com/dep/a\"\n\t_ \"fmt\"\n)\n",
		"deps_test.go": "package itdeps\n",
	}
	got := readDir(t, dir)
	if len(got) != len(want) {
		t.Errorf("wrote %d files, want deps.go and deps_test.go", len(got))
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s =\n%s\nwant\n%s", name, got[name], w)
		}
	}
	if wantOut := "itdeps: " + dir + " imports 2 dependency packages\n"; stdout.String() != wantOut {
		t.Errorf("stdout = %q, want %q", stdout.String(), wantOut)
	}
}

// An empty argument names no directory: the run is refused and the files of
// the working directory keep their contents.
func TestRunRefusesAnEmptyDirectory(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	want := map[string]string{"deps.go": "package kept\n", "deps_test.go": "package kept_test\n"}
	for name, text := range want {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	in := listing(
		`{"ImportPath": "example.com/dep/a", `+depMod+`}`,
		`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["example.com/dep/a"]}`,
	)
	var stdout, stderr bytes.Buffer
	if code := run([]string{""}, strings.NewReader(in), &stdout, &stderr); code != 1 {
		t.Errorf("run = %d, want 1", code)
	}
	if want := "itdeps: the output directory is empty\n"; stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want nothing on a failure", stdout.String())
	}
	if got := readDir(t, dir); !maps.Equal(got, want) {
		t.Errorf("the working directory holds %q, want %q", got, want)
	}
}

// A ".." element is refused, whatever the element before it is, and the files
// of the working directory keep their contents.
func TestRunRefusesAParentElement(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	want := map[string]string{"deps.go": "package kept\n", "deps_test.go": "package kept_test\n", "marker": "a file\n"}
	for name, text := range want {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	in := listing(
		`{"ImportPath": "example.com/dep/a", `+depMod+`}`,
		`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["example.com/dep/a"]}`,
	)
	for _, arg := range []string{"marker/..", "marker/../out", "absent/..", dir + "/marker/.."} {
		t.Run(arg, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run([]string{arg}, strings.NewReader(in), &stdout, &stderr); code != 1 {
				t.Errorf("run = %d, want 1", code)
			}
			if want := "itdeps: the output directory " + strconv.Quote(arg) + " has a \"..\" element\n"; stderr.String() != want {
				t.Errorf("stderr = %q, want %q", stderr.String(), want)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want nothing on a failure", stdout.String())
			}
			if got := readDir(t, dir); !maps.Equal(got, want) {
				t.Errorf("the working directory holds %q, want %q", got, want)
			}
		})
	}
}

// An output name that is a symlink out of the directory is refused, and the
// file it leads to keeps its contents.
func TestRunRefusesALinkOutOfTheDirectory(t *testing.T) {
	in := listing(
		`{"ImportPath": "example.com/dep/a", `+depMod+`}`,
		`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["example.com/dep/a"]}`,
	)
	for _, name := range []string{"deps.go", "deps_test.go"} {
		for _, target := range []string{"absolute", "relative"} {
			t.Run(name+"/"+target, func(t *testing.T) {
				parent := t.TempDir()
				dir, outside := filepath.Join(parent, "out"), filepath.Join(parent, "outside.go")
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(outside, []byte("package kept\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				link := outside
				if target == "relative" {
					link = filepath.Join("..", "outside.go")
				}
				if err := os.Symlink(link, filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
				var stdout, stderr bytes.Buffer
				if code := run([]string{dir}, strings.NewReader(in), &stdout, &stderr); code != 1 {
					t.Errorf("run = %d, want 1", code)
				}
				if !strings.Contains(stderr.String(), name) {
					t.Errorf("stderr = %q, want it to name %s", stderr.String(), name)
				}
				if stdout.Len() != 0 {
					t.Errorf("stdout = %q, want nothing on a failure", stdout.String())
				}
				got, err := os.ReadFile(outside)
				if err != nil {
					t.Fatal(err)
				}
				if string(got) != "package kept\n" {
					t.Errorf("the file outside holds %q, want it unchanged", got)
				}
			})
		}
	}
}

func TestRunFailures(t *testing.T) {
	good := listing(
		`{"ImportPath": "example.com/dep/a", `+depMod+`}`,
		`{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", `+repoMod+`, "Imports": ["example.com/dep/a"]}`,
	)
	tests := []struct {
		name    string
		args    func(t *testing.T) []string
		listing string
		code    int
		stderr  string
	}{
		{"no argument", func(*testing.T) []string { return nil }, good, 2, "usage:"},
		{"two arguments", func(*testing.T) []string { return []string{"a", "b"} }, good, 2, "usage:"},
		{"no dependency", func(t *testing.T) []string { return []string{t.TempDir()} }, "", 1, "itdeps: the listing names no package"},
		{"directory under a file", func(t *testing.T) []string {
			f := filepath.Join(t.TempDir(), "file")
			if err := os.WriteFile(f, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			return []string{filepath.Join(f, "out")}
		}, good, 1, "itdeps:"},
		{"deps.go is a directory", func(t *testing.T) []string {
			d := t.TempDir()
			if err := os.Mkdir(filepath.Join(d, "deps.go"), 0o750); err != nil {
				t.Fatal(err)
			}
			return []string{d}
		}, good, 1, "itdeps:"},
		{"deps_test.go is a directory", func(t *testing.T) []string {
			d := t.TempDir()
			if err := os.Mkdir(filepath.Join(d, "deps_test.go"), 0o750); err != nil {
				t.Fatal(err)
			}
			return []string{d}
		}, good, 1, "itdeps:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(tt.args(t), strings.NewReader(tt.listing), &stdout, &stderr)
			if code != tt.code {
				t.Errorf("run = %d, want %d", code, tt.code)
			}
			if !strings.HasPrefix(stderr.String(), tt.stderr) {
				t.Errorf("stderr = %q, want it to start %q", stderr.String(), tt.stderr)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want nothing on a failure", stdout.String())
			}
		})
	}
}
