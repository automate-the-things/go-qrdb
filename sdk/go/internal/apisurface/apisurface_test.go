// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package apisurface guards the exported API of the sdk/go module (SPEC row
// public-surface-stability): every exported identifier of every importable
// package under sdk/go is written, with its signature, to a checked-in golden
// file, and the test fails when the loaded API differs from it.
package apisurface

import (
	"fmt"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"golang.org/x/tools/go/packages"
)

// goldenFile is the checked-in description of the sdk/go exported API.
const goldenFile = "testdata/exported_api.golden"

// updateEnv, set to 1, rewrites the golden files instead of comparing.
const updateEnv = "QRDB_UPDATE_GOLDEN"

// regenerateHint tells a developer how to accept an intended change.
const regenerateHint = "if the change is intended, regenerate the golden file with `make update-public-surface` " +
	"(or `cd sdk/go && QRDB_UPDATE_GOLDEN=1 go test ./internal/apisurface/`) and commit it; " +
	"from the v1 freeze a removed or changed identifier also needs a major version (docs/SPEC.md public-surface-stability)"

// surfaceTags are the build tags the surface is read under: every tag that
// gates a non-test file of an importable sdk/go package, so the golden file
// is the full API whatever tags the test binary itself was built with.
const surfaceTags = "qrdb_sql,qrdb_vector"

// TestExportedAPI_MatchesGolden fails when an exported identifier of sdk/go is
// removed, changed or added without the golden file being regenerated. An
// additive change also fails: the stricter of the two options, so every change
// to the public API is a reviewed diff of the golden file.
func TestExportedAPI_MatchesGolden(t *testing.T) {
	got := loadSurface(t)

	if os.Getenv(updateEnv) == "1" {
		writeGolden(t, got)
		return
	}

	raw, err := os.ReadFile(goldenFile)
	if err != nil {
		t.Fatalf("read %s: %v; %s", goldenFile, err, regenerateHint)
	}
	want := parseGolden(t, string(raw))

	var removed, changed, added []string
	for key, w := range want {
		g, ok := got[key]
		switch {
		case !ok:
			removed = append(removed, fmt.Sprintf("REMOVED %s\n\twas: %s", key, w))
		case g != w:
			changed = append(changed, fmt.Sprintf("CHANGED %s\n\twas: %s\n\tnow: %s", key, w, g))
		}
	}
	for key, g := range got {
		if _, ok := want[key]; !ok {
			added = append(added, fmt.Sprintf("ADDED %s\n\tnow: %s", key, g))
		}
	}
	sort.Strings(removed)
	sort.Strings(changed)
	sort.Strings(added)

	if len(removed)+len(changed) > 0 {
		t.Errorf("sdk/go exported API: %d identifier(s) removed or incompatibly changed against %s:\n%s\n%s",
			len(removed)+len(changed), goldenFile, strings.Join(append(removed, changed...), "\n"), regenerateHint)
	}
	if len(added) > 0 {
		t.Errorf("sdk/go exported API: %d identifier(s) added that %s does not list:\n%s\n%s",
			len(added), goldenFile, strings.Join(added, "\n"), regenerateHint)
	}
}

// TestExportedAPI_DetectsChange proves the comparison is not vacuous: the
// loaded surface is large, and it names identifiers the SDK is known to export.
func TestExportedAPI_DetectsChange(t *testing.T) {
	got := loadSurface(t)
	if len(got) < 500 {
		t.Fatalf("loaded only %d exported identifiers from sdk/go; the loader likely regressed", len(got))
	}
	for _, key := range []string{
		"github.com/jeremyhahn/go-qrdb/sdk/go/driver",
	} {
		found := false
		for k := range got {
			if strings.HasPrefix(k, key+".") {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("no exported identifier of %s was loaded; the build tags %q no longer reach it", key, surfaceTags)
		}
	}
}

// loadSurface type-checks every importable package of the sdk/go module and
// returns its exported API as key -> declaration.
func loadSurface(t *testing.T) map[string]string {
	t.Helper()
	surfaceOnce.Do(func() { surfaceCache, surfaceErr = readSurface() })
	if surfaceErr != nil {
		t.Fatal(surfaceErr)
	}
	return surfaceCache
}

// The load type-checks the whole module, so both tests share one result.
var (
	surfaceOnce  sync.Once
	surfaceCache map[string]string
	surfaceErr   error
)

func readSurface() (map[string]string, error) {
	moduleRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		return nil, fmt.Errorf("module root: %w", err)
	}
	cfg := &packages.Config{
		Mode:       packages.NeedName | packages.NeedTypes | packages.NeedFiles,
		Dir:        moduleRoot,
		BuildFlags: []string{"-tags=" + surfaceTags},
		Env:        append(os.Environ(), "GOWORK=off"),
	}
	pkgs, err := packages.Load(cfg, "./...")
	if err != nil {
		return nil, fmt.Errorf("load sdk/go packages: %w", err)
	}
	surface := map[string]string{}
	for _, p := range pkgs {
		if len(p.Errors) > 0 {
			return nil, fmt.Errorf("load %s: %v", p.PkgPath, p.Errors)
		}
		// go list reads the sources in a child process; stat them here so
		// go test's result cache is invalidated when one of them changes.
		for _, f := range p.GoFiles {
			if _, err := os.Stat(f); err != nil {
				return nil, fmt.Errorf("stat %s: %w", f, err)
			}
		}
		if p.Name == "main" || isInternal(p.PkgPath) || p.Types == nil || len(p.GoFiles) == 0 {
			continue
		}
		describePackage(p.Types, surface)
	}
	return surface, nil
}

func isInternal(path string) bool {
	return strings.HasSuffix(path, "/internal") || strings.Contains(path, "/internal/")
}

// qualifier prints every package by its full import path, so the output does
// not depend on import aliases.
func qualifier(p *types.Package) string { return p.Path() }

func typeString(t types.Type) string { return types.TypeString(t, qualifier) }

// describePackage adds one entry per exported package-level identifier, and
// one per exported field and method reachable from an exported type.
func describePackage(pkg *types.Package, out map[string]string) {
	scope := pkg.Scope()
	for _, name := range scope.Names() {
		obj := scope.Lookup(name)
		if !obj.Exported() {
			continue
		}
		key := pkg.Path() + "." + name
		switch o := obj.(type) {
		case *types.Const:
			out[key] = "const " + typeString(o.Type()) + " = " + o.Val().ExactString()
		case *types.Var:
			out[key] = "var " + typeString(o.Type())
		case *types.Func:
			out[key] = "func" + strings.TrimPrefix(typeString(o.Type()), "func")
		case *types.TypeName:
			describeType(key, o, out)
		}
	}
}

// describeType writes the type's declaration, then its exported fields,
// interface methods and method set (value and pointer receivers).
func describeType(key string, tn *types.TypeName, out map[string]string) {
	typ := tn.Type()
	if tn.IsAlias() {
		out[key] = "type = " + typeString(types.Unalias(typ))
	} else {
		named, _ := typ.(*types.Named)
		decl := "type"
		if named != nil && named.TypeParams().Len() > 0 {
			decl += " " + typeParamsString(named.TypeParams())
		}
		out[key] = decl + " " + kindString(typ.Underlying())
	}

	target := types.Unalias(typ)
	switch u := target.Underlying().(type) {
	case *types.Struct:
		for i := 0; i < u.NumFields(); i++ {
			f := u.Field(i)
			if !f.Exported() {
				continue
			}
			prefix := "field "
			if f.Embedded() {
				prefix = "embedded "
			}
			tag := ""
			if u.Tag(i) != "" {
				tag = " `" + u.Tag(i) + "`"
			}
			out[key+"."+f.Name()] = prefix + typeString(f.Type()) + tag
		}
	case *types.Interface:
		for i := 0; i < u.NumMethods(); i++ {
			m := u.Method(i)
			if m.Exported() {
				out[key+"."+m.Name()] = "method" + strings.TrimPrefix(typeString(m.Type()), "func")
			}
		}
		if !isBasicInterface(u) {
			out[key+".<constraint>"] = "constraint " + typeString(u)
		}
		return
	}

	// The method set of *T includes the methods of T; record which receiver
	// each method needs, since moving a method to a pointer receiver breaks
	// callers holding a value.
	valueSet := types.NewMethodSet(target)
	ptrSet := types.NewMethodSet(types.NewPointer(target))
	for i := 0; i < ptrSet.Len(); i++ {
		sel := ptrSet.At(i)
		m := sel.Obj()
		if !m.Exported() {
			continue
		}
		recv := "(*T)"
		if valueSet.Lookup(m.Pkg(), m.Name()) != nil {
			recv = "(T)"
		}
		out[key+"."+m.Name()] = "method " + recv + strings.TrimPrefix(typeString(m.Type()), "func")
	}
}

// kindString describes an underlying type: structs and interfaces by kind
// only, since their members are listed one per line; anything else in full.
func kindString(u types.Type) string {
	switch u.(type) {
	case *types.Struct:
		return "struct"
	case *types.Interface:
		return "interface"
	default:
		return typeString(u)
	}
}

// isBasicInterface reports whether an interface is a plain method set, with no
// type-set terms (a constraint's terms are part of its API).
func isBasicInterface(u *types.Interface) bool {
	return u.IsMethodSet()
}

func typeParamsString(tps *types.TypeParamList) string {
	parts := make([]string, tps.Len())
	for i := 0; i < tps.Len(); i++ {
		tp := tps.At(i)
		parts[i] = tp.Obj().Name() + " " + typeString(tp.Constraint())
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// The golden file holds one identifier per line: the key, a tab, and the
// declaration, sorted by key. Lines starting with # are comments.
const goldenHeader = "# sdk/go exported API (SPEC row public-surface-stability).\n" +
	"# Generated by sdk/go/internal/apisurface; regenerate with `make update-public-surface`.\n" +
	"# Read under build tags " + surfaceTags + ". One identifier per line: key<TAB>declaration.\n"

func writeGolden(t *testing.T, surface map[string]string) {
	t.Helper()
	keys := make([]string, 0, len(surface))
	for k := range surface {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(goldenHeader)
	for _, k := range keys {
		b.WriteString(k + "\t" + surface[k] + "\n")
	}
	if err := os.MkdirAll(filepath.Dir(goldenFile), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(goldenFile, []byte(b.String()), 0o600); err != nil {
		t.Fatalf("write %s: %v", goldenFile, err)
	}
	t.Logf("wrote %s (%d identifiers)", goldenFile, len(keys))
}

func parseGolden(t *testing.T, raw string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for n, line := range strings.Split(raw, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, decl, ok := strings.Cut(line, "\t")
		if !ok {
			t.Fatalf("%s:%d: no tab between key and declaration: %q; %s", goldenFile, n+1, line, regenerateHint)
		}
		out[key] = decl
	}
	return out
}
