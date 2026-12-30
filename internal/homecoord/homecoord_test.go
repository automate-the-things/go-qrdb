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

package homecoord

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestCoordinationIsNotPublicAPI pins #2615 review 9 finding 3: the barrier
// coordination and home errors the standalone home needs are no exported
// name of pkg/seal or pkg/tenant, whose public API the row does not extend.
func TestCoordinationIsNotPublicAPI(t *testing.T) {
	banned := map[string][]string{
		"../../pkg/seal":   {"OnSealingUnlessBegun", "SameIncarnation", "SetHomeServices", "HomeServices"},
		"../../pkg/tenant": {"ErrHomeUnavailable", "ErrHomeStoreStale"},
	}
	for dir, names := range banned {
		exported := exportedNames(t, dir)
		for _, name := range names {
			if exported[name] {
				t.Errorf("%s exports %s; it belongs to internal/homecoord", filepath.Base(dir), name)
			}
		}
	}
}

// exportedNames returns the exported package-level functions, variables,
// constants and types of the non-test Go files in dir.
func exportedNames(t *testing.T, dir string) map[string]bool {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	fset := token.NewFileSet()
	names := map[string]bool{}
	for _, entry := range entries {
		n := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(n, ".go") || strings.HasSuffix(n, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, n), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", n, err)
		}
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil && d.Name.IsExported() {
					names[d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch sp := spec.(type) {
					case *ast.ValueSpec:
						for _, id := range sp.Names {
							if id.IsExported() {
								names[id.Name] = true
							}
						}
					case *ast.TypeSpec:
						if sp.Name.IsExported() {
							names[sp.Name.Name] = true
						}
					}
				}
			}
		}
	}
	return names
}

// TestHooksAreSet checks pkg/seal lent its coordination to this package:
// a nil barrier is never the same incarnation and takes no observer, and a
// stale home store still matches seal.ErrTenantNotFound for public callers.
func TestHooksAreSet(t *testing.T) {
	if SameIncarnation(nil, nil) {
		t.Fatal("SameIncarnation(nil, nil) = true")
	}
	if OnSealingUnlessBegun(nil, func(context.Context) error { return nil }) {
		t.Fatal("OnSealingUnlessBegun(nil) registered an observer")
	}
	if !errors.Is(ErrHomeStoreStale, seal.ErrTenantNotFound) {
		t.Fatal("ErrHomeStoreStale does not match seal.ErrTenantNotFound")
	}
	if errors.Is(ErrHomeUnavailable, seal.ErrTenantNotFound) {
		t.Fatal("ErrHomeUnavailable matches seal.ErrTenantNotFound")
	}
	if SetHomeServices(nil, "source"); HomeServices(nil) != nil {
		t.Fatal("HomeServices(nil) returned a source")
	}
	reg := &seal.BarrierRegistry{}
	if got := HomeServices(reg); got != nil {
		t.Fatalf("HomeServices before a set = %v, want nil", got)
	}
	SetHomeServices(reg, "source")
	if got := HomeServices(reg); got != "source" {
		t.Fatalf("HomeServices = %v, want the source set", got)
	}
}
