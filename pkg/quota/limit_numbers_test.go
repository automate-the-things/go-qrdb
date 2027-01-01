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

package quota

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// checkNWith runs CheckN for n more of r for a tenant that holds current of
// it and is held to quotas.
func checkNWith(t *testing.T, quotas *Quotas, r Resource, current, n int64) error {
	t.Helper()
	svc, err := NewService(&staticProvider{quotas: quotas}, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	svc.RegisterCounter(r, fixedCounter(current))
	return svc.CheckN(context.Background(), "acme", r, n)
}

func TestCheckN_AbsentIsTheDefault(t *testing.T) {
	// databases has a registered default of 5, keys one of unlimited.
	if err := checkNWith(t, &Quotas{}, ResourceDatabases, 4, 1); err != nil {
		t.Errorf("fifth database under the default of 5: %v", err)
	}
	var exceeded *ExceededError
	if err := checkNWith(t, &Quotas{}, ResourceDatabases, 5, 1); !errors.As(err, &exceeded) {
		t.Errorf("sixth database = %v, want *ExceededError", err)
	} else if exceeded.Limit != 5 {
		t.Errorf("limit = %d, want the default of 5", exceeded.Limit)
	}
	if err := checkNWith(t, &Quotas{}, ResourceKeys, 1<<40, 1); err != nil {
		t.Errorf("key under the unlimited default: %v", err)
	}
}

func TestCheckN_ZeroIsNone(t *testing.T) {
	for r, name := range resourceNames {
		if r == ResourceReplicasPerGroup {
			continue // a cap on one request, with no counter
		}
		quotas := &Quotas{}
		*resourceLimits[r](quotas) = new(int64(0))
		var exceeded *ExceededError
		if err := checkNWith(t, quotas, r, 0, 1); !errors.As(err, &exceeded) {
			t.Errorf("first %s under a limit of 0 = %v, want *ExceededError", name, err)
		}
	}
}

func TestCheckN_MinusOneIsUnlimited(t *testing.T) {
	for r, name := range resourceNames {
		quotas := &Quotas{}
		*resourceLimits[r](quotas) = new(int64(-1))
		if err := checkNWith(t, quotas, r, 1<<40, 1); err != nil {
			t.Errorf("%s under a limit of -1: %v", name, err)
		}
	}
}

func TestReserve_ZeroStorageRefusesTheFirstByte(t *testing.T) {
	a := newTestAccountant(t, newFakeUsage())
	var exceeded *ExceededError
	if err := a.Reserve(context.Background(), "acme", 0, 1); !errors.As(err, &exceeded) {
		t.Fatalf("Reserve(1 byte) under a limit of 0 = %v, want *ExceededError", err)
	}
	if got := a.Usage("acme"); got != 0 {
		t.Errorf("usage after the refusal = %d, want 0", got)
	}
}

// ResolveQuotas decides each limit on its own, leaves its arguments alone and
// takes the counters of the tenant.
func TestResolveQuotas_EachLimitOnItsOwn(t *testing.T) {
	own := &Quotas{MaxKeys: new(int64(0)), CurrentKeys: 3}
	defaults := &Quotas{MaxKeys: new(int64(9)), MaxUsers: new(int64(8)), CurrentKeys: 77}
	got := ResolveQuotas(own, defaults)
	for r, want := range map[Resource]int64{
		ResourceKeys:      0,  // the tenant's own
		ResourceUsers:     8,  // the deployment's
		ResourceDatabases: 5,  // the registered default
		ResourceRoles:     -1, // the registered default
	} {
		if limit, err := got.Limit(r); err != nil || limit != want {
			t.Errorf("limit of %v = %d, %v, want %d", r, limit, err, want)
		}
	}
	if got.CurrentKeys != 3 {
		t.Errorf("CurrentKeys = %d, want the tenant's 3", got.CurrentKeys)
	}
	*got.MaxUsers = 1
	if own.MaxUsers != nil || *defaults.MaxUsers != 8 {
		t.Error("the result shares a limit with an argument")
	}
	for _, field := range reflect.VisibleFields(reflect.TypeFor[Quotas]()) {
		if v := reflect.ValueOf(*ResolveQuotas(nil, nil)).FieldByIndex(field.Index); v.Kind() == reflect.Pointer && v.IsNil() {
			t.Errorf("%s of a resolved Quotas is absent", field.Name)
		}
	}
}

// limitReaders are the directories that carry a limit as a value and decide
// nothing by it: the configuration that writes the defaults, and the
// transports with the clients and commands above them.
var limitReaders = []string{
	"pkg/quota", "pkg/config", "pkg/api", "sdk", "cmd/qrdb", "test",
}

// otherQuotas are the files whose limit fields belong to another type.
var otherQuotas = []string{
	// The limits of a namespace, which has no tenant record.
	"pkg/statemachine/vector_statemachine.go",
	// How many rotated log files are kept.
	"pkg/logger/config.go",
}

// A limit is an optional value, so code that decides by one reads it through
// Limit or a resolved Quotas. This walks the production code of the module
// for a selector that names a limit field.
func TestLimits_ReadOnlyThroughTheResolution(t *testing.T) {
	limits := map[string]bool{}
	for _, field := range reflect.VisibleFields(reflect.TypeFor[Quotas]()) {
		if field.Type.Kind() == reflect.Pointer {
			limits[field.Name] = true
		}
	}
	if len(limits) != 17 {
		t.Fatalf("Quotas has %d limits, want 17", len(limits))
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, top := range []string{"pkg", "internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			if d.IsDir() {
				if slices.Contains(limitReaders, rel) {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") || slices.Contains(otherQuotas, rel) {
				return nil
			}
			seen++
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && limits[sel.Sel.Name] {
					t.Errorf("%s:%d reads %s directly; read it with Limit from the resolved quotas",
						rel, fset.Position(sel.Pos()).Line, sel.Sel.Name)
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if seen < 500 {
		t.Errorf("read %d files, want the whole module", seen)
	}
}
