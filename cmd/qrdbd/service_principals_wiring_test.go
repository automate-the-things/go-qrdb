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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// TestDaemonServesTheNodesServicePrincipals: the lifecycle node's store
// records on the aggregate audit logger, the replicated trail included. A
// store the daemon built itself would record on the logger it was handed, so
// the daemon builds none.
func TestDaemonServesTheNodesServicePrincipals(t *testing.T) {
	builders := map[string]bool{
		"lifecycle.BuildServicePrincipals": true,
		"serviceprincipal.NewStore":        true,
		"serviceprincipal.NewRoutingStore": true,
		"serviceprincipal.WithAudit":       true,
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	served := false
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if pkg, ok := sel.X.(*ast.Ident); ok {
				if builders[pkg.Name+"."+sel.Sel.Name] {
					t.Errorf("%s: %s.%s builds a second store; use the node's ServicePrincipals", fset.Position(sel.Pos()), pkg.Name, sel.Sel.Name)
				}
				served = served || pkg.Name == "svcNode" && sel.Sel.Name == "ServicePrincipals"
			}
			return true
		})
	}
	if !served {
		t.Error("the daemon does not take the lifecycle node's ServicePrincipals")
	}
}
