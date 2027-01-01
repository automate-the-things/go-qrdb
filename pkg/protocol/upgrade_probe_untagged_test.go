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

package protocol

import (
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"testing"
)

// TestUpgradeProbe_NotInProductionBuild is Codex round 30 P1
// (protocol.go:326): the rolling-upgrade matrix's synthetic opcode exists
// only in a qrdb_upgrade_probe build, so the protocol package a production
// binary links declares no OpUpgradeProbe.
func TestUpgradeProbe_NotInProductionBuild(t *testing.T) {
	ctx := build.Default
	ctx.BuildTags = nil
	pkg, err := ctx.ImportDir(".", 0)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range pkg.GoFiles {
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		if obj := file.Scope.Lookup("OpUpgradeProbe"); obj != nil && obj.Kind == ast.Con {
			t.Errorf("%s declares OpUpgradeProbe in an untagged build", name)
		}
	}
}
