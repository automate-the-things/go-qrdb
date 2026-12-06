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
