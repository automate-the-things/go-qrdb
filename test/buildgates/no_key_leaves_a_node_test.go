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

package buildgates

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// This gate keeps the barrier key shipping path from returning (row
// barrier-key-provider #2574, slice 3 no-key-leaves-a-node). Every serving
// node makes its own barrier key from the barrier owner's signed init
// statement, so no message between nodes carries a sealed or plain barrier
// key, for any strategy (docs/barrier-seal/architecture.md section 14).
//
// The removed names are the leader's sender of a tenant key, the sealed blob
// export and import that wrapped it for the wire, the database service's key
// distributor and its option, the rebalance key deliverer, and the strategy
// check that decided which barriers shipped a key.
var removedKeyShippingNames = map[string]bool{
	"DistributeTenantKey":   true,
	"ExportSealedBlob":      true,
	"ImportSealedBlob":      true,
	"KeyDistributor":        true,
	"WithKeyDistributor":    true,
	"RebalanceKeyDeliverer": true,
	"ownKeyOnEveryNode":     true,
}

// keyShippingFloorName is a name the tree still declares and uses. Seeing it
// proves the scan reads the code it guards, not an empty or wrong directory.
const keyShippingFloorName = "BarrierKeyProvider"

// skippedScanDirs are trees that hold no project Go code.
var skippedScanDirs = map[string]bool{
	".git":         true,
	"node_modules": true,
	"vendor":       true,
	"testdata":     true,
}

// removedKeyShippingIdents returns "file:line name" for every identifier in
// file that names a removed key shipping symbol, and whether the floor name
// appears in it.
func removedKeyShippingIdents(fset *token.FileSet, file *ast.File) (found []string, floor bool) {
	ast.Inspect(file, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok {
			return true
		}
		if id.Name == keyShippingFloorName {
			floor = true
		}
		if removedKeyShippingNames[id.Name] {
			pos := fset.Position(id.Pos())
			found = append(found, pos.String()+" "+id.Name)
		}
		return true
	})
	return found, floor
}

// TestNoKeyLeavesANode_RemovedNamesAreGone fails when any Go file in the
// tree, tests and the sdk/go module included, declares or uses a removed key
// shipping name.
func TestNoKeyLeavesANode_RemovedNamesAreGone(t *testing.T) {
	root := repoRoot(t)
	fset := token.NewFileSet()
	var found []string
	floor := false
	files := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && skippedScanDirs[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		files++
		hits, sawFloor := removedKeyShippingIdents(fset, file)
		found = append(found, hits...)
		floor = floor || sawFloor
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	if !floor {
		t.Fatalf("scanned %d Go files and never saw %s: the scan is not reading the code it guards", files, keyShippingFloorName)
	}
	if len(found) > 0 {
		sort.Strings(found)
		t.Fatalf("a removed barrier key shipping name is back; no message between nodes may carry a barrier key:\n%s", strings.Join(found, "\n"))
	}
}

// TestRemovedKeyShippingIdents_FindsAUse pins the detector itself: a call of
// a removed name is found and the floor name is seen.
func TestRemovedKeyShippingIdents_FindsAUse(t *testing.T) {
	const src = `package p

func f(s sender, p BarrierKeyProvider) {
	_ = s.DistributeTenantKey()
	_ = p
}
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "p.go", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	found, floor := removedKeyShippingIdents(fset, file)
	if !floor {
		t.Error("floor name not seen")
	}
	if len(found) != 1 || !strings.HasSuffix(found[0], " DistributeTenantKey") {
		t.Errorf("found = %v, want one DistributeTenantKey use", found)
	}
}
