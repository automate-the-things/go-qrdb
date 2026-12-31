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

package sdk

import (
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"testing"
)

// TestRAGStoredKeys_OnlyUnderVectorTag reads the package as a build with and
// without qrdb_vector selects it, whatever tags the test itself has.
func TestRAGStoredKeys_OnlyUnderVectorTag(t *testing.T) {
	names := []string{"RAGDocumentKey", "RAGChunkKeyPrefix", "RAGChunkKey", "RAGChunkNumber", "RAGChunkVectorID"}

	if got := declaredFuncs(t, names, "qrdb_vector"); len(got) != len(names) {
		t.Errorf("with qrdb_vector the package declares %v, want all of %v", got, names)
	}
	if got := declaredFuncs(t, names); len(got) != 0 {
		t.Errorf("without qrdb_vector the package declares %v, want none", got)
	}
}

// declaredFuncs returns which of names the package declares as functions in
// the files a build with the given tags compiles.
func declaredFuncs(t *testing.T, names []string, tags ...string) []string {
	t.Helper()
	bctx := build.Default
	bctx.BuildTags = tags
	pkg, err := bctx.ImportDir(".", 0)
	if err != nil {
		t.Fatalf("read the package: %v", err)
	}
	var found []string
	for _, name := range slices.Concat(pkg.GoFiles, pkg.CgoFiles) {
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(pkg.Dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && slices.Contains(names, fn.Name.Name) {
				found = append(found, fn.Name.Name)
			}
		}
	}
	return found
}
