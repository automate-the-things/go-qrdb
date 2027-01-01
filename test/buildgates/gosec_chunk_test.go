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

package buildgates

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// goPackagesChunkLimit is the longest pattern list golang.org/x/tools
// go/packages hands one `go list` call (defaultDriver, splitIntoChunks:
// 32767 - 16384 characters, each pattern counted with one separator).
// gosec v2.30 passes every package as the absolute paths of its .go files,
// so a directory whose paths sum past the limit is loaded as several partial
// packages and gosec reports helpers in the other chunk as undefined
// (DS-11259: pkg/service, `undefined: mockWatcher`).
const goPackagesChunkLimit = 32767 - 16384

// gosecChunkBudget leaves room under goPackagesChunkLimit for files added
// later and for a checkout path longer than CI's /src.
const gosecChunkBudget = 15000

// gosecChunkSkipDirs are never handed to gosec as packages.
var gosecChunkSkipDirs = map[string]bool{
	"testdata":     true,
	"vendor":       true,
	"node_modules": true,
	".git":         true,
}

// gosecChunkProblems walks root and names every directory whose .go files,
// as "/src/<relpath>" plus one separator each, sum past budget.
func gosecChunkProblems(root string, budget int) ([]string, error) {
	totals := map[string]int{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && gosecChunkSkipDirs[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		totals[filepath.ToSlash(filepath.Dir(rel))] += len("/src/"+rel) + 1
		return nil
	})
	if err != nil {
		return nil, err
	}
	var problems []string
	for dir, total := range totals {
		if total > budget {
			problems = append(problems, fmt.Sprintf(
				"%s: its .go file paths (/src/%s/<file>.go) sum to %d characters, over the %d budget; "+
					"go/packages splits a gosec pattern list past %d characters into separate go list calls "+
					"and gosec then loads the package in parts: merge test files or shorten file names",
				dir, dir, total, budget, goPackagesChunkLimit))
		}
	}
	return problems, nil
}

// TestGosecPackagesFitOneGoPackagesChunk keeps every package of the module
// and the sdk/go modules loadable by gosec in one go list call.
func TestGosecPackagesFitOneGoPackagesChunk(t *testing.T) {
	root := repoRoot(t)
	if _, err := os.Stat(filepath.Join(root, "sdk", "go")); err != nil {
		t.Fatalf("sdk/go not found under %s: %v", root, err)
	}
	problems, err := gosecChunkProblems(root, gosecChunkBudget)
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	for _, p := range problems {
		t.Error(p)
	}
}

func TestGosecChunkProblems_CanFail(t *testing.T) {
	root := t.TempDir()
	big := filepath.Join(root, "pkg", "big")
	small := filepath.Join(root, "pkg", "small")
	skipped := filepath.Join(root, "pkg", "big", "testdata")
	for _, d := range []string{big, small, skipped} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	name := strings.Repeat("x", 80)
	for i := 0; i < 10; i++ {
		for _, d := range []string{big, skipped} {
			if err := os.WriteFile(filepath.Join(d, fmt.Sprintf("%s%d_test.go", name, i)), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.WriteFile(filepath.Join(small, "a.go"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	problems, err := gosecChunkProblems(root, 500)
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.HasPrefix(problems[0], "pkg/big: ") {
		t.Fatalf("problems = %q, want one for pkg/big", problems)
	}
	if !strings.Contains(problems[0], fmt.Sprint(goPackagesChunkLimit)) {
		t.Fatalf("problem %q does not name the go/packages limit", problems[0])
	}
}
