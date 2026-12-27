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

package formatgolden

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// listingDoc lists every public surface with its version and guard.
const listingDoc = "docs/release/compatibility.md"

var fixtureName = regexp.MustCompile(`^[a-z0-9-]+\.v[0-9]+\.[a-z]+$`)

// repoRoot walks up from the test's directory to the root module's go.mod.
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			if _, err := os.Stat(filepath.Join(dir, listingDoc)); err == nil {
				return dir
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no ancestor holds go.mod and %s", listingDoc)
		}
		dir = parent
	}
}

// fixturesUnder returns the name of every golden fixture in a testdata
// directory below root.
func fixturesUnder(t *testing.T, root string) []string {
	t.Helper()
	var names []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || filepath.Base(filepath.Dir(path)) != "testdata" {
			return nil
		}
		if fixtureName.MatchString(d.Name()) {
			names = append(names, d.Name())
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return names
}

// TestVersionedSurfaceListing_NamesEveryFixture fails when a versioned
// format has a golden fixture but no line in the versioned-surfaces listing.
func TestVersionedSurfaceListing_NamesEveryFixture(t *testing.T) {
	root := repoRoot(t)
	doc, err := os.ReadFile(filepath.Join(root, listingDoc))
	if err != nil {
		t.Fatal(err)
	}
	names := fixturesUnder(t, filepath.Join(root, "pkg"))
	if len(names) == 0 {
		t.Fatal("no golden fixtures found under pkg/")
	}
	for _, n := range names {
		if !strings.Contains(string(doc), "`"+n+"`") {
			t.Errorf("golden fixture %s is not listed in %s under Versioned surfaces", n, listingDoc)
		}
	}
}
