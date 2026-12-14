package server

import (
	"path/filepath"
	"testing"
)

// TestPathUnder pins the containment test the bootstrap-record rewrite of a
// volume move (followRootMoveLocked) and the snapshot relocation rest on: it
// compares cleaned paths by whole components, so a sibling sharing a name
// prefix, a path that climbs out with "..", and a relative path against an
// absolute root are all outside, and the path relative to the root is the
// cleaned one.
func TestPathUnder(t *testing.T) {
	sep := string(filepath.Separator)
	for _, tc := range []struct {
		path, root string
		rel        string
		under      bool
	}{
		{path: "/pool/a/t1/db", root: "/pool/a", rel: filepath.Join("t1", "db"), under: true},
		{path: "/pool/a", root: "/pool/a", rel: ".", under: true},
		{path: "/pool/a/t1/../t2/db", root: "/pool/a/", rel: filepath.Join("t2", "db"), under: true},
		{path: "/pool//a/./t1", root: "/pool/a", rel: "t1", under: true},
		{path: "/pool/a/..data/t1", root: "/pool/a", rel: filepath.Join("..data", "t1"), under: true},
		{path: "/pool/ab/t1", root: "/pool/a"},
		{path: "/pool/a-old/t1", root: "/pool/a"},
		{path: "/pool/a/../ab/t1", root: "/pool/a"},
		{path: "/pool/a/t1/../../b", root: "/pool/a"},
		{path: "/pool", root: "/pool/a"},
		{path: "pool/a/t1", root: "/pool/a"},
	} {
		rel, under := pathUnder(filepath.FromSlash(tc.path), filepath.FromSlash(tc.root))
		if under != tc.under || rel != tc.rel {
			t.Errorf("pathUnder(%q, %q) = %q, %v; want %q, %v", tc.path, tc.root, rel, under, tc.rel, tc.under)
		}
		if under && (rel == ".." || len(rel) >= 3 && rel[:3] == ".."+sep) {
			t.Errorf("pathUnder(%q, %q) answered under with a climbing path %q", tc.path, tc.root, rel)
		}
	}
}
