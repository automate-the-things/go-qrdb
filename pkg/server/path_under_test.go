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

package server

import (
	"errors"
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

// TestRestoreBootstrapAfterFailedStart pins that a bootstrap record a move
// rewrote and could not put back after a failed start is reported with the
// start's error, not only logged: both stay matchable.
func TestRestoreBootstrapAfterFailedStart(t *testing.T) {
	startErr := errors.New("start refused")
	restoreErr := errors.New("logdb write failed")

	ran := false
	got := restoreBootstrapAfterFailedStart(func() error { ran = true; return nil }, startErr)
	if !ran || got != startErr {
		t.Fatalf("restore ok: ran=%v err=%v; want the start error alone", ran, got)
	}

	got = restoreBootstrapAfterFailedStart(func() error { return restoreErr }, startErr)
	var bre *BootstrapRestoreError
	if !errors.Is(got, startErr) || !errors.Is(got, restoreErr) || !errors.As(got, &bre) {
		t.Fatalf("restore failed: err = %v; want the start error joined with a *BootstrapRestoreError", got)
	}
}
