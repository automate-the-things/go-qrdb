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

//go:build unix

package fsync

import (
	"os"
	"path/filepath"
	"testing"
)

// A directory component that a symbolic link replaced during the removal
// (here, while its parent was listed) is unlinked, never followed: the tree
// the link points at, inside or outside the root, keeps every entry.
func TestRemoveAllIn_LinkedComponentIsNotFollowed(t *testing.T) {
	base := t.TempDir()
	outside := filepath.Join(t.TempDir(), "unrelated")
	if err := os.MkdirAll(outside, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "keep"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	sibling := filepath.Join(base, "live")
	if err := os.MkdirAll(sibling, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sibling, "keep"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	tree := filepath.Join(base, "tree")
	for _, sub := range []string{"a", "b"} {
		if err := os.MkdirAll(filepath.Join(tree, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	prev := readDirFn
	swapped := false
	readDirFn = func(d *os.File, n int) ([]os.DirEntry, error) {
		des, err := prev(d, n)
		if !swapped {
			// The first listing is tree's: replace both children with links, one
			// to a sibling inside the root, one to a tree outside it.
			swapped = true
			for sub, target := range map[string]string{"a": sibling, "b": outside} {
				p := filepath.Join(tree, sub)
				if rerr := os.Remove(p); rerr != nil {
					t.Errorf("remove %s: %v", p, rerr)
				}
				if lerr := os.Symlink(target, p); lerr != nil {
					t.Errorf("link %s: %v", p, lerr)
				}
			}
		}
		return des, err
	}
	defer func() { readDirFn = prev }()
	r, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	if err := RemoveAllIn(r, base, "tree"); err != nil {
		t.Fatalf("RemoveAllIn: %v", err)
	}
	if !swapped {
		t.Fatal("the children were never replaced")
	}
	if _, err := os.Lstat(tree); !os.IsNotExist(err) {
		t.Fatalf("tree must be removed, lstat err = %v", err)
	}
	for _, p := range []string{filepath.Join(sibling, "keep"), filepath.Join(outside, "keep")} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("%s must survive, stat err = %v", p, err)
		}
	}
}

// A directory that is not the one its Lstat found (renamed into its place
// in between) is refused, and nothing in it is removed.
func TestRemoveChildrenIn_ReplacedDirectoryIsRefused(t *testing.T) {
	base := t.TempDir()
	for _, sub := range []string{"tree", "other"} {
		if err := os.MkdirAll(filepath.Join(base, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	keep := filepath.Join(base, "tree", "keep")
	if err := os.WriteFile(keep, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	stale, err := os.Lstat(filepath.Join(base, "other"))
	if err != nil {
		t.Fatal(err)
	}
	r, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	if err := removeChildrenIn(r, "tree", filepath.Join(base, "tree"), stale); err == nil {
		t.Fatal("removeChildrenIn emptied a directory that is not the one inspected")
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatalf("%s must survive, stat err = %v", keep, err)
	}
}
