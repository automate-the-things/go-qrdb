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

package fsync

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// RemoveEntryIn removes a single file and reports dir/name, and syncs
// nothing: the caller owns the directory sync.
func TestRemoveEntryIn_RemovesAFileAndReportsIt(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	if err := RemoveEntryIn(openRoot(t, root), root, "a"); err != nil {
		t.Fatalf("RemoveEntryIn: %v", err)
	}
	wantEvents(t, obs.events, []string{"remove " + filepath.Join(root, "a")})
	if _, err := os.Lstat(filepath.Join(root, "a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("file still present: %v", err)
	}
}

func TestRemoveEntryIn_RemovesAnEmptyDirectory(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "d"), 0o750); err != nil {
		t.Fatal(err)
	}
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	if err := RemoveEntryIn(openRoot(t, root), root, "d"); err != nil {
		t.Fatalf("RemoveEntryIn: %v", err)
	}
	wantEvents(t, obs.events, []string{"remove " + filepath.Join(root, "d")})
	if _, err := os.Lstat(filepath.Join(root, "d")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("directory still present: %v", err)
	}
}

// A removal with no observer installed removes the entry all the same.
func TestRemoveEntryIn_WithoutObserver(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	defer ObserveForTest(nil)()
	if err := RemoveEntryIn(openRoot(t, root), root, "a"); err != nil {
		t.Fatalf("RemoveEntryIn: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(root, "a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("file still present: %v", err)
	}
}

// A name that does not exist is no error, and no removal is reported.
func TestRemoveEntryIn_MissingNameIsNoError(t *testing.T) {
	root := t.TempDir()
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	if err := RemoveEntryIn(openRoot(t, root), root, "absent"); err != nil {
		t.Fatalf("RemoveEntryIn of a missing name = %v, want nil", err)
	}
	wantEvents(t, obs.events, nil)
}

// RemoveEntryIn never recurses: a nonempty directory is refused, left in
// place with its contents, and no removal is reported.
func TestRemoveEntryIn_NonemptyDirectoryIsRefused(t *testing.T) {
	root := t.TempDir()
	child := filepath.Join(root, "d", "a")
	if err := os.Mkdir(filepath.Dir(child), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(child, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	err := RemoveEntryIn(openRoot(t, root), root, "d")
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("RemoveEntryIn of a nonempty directory = %v, want a non-ErrNotExist error", err)
	}
	wantEvents(t, obs.events, nil)
	if _, err := os.Lstat(child); err != nil {
		t.Fatalf("child gone after a refused removal: %v", err)
	}
}

// SetRemoveInForTest replaces the per-entry removal of RemoveAllIn: the
// replacement sees each entry's reported path, its failure stops the
// removal before the sync, and the restore puts the real removal back.
func TestSetRemoveInForTest_ReplacesAndRestoresTheRemoval(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "tree")
	if err := os.Mkdir(tree, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := openRoot(t, root)
	boom := errors.New("removal failed")
	var seen []string
	restore := SetRemoveInForTest(func(path string) error {
		seen = append(seen, path)
		return boom
	})
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	if err := RemoveAllIn(r, root, "tree"); !errors.Is(err, boom) {
		restore()
		t.Fatalf("RemoveAllIn = %v, want %v", err, boom)
	}
	restore()
	wantEvents(t, seen, []string{filepath.Join(tree, "a")})
	wantEvents(t, obs.events, nil)
	if _, err := os.Lstat(filepath.Join(tree, "a")); err != nil {
		t.Fatalf("entry gone although its removal was replaced: %v", err)
	}

	if err := RemoveAllIn(r, root, "tree"); err != nil {
		t.Fatalf("RemoveAllIn after restore: %v", err)
	}
	if _, err := os.Lstat(tree); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("tree still present after restore: %v", err)
	}
}
