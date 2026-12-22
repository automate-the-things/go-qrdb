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
	"slices"
	"testing"
)

func openRootForTest(t *testing.T, dir string) *os.Root {
	t.Helper()
	r, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("OpenRoot: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// RemoveAllIn removes a tree through the opened directory, children first,
// and reports each removal under the path the directory was opened at.
func TestRemoveAllIn_RemovesTheTreeChildrenFirst(t *testing.T) {
	at := t.TempDir()
	if err := os.MkdirAll(filepath.Join(at, "d", "e"), 0o700); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(at, "d", "e", "f"))
	obs := &removingObserver{}
	t.Cleanup(ObserveForTest(obs))

	if err := RemoveAllIn(openRootForTest(t, at), "d", at); err != nil {
		t.Fatalf("RemoveAllIn: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(at, "d")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Lstat(d) err = %v, want it gone", err)
	}
	want := []string{
		"remove " + filepath.Join(at, "d", "e", "f"),
		"remove " + filepath.Join(at, "d", "e"),
		"remove " + filepath.Join(at, "d"),
	}
	if !slices.Equal(obs.events, want) {
		t.Fatalf("removals = %v, want %v", obs.events, want)
	}
	if err := RemoveAllIn(openRootForTest(t, at), "d", at); err != nil {
		t.Fatalf("RemoveAllIn of a name that is gone = %v, want nil", err)
	}
}

// A directory renamed into the opened directory's path is never touched:
// every removal goes through the directory opened.
func TestRemoveAllIn_ActsOnTheOpenedDirectoryNotItsPath(t *testing.T) {
	base := t.TempDir()
	at := filepath.Join(base, "root")
	if err := os.Mkdir(at, 0o700); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(at, "x"))
	dir := openRootForTest(t, at)
	if err := os.Rename(at, at+".moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(at, 0o700); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(at, "x"))

	if err := RemoveAllIn(dir, "x", at); err != nil {
		t.Fatalf("RemoveAllIn: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(at+".moved", "x")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the opened directory's x: Lstat err = %v, want it gone", err)
	}
	if _, err := os.Lstat(filepath.Join(at, "x")); err != nil {
		t.Fatalf("the replacement's x: %v, want it kept", err)
	}
}

// A test's remove seam sees each removal by its full path, and its failure
// stops the walk.
func TestRemoveAllIn_UsesTheTestSeam(t *testing.T) {
	at := t.TempDir()
	write(t, filepath.Join(at, "x"))
	boom := errors.New("remove failed")
	var seen []string
	t.Cleanup(SetRemoveForTest(func(p string) error {
		seen = append(seen, p)
		return boom
	}))
	if err := RemoveAllIn(openRootForTest(t, at), "x", at); !errors.Is(err, boom) {
		t.Fatalf("RemoveAllIn = %v, want the seam's failure", err)
	}
	if want := []string{filepath.Join(at, "x")}; !slices.Equal(seen, want) {
		t.Fatalf("seam saw %v, want %v", seen, want)
	}
}

// A name the root cannot inspect (here one that escapes it) is not "already
// gone": RemoveAllIn reports it and removes nothing.
func TestRemoveAllIn_UninspectableNameIsReturned(t *testing.T) {
	parent := t.TempDir()
	at := filepath.Join(parent, "at")
	if err := os.Mkdir(at, 0o750); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(parent, "outside"))
	err := RemoveAllIn(openRootForTest(t, at), filepath.Join("..", "outside"), at)
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("RemoveAllIn of an escaping name = %v, want a non-ErrNotExist error", err)
	}
	if _, err := os.Lstat(filepath.Join(parent, "outside")); err != nil {
		t.Fatalf("entry outside the root gone: %v", err)
	}
}

// A directory whose entries cannot be listed stops the removal before it
// removes anything.
func TestRemoveAllIn_UnreadableDirectoryIsReturned(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-0 directory")
	}
	at := t.TempDir()
	tree := filepath.Join(at, "tree")
	if err := os.Mkdir(tree, 0o750); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(tree, "a"))
	chmodDirHeld(t, tree, 0o300)
	if err := RemoveAllIn(openRootForTest(t, at), "tree", at); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("RemoveAllIn of an unreadable directory = %v, want ErrPermission", err)
	}
	if _, err := os.Lstat(tree); err != nil {
		t.Fatalf("directory gone after a failed listing: %v", err)
	}
}

// A child that cannot be removed stops the removal: its parent is never
// attempted.
func TestRemoveAllIn_FailedChildStopsBeforeItsParent(t *testing.T) {
	at := t.TempDir()
	tree := filepath.Join(at, "tree")
	if err := os.Mkdir(tree, 0o750); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(tree, "a"))
	boom := errors.New("remove failed")
	var seen []string
	t.Cleanup(SetRemoveForTest(func(p string) error {
		seen = append(seen, p)
		return boom
	}))
	if err := RemoveAllIn(openRootForTest(t, at), "tree", at); !errors.Is(err, boom) {
		t.Fatalf("RemoveAllIn = %v, want the child's failure", err)
	}
	if want := []string{filepath.Join(tree, "a")}; !slices.Equal(seen, want) {
		t.Fatalf("removals attempted %v, want only %v", seen, want)
	}
}

// An entry that vanishes between the listing and its removal counts as
// removed: RemoveAllIn succeeds and reports no removal for it.
func TestRemoveAllIn_EntryGoneBeforeRemovalIsNotAnError(t *testing.T) {
	at := t.TempDir()
	write(t, filepath.Join(at, "x"))
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	t.Cleanup(SetRemoveForTest(func(string) error { return os.ErrNotExist }))
	if err := RemoveAllIn(openRootForTest(t, at), "x", at); err != nil {
		t.Fatalf("RemoveAllIn = %v, want nil when the entry is already gone", err)
	}
	if len(obs.events) != 0 {
		t.Fatalf("events = %q, want no removal reported", obs.events)
	}
}
