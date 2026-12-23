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

// openRoot opens dir as an os.Root closed at cleanup.
func openRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	r, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// wantEvents fails the test unless got equals want, in order.
func wantEvents(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("events = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("events = %q, want %q", got, want)
		}
	}
}

func TestRemoveAllIn_RemovesChildrenFirstThenSyncsTheRoot(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "tree")
	sub := filepath.Join(tree, "sub")
	if err := os.MkdirAll(sub, 0o750); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{filepath.Join(tree, "a"), filepath.Join(sub, "b"), filepath.Join(root, "outside")} {
		if err := os.WriteFile(p, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(root, "outside"), filepath.Join(tree, "link")); err != nil {
		t.Fatal(err)
	}
	r := openRoot(t, root)
	obs := &removingObserver{}
	defer ObserveForTest(obs)()

	if err := RemoveAllIn(r, root, "tree"); err != nil {
		t.Fatalf("RemoveAllIn: %v", err)
	}
	// (*os.File).ReadDir lists in directory order, so siblings come in any
	// order; a child always comes before its directory, and the sync last.
	at := map[string]int{}
	for i, e := range obs.events {
		at[e] = i
	}
	for _, e := range []string{"a", "link", "sub/b", "sub", ""} {
		if _, ok := at["remove "+filepath.Join(tree, e)]; !ok {
			t.Fatalf("events = %q, missing removal of %q", obs.events, e)
		}
	}
	if len(obs.events) != 6 || obs.events[5] != "dir "+root || obs.events[4] != "remove "+tree ||
		at["remove "+filepath.Join(sub, "b")] > at["remove "+sub] {
		t.Fatalf("events = %q, want children before their directory, then the root synced", obs.events)
	}
	if _, err := os.Lstat(tree); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("tree still present: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(root, "outside")); err != nil || string(data) != "keep" {
		t.Fatalf("symlink target = %q, %v; RemoveAllIn followed the link", data, err)
	}
}

// A removal with no observer installed removes the tree all the same.
func TestRemoveAllIn_WithoutObserver(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	defer ObserveForTest(nil)()
	if err := RemoveAllIn(openRoot(t, root), root, "a"); err != nil {
		t.Fatalf("RemoveAllIn: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(root, "a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("file still present: %v", err)
	}
}

func TestRemoveAllIn_MissingNameStillSyncsTheRoot(t *testing.T) {
	root := t.TempDir()
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	if err := RemoveAllIn(openRoot(t, root), root, "absent"); err != nil {
		t.Fatalf("RemoveAllIn: %v", err)
	}
	wantEvents(t, obs.events, []string{"dir " + root})
}

// A directory renamed into the removed path after the root was opened is
// never reached: every lookup resolves inside the directory r holds.
func TestRemoveAllIn_ResolvesInsideTheOpenedDirectory(t *testing.T) {
	base := t.TempDir()
	held := filepath.Join(base, "held")
	if err := os.MkdirAll(filepath.Join(held, "x"), 0o750); err != nil {
		t.Fatal(err)
	}
	r := openRoot(t, held)
	moved := filepath.Join(base, "moved")
	if err := os.Rename(held, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(held, "x"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := RemoveAllIn(r, held, "x"); err != nil {
		t.Fatalf("RemoveAllIn: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(moved, "x")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("entry in the opened directory still present: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(held, "x")); err != nil {
		t.Fatalf("entry in the replacement directory was removed: %v", err)
	}
}

// A name under a regular file cannot be inspected (ENOTDIR): that is not
// "already gone", so RemoveAllIn reports it and syncs nothing.
func TestRemoveAllIn_UninspectableNameIsReturned(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "file"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	err := RemoveAllIn(openRoot(t, root), root, filepath.Join("file", "child"))
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("RemoveAllIn under a file = %v, want a non-ErrNotExist error", err)
	}
	wantEvents(t, obs.events, nil)
}

func TestRemoveAllIn_UnopenableDirectoryIsReturned(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root opens a write-only directory")
	}
	root := t.TempDir()
	tree := filepath.Join(root, "tree")
	if err := os.Mkdir(tree, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	chmodDirHeld(t, tree, 0o300)
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	if err := RemoveAllIn(openRoot(t, root), root, "tree"); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("RemoveAllIn of an unreadable directory = %v, want ErrPermission", err)
	}
	wantEvents(t, obs.events, nil)
	if _, err := os.Lstat(filepath.Join(tree, "a")); err != nil {
		t.Fatalf("entry gone after a failed open: %v", err)
	}
}

func TestRemoveAllIn_FailedListingIsReturned(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "tree")
	if err := os.Mkdir(tree, 0o750); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("listing failed")
	prev := readDirFn
	readDirFn = func(*os.File, int) ([]os.DirEntry, error) { return nil, boom }
	defer func() { readDirFn = prev }()
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	if err := RemoveAllIn(openRoot(t, root), root, "tree"); !errors.Is(err, boom) {
		t.Fatalf("RemoveAllIn = %v, want %v", err, boom)
	}
	wantEvents(t, obs.events, nil)
	if _, err := os.Lstat(tree); err != nil {
		t.Fatalf("directory gone after a failed listing: %v", err)
	}
}

func TestRemoveAllIn_FailedRemoveStopsAndSkipsTheSync(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes from a read-only directory")
	}
	root := t.TempDir()
	tree := filepath.Join(root, "tree")
	if err := os.Mkdir(tree, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	chmodDirHeld(t, tree, 0o500)
	obs := &removingObserver{}
	defer ObserveForTest(obs)()
	if err := RemoveAllIn(openRoot(t, root), root, "tree"); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("RemoveAllIn = %v, want ErrPermission", err)
	}
	wantEvents(t, obs.events, nil)
	if _, err := os.Lstat(filepath.Join(tree, "a")); err != nil {
		t.Fatalf("entry gone after a failed removal: %v", err)
	}
}

// vanishingObserver removes parent behind RemoveAllIn's back as soon as the
// last child of it is reported removed.
type vanishingObserver struct {
	removingObserver
	child, parent string
}

func (o *vanishingObserver) Removed(path string) {
	o.removingObserver.Removed(path)
	if path == o.child {
		_ = os.Remove(o.parent)
	}
}

// An entry that vanishes before its own removal (a concurrent remover) counts
// as removed: RemoveAllIn succeeds, reports no removal for it, and still
// syncs the root.
func TestRemoveAllIn_EntryGoneBeforeRemovalIsNotAnError(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "tree")
	if err := os.Mkdir(tree, 0o750); err != nil {
		t.Fatal(err)
	}
	child := filepath.Join(tree, "a")
	if err := os.WriteFile(child, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	obs := &vanishingObserver{child: child, parent: tree}
	defer ObserveForTest(obs)()
	if err := RemoveAllIn(openRoot(t, root), root, "tree"); err != nil {
		t.Fatalf("RemoveAllIn = %v, want nil when the entry is already gone", err)
	}
	wantEvents(t, obs.events, []string{"remove " + child, "dir " + root})
}

func TestSyncRoot_SyncsAndReportsTheDirectory(t *testing.T) {
	root := t.TempDir()
	obs := &recordingObserver{}
	defer ObserveForTest(obs)()
	if err := SyncRoot(openRoot(t, root), root); err != nil {
		t.Fatalf("SyncRoot: %v", err)
	}
	wantEvents(t, obs.events, []string{"dir " + root})
}

func TestSyncRoot_WithoutObserver(t *testing.T) {
	defer ObserveForTest(nil)()
	root := t.TempDir()
	if err := SyncRoot(openRoot(t, root), root); err != nil {
		t.Fatalf("SyncRoot: %v", err)
	}
}

func TestSyncRoot_ClosedRootIsReturned(t *testing.T) {
	root := t.TempDir()
	r, err := os.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	obs := &recordingObserver{}
	defer ObserveForTest(obs)()
	if err := SyncRoot(r, root); err == nil {
		t.Fatal("SyncRoot on a closed root succeeded")
	}
	wantEvents(t, obs.events, nil)
}

// A failed sync is no boundary: the error is returned and nothing is
// reported to the observer.
func TestSyncRoot_FailedSyncIsReturned(t *testing.T) {
	root := t.TempDir()
	boom := errors.New("sync failed")
	prev := syncHandleFn
	syncHandleFn = func(*os.File) error { return boom }
	defer func() { syncHandleFn = prev }()
	obs := &recordingObserver{}
	defer ObserveForTest(obs)()
	if err := SyncRoot(openRoot(t, root), root); !errors.Is(err, boom) {
		t.Fatalf("SyncRoot = %v, want %v", err, boom)
	}
	wantEvents(t, obs.events, nil)
}
