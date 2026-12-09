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

// go-qrdb#268: a rename is a commit point only once the containing directory
// is durable. The post-state is identical either way, so every test here
// observes the OPERATION rather than the result.
package fsync

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// recorder replaces the directory-sync step, recording every directory it is
// asked to sync and returning err.
func recorder(t *testing.T, err error) *[]string {
	t.Helper()
	var seen []string
	restore := SetForTest(func(dir string) error {
		seen = append(seen, dir)
		return err
	})
	t.Cleanup(restore)
	return &seen
}

// write creates a file with content so a rename has something real to move.
func write(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("payload"), 0o600); err != nil {
		t.Fatalf("seed %s: %v", path, err)
	}
}

// TestRename_SyncsTheContainingDirectory: the whole point of the package. A
// same-parent rename syncs that one directory, exactly once.
func TestRename_SyncsTheContainingDirectory(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "staged")
	dst := filepath.Join(dir, "live")
	write(t, src)

	seen := recorder(t, nil)
	if err := Rename(src, dst); err != nil {
		t.Fatalf("Rename: %v", err)
	}

	if len(*seen) != 1 || (*seen)[0] != dir {
		t.Errorf("synced dirs = %v; want exactly [%s]. A rename that reports success "+
			"before its directory entry is durable is not a commit point", *seen, dir)
	}
	if _, err := os.Stat(dst); err != nil {
		t.Errorf("destination missing after rename: %v", err)
	}
}

// TestRename_DoesNotSucceedUntilTheDirectoryIsSynced is the mutation proof:
// the sync is failed at its boundary and the caller must see that failure.
// Removing the sync from Rename makes this test fail and no other.
func TestRename_DoesNotSucceedUntilTheDirectoryIsSynced(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "staged")
	write(t, src)

	sentinel := errors.New("directory sync refused")
	recorder(t, sentinel)

	err := Rename(src, filepath.Join(dir, "live"))
	if !errors.Is(err, sentinel) {
		t.Fatalf("Rename = %v; want the directory-sync failure. Reporting success before "+
			"the directory entry reaches stable storage is what lets a crash recover names "+
			"in an order they were never written in", err)
	}
}

// TestRename_AcrossDirectoriesSyncsBoth: a cross-parent rename changes two
// directories. Syncing only the destination leaves the source's removal of the
// old name undurable, so a crash can recover the entry under BOTH names.
func TestRename_AcrossDirectoriesSyncsBoth(t *testing.T) {
	root := t.TempDir()
	from := filepath.Join(root, "from")
	to := filepath.Join(root, "to")
	for _, d := range []string{from, to} {
		if err := os.Mkdir(d, 0o750); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	src := filepath.Join(from, "data")
	write(t, src)

	seen := recorder(t, nil)
	if err := Rename(src, filepath.Join(to, "data")); err != nil {
		t.Fatalf("Rename: %v", err)
	}

	got := map[string]int{}
	for _, d := range *seen {
		got[d]++
	}
	if got[from] != 1 || got[to] != 1 || len(*seen) != 2 {
		t.Errorf("synced dirs = %v; want %s and %s exactly once each. Syncing only the "+
			"destination leaves the old name's removal undurable, so a crash can recover "+
			"the entry under both names", *seen, from, to)
	}
}

// TestRename_FailedRenameIsReportedUnwrappedAndSkipsTheSync: callers keep
// os.IsNotExist handling, and there is nothing to make durable when nothing
// moved.
func TestRename_FailedRenameIsReportedUnwrappedAndSkipsTheSync(t *testing.T) {
	dir := t.TempDir()
	seen := recorder(t, nil)

	err := Rename(filepath.Join(dir, "absent"), filepath.Join(dir, "live"))
	if !os.IsNotExist(err) {
		t.Fatalf("Rename of a missing source = %v; want an IsNotExist error unwrapped, "+
			"so callers' existing handling still matches", err)
	}
	if len(*seen) != 0 {
		t.Errorf("synced %v after a failed rename; want none — nothing moved", *seen)
	}
}

// TestDir_PropagatesTheSyncOutcome covers both directions of the exported
// wrapper: it must return the failure rather than swallow it.
func TestDir_PropagatesTheSyncOutcome(t *testing.T) {
	dir := t.TempDir()

	sentinel := errors.New("directory sync refused")
	seen := recorder(t, sentinel)
	if err := Dir(dir); !errors.Is(err, sentinel) {
		t.Errorf("Dir = %v; want the sync failure propagated", err)
	}
	if len(*seen) != 1 || (*seen)[0] != dir {
		t.Errorf("synced dirs = %v; want [%s]", *seen, dir)
	}
}

// TestFsyncDir_RealFilesystem exercises the unseamed implementation, so the
// seam cannot be the only thing under test. A real directory syncs; a missing
// one fails at the open.
func TestFsyncDir_RealFilesystem(t *testing.T) {
	dir := t.TempDir()
	if err := fsyncDir(dir); err != nil {
		t.Errorf("fsyncDir(%s) = %v; want nil on a real directory", dir, err)
	}
	if err := fsyncDir(filepath.Join(dir, "absent")); !os.IsNotExist(err) {
		t.Errorf("fsyncDir on a missing directory = %v; want IsNotExist", err)
	}
}

// TestRename_RealFilesystemEndToEnd runs the whole operation with no seam
// installed, so a mistake in the unseamed path (a wrong directory, a panic on
// a bare filename) cannot hide behind the fault-injection tests.
func TestRename_RealFilesystemEndToEnd(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "staged")
	dst := filepath.Join(dir, "live")
	write(t, src)

	if err := Rename(src, dst); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if got, err := os.ReadFile(dst); err != nil || string(got) != "payload" {
		t.Fatalf("destination content = %q err=%v; want the source content", got, err)
	}
	if _, err := os.Stat(src); !os.IsNotExist(err) {
		t.Errorf("source still present after rename: %v", err)
	}
}

// TestSetForTest_Restores: the seam is restore-only, and a test that leaked it
// would silently disable the durability of every later test in the binary.
func TestSetForTest_Restores(t *testing.T) {
	restore := SetForTest(func(string) error { return errors.New("installed") })
	if err := Dir(t.TempDir()); err == nil {
		t.Fatal("SetForTest did not install the replacement")
	}
	restore()
	if err := Dir(t.TempDir()); err != nil {
		t.Errorf("after restore, Dir = %v; want the real sync to be back", err)
	}
}

// recordingObserver records each boundary it is told about, in order.
type recordingObserver struct{ events []string }

func (o *recordingObserver) DirSynced(dir string)  { o.events = append(o.events, "dir "+dir) }
func (o *recordingObserver) FileSynced(f *os.File) { o.events = append(o.events, "file "+f.Name()) }

func TestObserveForTest_SeesEveryBoundaryAfterItsSync(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, 0o750); err != nil {
		t.Fatal(err)
	}
	obs := &recordingObserver{}
	restore := ObserveForTest(obs)
	defer restore()

	f, err := os.Create(filepath.Join(root, "a"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteString("x"); err != nil {
		t.Fatal(err)
	}
	if err := File(f); err != nil {
		t.Fatalf("File: %v", err)
	}
	if err := Dir(root); err != nil {
		t.Fatalf("Dir: %v", err)
	}
	if err := Rename(filepath.Join(root, "a"), filepath.Join(sub, "a")); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	want := []string{"file " + f.Name(), "dir " + root, "dir " + sub, "dir " + root}
	if len(obs.events) != len(want) {
		t.Fatalf("events = %q, want %q", obs.events, want)
	}
	for i := range want {
		if obs.events[i] != want[i] {
			t.Fatalf("events = %q, want %q", obs.events, want)
		}
	}
}

func TestObserveForTest_FailedSyncIsNoBoundary(t *testing.T) {
	obs := &recordingObserver{}
	defer ObserveForTest(obs)()
	sentinel := errors.New("sync failed")
	defer SetForTest(func(string) error { return sentinel })()
	if err := Dir(t.TempDir()); !errors.Is(err, sentinel) {
		t.Fatalf("Dir = %v, want %v", err, sentinel)
	}
	f, err := os.Create(filepath.Join(t.TempDir(), "closed"))
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if err := File(f); err == nil {
		t.Fatal("File on a closed file succeeded")
	}
	if len(obs.events) != 0 {
		t.Fatalf("failed syncs were reported as boundaries: %q", obs.events)
	}
}

func TestObserveForTest_RestoresAndNilRemoves(t *testing.T) {
	first, second := &recordingObserver{}, &recordingObserver{}
	restoreFirst := ObserveForTest(first)
	restoreNil := ObserveForTest(nil)
	if err := Dir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	restoreSecond := ObserveForTest(second)
	restoreSecond()
	restoreNil()
	if err := Dir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	restoreFirst()
	if err := Dir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	if len(first.events) != 1 || len(second.events) != 0 {
		t.Fatalf("first saw %q, second saw %q; want one boundary for first only", first.events, second.events)
	}
}

func TestFile_RealFilesystem(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteString("payload"); err != nil {
		t.Fatal(err)
	}
	if err := File(f); err != nil {
		t.Fatalf("File: %v", err)
	}
}

// removingObserver records every boundary and every single removal, in order.
type removingObserver struct{ recordingObserver }

func (o *removingObserver) Removed(path string) { o.events = append(o.events, "remove "+path) }

func TestRemoveAll_RealDirectory_ChildrenFirstThenParentSynced(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "tree")
	sub := filepath.Join(tree, "sub")
	if err := os.MkdirAll(sub, 0o750); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{filepath.Join(tree, "a"), filepath.Join(sub, "b")} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(root, "outside"), filepath.Join(tree, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "outside"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	obs := &removingObserver{}
	defer ObserveForTest(obs)()

	if err := RemoveAll(tree); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	want := []string{
		"remove " + filepath.Join(tree, "a"),
		"remove " + filepath.Join(tree, "link"),
		"remove " + filepath.Join(sub, "b"),
		"remove " + sub,
		"remove " + tree,
		"dir " + root,
	}
	if len(obs.events) != len(want) {
		t.Fatalf("events = %q, want %q", obs.events, want)
	}
	for i := range want {
		if obs.events[i] != want[i] {
			t.Fatalf("events = %q, want %q", obs.events, want)
		}
	}
	if _, err := os.Lstat(tree); !os.IsNotExist(err) {
		t.Fatalf("tree still present: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(root, "outside")); err != nil || string(data) != "keep" {
		t.Fatalf("symlink target = %q, %v; RemoveAll followed the link", data, err)
	}
}

func TestRemoveAll_MissingPathSyncsParent(t *testing.T) {
	root := t.TempDir()
	seen := recorder(t, nil)
	if err := RemoveAll(filepath.Join(root, "absent")); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	if len(*seen) != 1 || (*seen)[0] != root {
		t.Fatalf("synced %q, want [%s]", *seen, root)
	}
	if err := RemoveAll(filepath.Join(root, "no", "such")); err != nil {
		t.Fatalf("RemoveAll under a missing parent: %v", err)
	}
}

func TestRemoveAll_FailedRemoveStopsAndSkipsTheSync(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "tree")
	if err := os.Mkdir(tree, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	defer SetRemoveForTest(func(string) error { return boom })()
	seen := recorder(t, nil)
	if err := RemoveAll(tree); !errors.Is(err, boom) {
		t.Fatalf("RemoveAll = %v, want %v", err, boom)
	}
	if len(*seen) != 0 {
		t.Fatalf("synced %q after a failed removal", *seen)
	}
	if _, err := os.Stat(filepath.Join(tree, "a")); err != nil {
		t.Fatalf("entry gone after a failed removal: %v", err)
	}
}

func TestRemoveAll_SyncFailureIsReturned(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("sync failed")
	recorder(t, boom)
	if err := RemoveAll(filepath.Join(root, "a")); !errors.Is(err, boom) {
		t.Fatalf("RemoveAll = %v, want %v", err, boom)
	}
}

// A path under a regular file cannot be inspected (ENOTDIR): that is not
// "already gone", so RemoveAll reports it and syncs nothing.
func TestRemoveAll_UninspectablePathIsReturned(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	seen := recorder(t, nil)
	err := RemoveAll(filepath.Join(file, "child"))
	if err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("RemoveAll under a file = %v, want a non-ErrNotExist error", err)
	}
	if len(*seen) != 0 {
		t.Fatalf("synced %q after a failed inspection", *seen)
	}
}

// A directory whose entries cannot be listed stops the removal before it
// removes anything.
// chmodDirHeld sets dir's mode through a handle opened on it first, and at
// cleanup puts owner rwx back through the same handle, so t.TempDir can
// remove the tree whatever mode the test left on dir.
func chmodDirHeld(t *testing.T, dir string, mode os.FileMode) {
	t.Helper()
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = d.Chmod(0o700)
		_ = d.Close()
	})
	if err := d.Chmod(mode); err != nil {
		t.Fatal(err)
	}
}

func TestRemoveAll_UnreadableDirectoryIsReturned(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-0 directory")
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
	seen := recorder(t, nil)
	if err := RemoveAll(tree); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("RemoveAll of an unreadable directory = %v, want ErrPermission", err)
	}
	if len(*seen) != 0 {
		t.Fatalf("synced %q after a failed listing", *seen)
	}
	if _, err := os.Lstat(tree); err != nil {
		t.Fatalf("directory gone after a failed listing: %v", err)
	}
}

// An entry that vanishes between the listing and its removal (a concurrent
// remover) counts as removed: RemoveAll succeeds, reports no removal for it,
// and still syncs the parent.
func TestRemoveAll_EntryGoneBeforeRemovalIsNotAnError(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	defer SetRemoveForTest(func(p string) error {
		if err := os.Remove(p); err != nil {
			return err
		}
		return os.ErrNotExist
	})()
	seen := recorder(t, nil)
	if err := RemoveAll(file); err != nil {
		t.Fatalf("RemoveAll = %v, want nil when the entry is already gone", err)
	}
	if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("file still present: %v", err)
	}
	if len(*seen) != 1 || (*seen)[0] != root {
		t.Fatalf("synced %q, want [%q]", *seen, root)
	}
}
