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

//go:build linux

package powerloss_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// dirs returns a fresh root and image directory, side by side.
func dirs(t *testing.T) (root, image string) {
	t.Helper()
	return dirsIn(t, t.TempDir())
}

// dirsIn returns a fresh root, created, and image directory under base.
func dirsIn(t *testing.T, base string) (root, image string) {
	t.Helper()
	root, image = filepath.Join(base, "root"), filepath.Join(base, "image")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}
	return root, image
}

// writeFile creates name under dir with data, syncing the file through
// fsync.File when sync is set. It does not sync dir.
func writeFile(t *testing.T, dir, name, data string, sync bool) {
	t.Helper()
	rt, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt.Close() }()
	f, err := rt.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(data); err != nil {
		t.Fatal(err)
	}
	if sync {
		if err := fsync.File(f); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// appendFile appends data to name under dir without a sync.
func appendFile(t *testing.T, dir, name, data string) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_APPEND, 0) // #nosec G304 -- test path
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// content returns name's content under dir, and whether it exists.
func content(t *testing.T, dir, name string) (string, bool) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name)) // #nosec G304 -- test path
	if errors.Is(err, os.ErrNotExist) {
		return "", false
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(data), true
}

func mustDir(t *testing.T, dir string) {
	t.Helper()
	if err := fsync.Dir(dir); err != nil {
		t.Fatal(err)
	}
}

func wantContent(t *testing.T, dir, name, want string) {
	t.Helper()
	got, ok := content(t, dir, name)
	if !ok {
		t.Fatalf("%s is missing after the power loss, want %q", name, want)
	}
	if got != want {
		t.Fatalf("%s = %q after the power loss, want %q", name, got, want)
	}
}

func wantMissing(t *testing.T, dir, name string) {
	t.Helper()
	if got, ok := content(t, dir, name); ok {
		t.Fatalf("%s = %q after the power loss, want it gone", name, got)
	}
}

func TestUnsyncedWriteIsLostSyncedWriteSurvives(t *testing.T) {
	root, image := dirs(t)
	r := powerloss.New(t, root, image)

	writeFile(t, root, "synced", "durable", true)
	writeFile(t, root, "unsynced", "volatile", false)
	mustDir(t, root) // both names durable; only one content
	appendFile(t, root, "synced", " and more")

	powerloss.Restore(t, root, image)
	wantContent(t, root, "synced", "durable")
	wantContent(t, root, "unsynced", "")
	if r.Syncs() != 2 {
		t.Fatalf("Syncs = %d, want 2", r.Syncs())
	}
}

func TestStateAtNewIsDurable(t *testing.T) {
	root, image := dirs(t)
	if err := os.MkdirAll(filepath.Join(root, "a", "b"), 0o750); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(root, "a", "b"), "f", "before", false)
	powerloss.New(t, root, image)
	appendFile(t, filepath.Join(root, "a", "b"), "f", " after")

	powerloss.Restore(t, root, image)
	wantContent(t, filepath.Join(root, "a", "b"), "f", "before")
}

func TestRenameAndRemoveWithoutDirSyncAreUndone(t *testing.T) {
	root, image := dirs(t)
	writeFile(t, root, "old", "v1", false)
	writeFile(t, root, "gone", "kept", false)
	powerloss.New(t, root, image)

	if err := os.Rename(filepath.Join(root, "old"), filepath.Join(root, "new")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "gone")); err != nil {
		t.Fatal(err)
	}
	powerloss.Restore(t, root, image)
	wantContent(t, root, "old", "v1")
	wantMissing(t, root, "new")
	wantContent(t, root, "gone", "kept")
}

// TestRecorder_KeepRemoves_AppliesUnsyncedRemove cuts a "drop" that writes
// its fence without syncing it and then removes the store through
// fsync.RemoveAll. Each removal is a cut point. At the cut after the second
// removal, the DropUnsynced image holds the store whole and no fence: a drop
// that removes before its fence is durable looks fine there. The
// DropUnsyncedKeepRemoves image applies both issued removals, so the store
// is missing entries and has no fence: the state that fails such a drop.
func TestRecorder_KeepRemoves_AppliesUnsyncedRemove(t *testing.T) {
	root, image := dirs(t)
	store := filepath.Join(root, "store")
	if err := os.MkdirAll(filepath.Join(store, "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	writeFile(t, store, "a", "A", false)
	writeFile(t, filepath.Join(store, "sub"), "b", "B", false)
	writeFile(t, root, "keep", "K", false)
	r := powerloss.New(t, root, image)

	writeFile(t, root, "fence", "dropping", false) // never synced: no boundary
	cut := 0
	r.CutAfter(2, func() { cut++ })
	if err := fsync.RemoveAll(store); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	// store/a, store/sub/b, store/sub, store, then the sync of root.
	if cut != 1 || r.Syncs() != 5 {
		t.Fatalf("cut fn called %d times, Syncs = %d; want 1 and 5 (four removals and one dir sync)", cut, r.Syncs())
	}

	powerloss.Restore(t, root, image)
	wantContent(t, root, "store/a", "A")
	wantContent(t, root, "store/sub/b", "B")
	wantContent(t, root, "keep", "K")
	wantMissing(t, root, "fence")

	powerloss.RestoreImage(t, root, image, powerloss.DropUnsyncedKeepRemoves)
	wantMissing(t, root, "store/a")
	wantMissing(t, root, "store/sub/b")
	if fi, err := os.Stat(filepath.Join(root, "store", "sub")); err != nil || !fi.IsDir() {
		t.Fatalf("store/sub: %v; its removal came after the cut and must be undone", err)
	}
	wantContent(t, root, "keep", "K")
	wantMissing(t, root, "fence")
}

// A removal made durable by RemoveAll's parent sync is in both images, and
// an entry made again under a removed name, then synced, is a new file the
// keep-removes image keeps.
func TestRecorder_KeepRemoves_SyncedRemoveAndRecreatedName(t *testing.T) {
	root, image := dirs(t)
	store := filepath.Join(root, "store")
	if err := os.Mkdir(store, 0o750); err != nil {
		t.Fatal(err)
	}
	writeFile(t, store, "a", "old", false)
	writeFile(t, root, "x", "old x", false)
	powerloss.New(t, root, image)

	if err := fsync.RemoveAll(store); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	if err := fsync.RemoveAll(filepath.Join(root, "x")); err != nil {
		t.Fatalf("RemoveAll x: %v", err)
	}
	writeFile(t, root, "x", "new x", true)
	mustDir(t, root)

	for _, img := range []powerloss.Image{powerloss.DropUnsynced, powerloss.DropUnsyncedKeepRemoves} {
		powerloss.RestoreImage(t, root, image, img)
		wantMissing(t, root, "store")
		wantContent(t, root, "x", "new x")
	}
}

func TestRenameAndRemoveWithDirSyncAreKept(t *testing.T) {
	root, image := dirs(t)
	writeFile(t, root, "old", "v1", false)
	writeFile(t, root, "gone", "kept", false)
	powerloss.New(t, root, image)

	if err := fsync.Rename(filepath.Join(root, "old"), filepath.Join(root, "new")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "gone")); err != nil {
		t.Fatal(err)
	}
	mustDir(t, root)
	powerloss.Restore(t, root, image)
	wantMissing(t, root, "old")
	wantContent(t, root, "new", "v1") // content follows the inode
	wantMissing(t, root, "gone")
}

func TestNewDirectoryNeedsItsParentSynced(t *testing.T) {
	root, image := dirs(t)
	powerloss.New(t, root, image)
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, 0o750); err != nil {
		t.Fatal(err)
	}
	writeFile(t, sub, "f", "data", true)
	mustDir(t, sub)

	powerloss.Restore(t, root, image)
	if _, err := os.Stat(sub); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a directory whose parent was never synced survived: %v", err)
	}
}

func TestNewDirectoryWithItsChainSyncedSurvives(t *testing.T) {
	root, image := dirs(t)
	powerloss.New(t, root, image)
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, 0o750); err != nil {
		t.Fatal(err)
	}
	writeFile(t, sub, "f", "data", true)
	mustDir(t, sub)
	mustDir(t, root)

	powerloss.Restore(t, root, image)
	wantContent(t, sub, "f", "data")
}

func TestReusedInodeIsANewFile(t *testing.T) {
	root, image := dirs(t)
	powerloss.New(t, root, image)
	writeFile(t, root, "a", "first", true)
	mustDir(t, root)
	// Remove a without a directory sync, so its name stays durable, then make
	// files until one reuses its inode (or give up: the identity carries the
	// birth time either way).
	if err := os.Remove(filepath.Join(root, "a")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, root, "b", "second", true)

	powerloss.Restore(t, root, image)
	wantContent(t, root, "a", "first")
	wantMissing(t, root, "b")
}

func TestHardLinksShareOneFile(t *testing.T) {
	root, image := dirs(t)
	powerloss.New(t, root, image)
	writeFile(t, root, "a", "shared", true)
	if err := os.Link(filepath.Join(root, "a"), filepath.Join(root, "b")); err != nil {
		t.Fatal(err)
	}
	mustDir(t, root)

	powerloss.Restore(t, root, image)
	wantContent(t, root, "b", "shared")
	sa, err := os.Stat(filepath.Join(root, "a"))
	if err != nil {
		t.Fatal(err)
	}
	sb, err := os.Stat(filepath.Join(root, "b"))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(sa, sb) {
		t.Fatal("hard links came back as two files")
	}
}

func TestFilesysDefaultIsRecorded(t *testing.T) {
	root, image := dirs(t)
	r := powerloss.New(t, root, image)

	f, err := filesys.Default.Create(filepath.Join(root, "f"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("through filesys")); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte(" unsynced")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	d, err := filesys.Default.OpenDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if r.Syncs() != 2 {
		t.Fatalf("Syncs = %d, want 2 (file, directory)", r.Syncs())
	}

	powerloss.Restore(t, root, image)
	wantContent(t, root, "f", "through filesys")
}

func TestSyncsOutsideRootAreIgnored(t *testing.T) {
	root, image := dirs(t)
	r := powerloss.New(t, root, image)
	other := t.TempDir()
	writeFile(t, other, "f", "x", true)
	mustDir(t, other)
	if r.Syncs() != 0 {
		t.Fatalf("Syncs = %d, want 0 for syncs outside root", r.Syncs())
	}
}

func TestCutAfterFreezesTheImage(t *testing.T) {
	root, image := dirs(t)
	r := powerloss.New(t, root, image)
	called := 0
	r.CutAfter(2, func() { called++ })

	writeFile(t, root, "a", "one", true) // boundary 1
	mustDir(t, root)                     // boundary 2: the cut
	if !r.Cut() || called != 1 {
		t.Fatalf("Cut = %v, fn called %d times; want a cut and one call", r.Cut(), called)
	}
	writeFile(t, root, "b", "two", true) // after the cut: not recorded
	mustDir(t, root)
	if r.Syncs() != 4 || called != 1 {
		t.Fatalf("Syncs = %d, fn called %d times; want 4 counted and one call", r.Syncs(), called)
	}
	if n := powerloss.ImageSyncs(t, image); n != 2 {
		t.Fatalf("ImageSyncs = %d, want the cut boundary 2", n)
	}

	powerloss.Restore(t, root, image)
	wantContent(t, root, "a", "one")
	wantMissing(t, root, "b")
}

func TestRawSyncIsReportedUnobserved(t *testing.T) {
	// A container's /tmp is overlayfs, whose page cache cachestat cannot see;
	// the package directory is then tried, which is on the host's disk.
	local, err := os.MkdirTemp(".", ".powerloss-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(local) })
	for _, base := range []string{t.TempDir(), local} {
		if rawSyncScenario(t, base) {
			return
		}
	}
	t.Skip("cachestat cannot see the page cache on any candidate file system")
}

// rawSyncScenario syncs one file raw, leaves one dirty and routes one through
// fsync.File, and checks that only the raw one is reported and that its bytes
// are still dropped. It returns false when base's file system cannot tell.
func rawSyncScenario(t *testing.T, base string) bool {
	t.Helper()
	root, image := dirsIn(t, base)
	r := powerloss.New(t, root, image)

	raw, err := os.Create(filepath.Join(root, "raw"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.WriteString("synced behind the harness's back"); err != nil {
		t.Fatal(err)
	}
	if err := raw.Sync(); err != nil { // deliberately not fsync.File
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	writeFile(t, root, "dirty", "never synced", false)
	writeFile(t, root, "routed", "synced through fsync.File", true)
	mustDir(t, root)

	// The kernel may write dirty's pages back at any moment, and Unobserved
	// then reports it by contract. Pages still unwritten after the call were
	// unwritten during it, because only this loop dirties them: such an
	// attempt decides that a dirty file is not reported. Any other attempt
	// decides only the other files, and dirty is dirtied again.
	const attempts = 100
	want := []string{filepath.Join(r.Root(), "raw")}
	dirty := filepath.Join(r.Root(), "dirty")
	for attempt := 1; ; attempt++ {
		appendFile(t, root, "dirty", ".")
		got, err := r.Unobserved()
		if errors.Is(err, errors.ErrUnsupported) {
			t.Logf("%s: %v", base, err)
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		decided := hasUnwrittenPages(t, root, "dirty")
		if !decided {
			got = slices.DeleteFunc(got, func(p string) bool { return p == dirty })
		}
		if !slices.Equal(got, want) {
			t.Fatalf("Unobserved = %q, want %q", got, want)
		}
		if decided {
			break
		}
		if attempt == attempts {
			t.Fatalf("the kernel wrote %s back during each of %d checks", dirty, attempts)
		}
	}

	// Not trusted: the raw sync's bytes are dropped like any unsynced write.
	powerloss.Restore(t, root, image)
	wantContent(t, root, "raw", "")
	wantContent(t, root, "routed", "synced through fsync.File")
	return true
}

// hasUnwrittenPages reports whether the kernel still has a page of name under
// dir to write back.
func hasUnwrittenPages(t *testing.T, dir, name string) bool {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	f, err := root.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var st unix.Cachestat_t
	if err := unix.Cachestat(uint(f.Fd()), &unix.CachestatRange{}, &st, 0); err != nil {
		t.Fatal(err)
	}
	return st.Dirty > 0 || st.Writeback > 0
}

func TestImageDirInsideRootIsRefused(t *testing.T) {
	root := t.TempDir()
	ft := &fatalTB{TB: t}
	func() {
		defer func() { _ = recover() }()
		powerloss.New(ft, root, filepath.Join(root, "image"))
	}()
	if !ft.failed {
		t.Fatal("New accepted an image dir inside root")
	}
}

// fatalTB records a Fatalf instead of ending the test, and panics to unwind.
type fatalTB struct {
	testing.TB
	failed bool
}

func (f *fatalTB) Fatalf(string, ...any) {
	f.failed = true
	panic("fatal")
}

func (f *fatalTB) Helper() {}

// errTB records an Errorf instead of failing the test, so a test can assert
// the recorder reported a problem.
type errTB struct {
	testing.TB
	errs []string
}

func (e *errTB) Errorf(format string, args ...any) {
	e.errs = append(e.errs, fmt.Sprintf(format, args...))
}

func (e *errTB) Helper() {}

// fatalCalled runs fn with a fatalTB and reports whether it called Fatalf.
func fatalCalled(t *testing.T, fn func(tb testing.TB)) bool {
	t.Helper()
	ft := &fatalTB{TB: t}
	func() {
		defer func() { _ = recover() }()
		fn(ft)
	}()
	return ft.failed
}

func TestNewRefusesUnusableDirs(t *testing.T) {
	base := t.TempDir()
	file := filepath.Join(base, "file")
	writeFile(t, base, "file", "not a dir", false)
	root, image := dirsIn(t, base)

	if !fatalCalled(t, func(tb testing.TB) { powerloss.New(tb, file, image) }) {
		t.Error("New accepted a regular file as root")
	}
	if !fatalCalled(t, func(tb testing.TB) { powerloss.New(tb, root, file) }) {
		t.Error("New accepted a regular file as image dir")
	}
}

func TestRestoreImageRefusesUnknownImageAndMissingRoot(t *testing.T) {
	root, image := dirs(t)
	writeFile(t, root, "a", "A", true)
	powerloss.New(t, root, image)
	mustDir(t, root)

	if !fatalCalled(t, func(tb testing.TB) { powerloss.RestoreImage(tb, root, image, powerloss.Image(99)) }) {
		t.Error("RestoreImage accepted an unknown image")
	}
	missing := filepath.Join(t.TempDir(), "missing")
	if !fatalCalled(t, func(tb testing.TB) { powerloss.RestoreImage(tb, missing, image, powerloss.DropUnsynced) }) {
		t.Error("RestoreImage accepted a missing root")
	}
	// The known image still restores after the refusals.
	powerloss.Restore(t, root, image)
	wantContent(t, root, "a", "A")
}

func TestRemovedOutsideRootOrMissingParent(t *testing.T) {
	root, image := dirs(t)
	et := &errTB{TB: t}
	r := powerloss.New(et, root, image)

	other := t.TempDir()
	writeFile(t, other, "x", "x", false)
	r.Removed(filepath.Join(other, "x"))
	if r.Syncs() != 0 || len(et.errs) != 0 {
		t.Fatalf("removal outside root: Syncs = %d, errors %q; want 0 and none", r.Syncs(), et.errs)
	}

	r.Removed(filepath.Join(root, "no-such-dir", "x"))
	if r.Syncs() != 0 {
		t.Fatalf("Syncs = %d after a removal under a missing dir, want 0", r.Syncs())
	}
	if len(et.errs) != 1 || !strings.Contains(et.errs[0], "removed") {
		t.Fatalf("errors = %q, want one removal error", et.errs)
	}
}

func TestManifestWriteFailureIsReported(t *testing.T) {
	root, image := dirs(t)
	et := &errTB{TB: t}
	r := powerloss.New(et, root, image)
	if err := os.RemoveAll(image); err != nil {
		t.Fatal(err)
	}
	mustDir(t, root)
	if r.Syncs() != 1 {
		t.Fatalf("Syncs = %d, want 1", r.Syncs())
	}
	if len(et.errs) != 1 || !strings.Contains(et.errs[0], "boundary 1") {
		t.Fatalf("errors = %q, want the boundary 1 manifest error", et.errs)
	}
}

func TestDirSyncSkipsNonRegularEntries(t *testing.T) {
	root, image := dirs(t)
	writeFile(t, root, "a", "A", true)
	r := powerloss.New(t, root, image)
	if err := os.Symlink("a", filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	mustDir(t, root)
	if r.Syncs() != 1 {
		t.Fatalf("Syncs = %d, want 1", r.Syncs())
	}
	powerloss.Restore(t, root, image)
	wantContent(t, root, "a", "A")
	if _, err := os.Lstat(filepath.Join(root, "link")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("symlink came back from the image: %v", err)
	}
}
