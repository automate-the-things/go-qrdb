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

//go:build linux

package powerloss

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"golang.org/x/sys/unix"

	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// errFatal is what captureTB.Fatalf panics with.
var errFatal = errors.New("captureTB: fatal")

// captureTB records the Errorf, Fatalf and Logf calls the recorder makes on
// its test, so a test can assert the recorder reported what it should.
// Fatalf panics with errFatal, as a FailNow would stop the goroutine.
type captureTB struct {
	testing.TB
	mu     sync.Mutex
	errs   []string
	fatals []string
	logs   []string
}

func (c *captureTB) Errorf(format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.errs = append(c.errs, fmt.Sprintf(format, args...))
}

func (c *captureTB) Fatalf(format string, args ...any) {
	c.mu.Lock()
	c.fatals = append(c.fatals, fmt.Sprintf(format, args...))
	c.mu.Unlock()
	panic(errFatal)
}

func (c *captureTB) Logf(format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.logs = append(c.logs, fmt.Sprintf(format, args...))
}

// wantErrors fails t unless the recorder reported exactly one error per
// substring, in order, and then forgets them.
func (c *captureTB) wantErrors(t *testing.T, subs ...string) {
	t.Helper()
	c.mu.Lock()
	got := c.errs
	c.errs = nil
	c.mu.Unlock()
	if len(got) != len(subs) {
		t.Fatalf("recorder errors = %q, want one per %q", got, subs)
	}
	for i, s := range subs {
		if !strings.Contains(got[i], s) {
			t.Fatalf("recorder error %d = %q, want it to contain %q", i, got[i], s)
		}
	}
}

// wantFatal runs fn and fails t unless it stopped on a Fatalf of c whose
// message contains sub.
func wantFatal(t *testing.T, c *captureTB, sub string, fn func()) {
	t.Helper()
	func() {
		defer func() {
			if v := recover(); v != nil && v != errFatal {
				panic(v)
			}
		}()
		fn()
	}()
	c.mu.Lock()
	fatals := c.fatals
	c.fatals = nil
	c.mu.Unlock()
	if len(fatals) != 1 || !strings.Contains(fatals[0], sub) {
		t.Fatalf("fatals = %q, want one containing %q", fatals, sub)
	}
}

// newRec starts a recorder on a fresh root and image directory with a
// captureTB, and returns the root and image directory too.
func newRec(t *testing.T) (r *Recorder, tb *captureTB, root, image string) {
	t.Helper()
	base := t.TempDir()
	root, image = filepath.Join(base, "root"), filepath.Join(base, "image")
	tb = &captureTB{TB: t}
	r = New(tb, root, image)
	return r, tb, root, image
}

// put writes data to root/name and syncs it through fsync.File.
func put(t *testing.T, root, name, data string) {
	t.Helper()
	f, err := os.Create(filepath.Join(root, name)) // #nosec G304 -- test path
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(data); err != nil {
		t.Fatal(err)
	}
	if err := fsync.File(f); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// restored cuts the power at the image's last boundary and returns what
// root/name then holds ("" and false when it is gone).
func restored(t *testing.T, root, image, name string) (string, bool) {
	t.Helper()
	Restore(t, root, image)
	data, err := os.ReadFile(filepath.Join(root, name)) // #nosec G304 -- test path
	if errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(data), true
}

// write writes data to w and fails t on an error.
func write(t *testing.T, w interface{ Write([]byte) (int, error) }, data string) {
	t.Helper()
	if _, err := w.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
}

func TestFromEnvWithoutAnImageDirRecordsNothing(t *testing.T) {
	t.Setenv(EnvImage, "")
	if r := FromEnv(t, t.TempDir()); r != nil {
		t.Fatalf("FromEnv without %s = %v, want nil", EnvImage, r)
	}
}

func TestFromEnvRefusesABadCut(t *testing.T) {
	for _, cut := range []string{"x", "-1"} {
		t.Run(cut, func(t *testing.T) {
			t.Setenv(EnvImage, t.TempDir())
			t.Setenv(EnvCut, cut)
			tb := &captureTB{TB: t}
			wantFatal(t, tb, "is not a boundary number", func() { FromEnv(tb, t.TempDir()) })
		})
	}
}

// setEnv sets the entries Env returns, as a parent's exec would.
func setEnv(t *testing.T, env []string) {
	t.Helper()
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			t.Fatalf("Env entry %q has no =", kv)
		}
		t.Setenv(k, v)
	}
}

// mkDirs creates base/root and base/image, as the parent of a FromEnv child
// does before it starts the child.
func mkDirs(t *testing.T, base string) (root, image string) {
	t.Helper()
	root, image = filepath.Join(base, "root"), filepath.Join(base, "image")
	for _, dir := range []string{root, image} {
		if err := os.Mkdir(dir, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	return root, image
}

func TestFromEnvWithoutACutRecordsEveryBoundary(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  func(image string) []string
	}{
		{"cut 0", func(image string) []string { return Env(image, 0) }},
		{"cut unset", func(image string) []string { return []string{EnvImage + "=" + image, EnvCut + "="} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			root, image := mkDirs(t, base)
			setEnv(t, tc.env(image))
			r := FromEnv(t, root)
			if r == nil {
				t.Fatal("FromEnv = nil with an image dir set")
			}
			put(t, root, "a", "one")
			put(t, root, "b", "two")
			if r.Cut() {
				t.Fatal("the image froze without a cut")
			}
			if got := ImageSyncs(t, image); got != 2 {
				t.Fatalf("ImageSyncs = %d, want 2", got)
			}
		})
	}
}

func TestFromEnvArmsTheKillAtTheCut(t *testing.T) {
	root, image := mkDirs(t, t.TempDir())
	setEnv(t, Env(image, 3))
	r := FromEnv(t, root)
	r.mu.Lock()
	cutAt, kill, fn := r.cutAt, r.kill, r.cutFn
	r.mu.Unlock()
	// Crossing boundary 3 would SIGKILL this process: only the arming is
	// checked here; TestPowerlossChild crosses it in a child.
	if cutAt != 3 || !kill || fn != nil {
		t.Fatalf("cutAt, kill, cutFn = %d, %v, %v; want 3, true, nil", cutAt, kill, fn != nil)
	}
	if r.Syncs() != 0 || r.Cut() {
		t.Fatalf("Syncs, Cut = %d, %v before any sync", r.Syncs(), r.Cut())
	}
}

func TestNewRefusesARootOrImageDirItCannotMake(t *testing.T) {
	base := t.TempDir()
	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	tb := &captureTB{TB: t}
	wantFatal(t, tb, "powerloss: root", func() { New(tb, filepath.Join(file, "root"), filepath.Join(base, "image")) })
	wantFatal(t, tb, "powerloss: image dir", func() { New(tb, filepath.Join(base, "root"), filepath.Join(file, "image")) })
}

func TestCutAfterACrossedBoundaryFails(t *testing.T) {
	r, tb, root, _ := newRec(t)
	put(t, root, "a", "one")
	wantFatal(t, tb, "CutAfter(1) with 1 boundaries already crossed", func() { r.CutAfter(1, nil) })
	wantFatal(t, tb, "CutAfter(0)", func() { r.CutAfter(0, nil) })
	tb.wantErrors(t)
}

func TestSyncOfAMissingDirOrClosedFileIsReported(t *testing.T) {
	r, tb, root, _ := newRec(t)
	r.DirSynced(filepath.Join(root, "missing"))
	f, err := os.Create(filepath.Join(root, "closed"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	r.FileSynced(f)
	tb.wantErrors(t, "synced dir", "synced file")
	if n := r.Syncs(); n != 0 {
		t.Fatalf("Syncs = %d after two unrecordable syncs, want 0", n)
	}
}

func TestBoundaryReportsRecordAndManifestErrors(t *testing.T) {
	r, tb, root, image := newRec(t)

	// A failed record still counts the boundary and writes the manifest.
	r.boundary(func() error { return errors.New("record failed") })
	tb.wantErrors(t, "boundary 1: record failed")
	if got := ImageSyncs(t, image); got != 1 {
		t.Fatalf("ImageSyncs = %d, want 1", got)
	}

	// Without the image directory neither the blob nor the manifest can be
	// written: both are reported, and the boundary is still counted.
	if err := os.RemoveAll(image); err != nil {
		t.Fatal(err)
	}
	put(t, root, "a", "lost with the image")
	tb.wantErrors(t, "boundary 2", "boundary 2")
	if n := r.Syncs(); n != 2 {
		t.Fatalf("Syncs = %d, want 2", n)
	}
}

func TestSymlinksAreNotModelled(t *testing.T) {
	base := t.TempDir()
	root, image := filepath.Join(base, "root"), filepath.Join(base, "image")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "a"), []byte("durable"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("a", filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	tb := &captureTB{TB: t}
	New(tb, root, image)
	if got, ok := restored(t, root, image, "a"); !ok || got != "durable" {
		t.Fatalf("a = %q, %v after the power loss, want durable", got, ok)
	}
	if _, err := os.Lstat(filepath.Join(root, "link")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("link after the power loss: %v, want it gone (only files and directories are modelled)", err)
	}
	tb.wantErrors(t)
}

// closedErr reports whether err is the descriptor-level error of a closed
// *os.File ("use of closed file", internal/poll's ErrFileClosing).
func closedErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "closed file")
}

func TestRecordingFailsOnMissingClosedOrWrongKindPaths(t *testing.T) {
	r, tb, root, _ := newRec(t)
	missing := filepath.Join(root, "missing")
	if _, err := identity(missing); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("identity(missing) = %v, want ErrNotExist", err)
	}
	if err := r.recordDir(missing); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("recordDir(missing) = %v, want ErrNotExist", err)
	}
	file := filepath.Join(root, "file")
	put(t, root, "file", "x")
	if err := r.recordDir(file); err == nil {
		t.Fatal("recordDir of a regular file succeeded")
	}

	dir, err := os.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dir.Close() }()
	if err := r.recordFile(dir, root); err == nil || !strings.Contains(err.Error(), "read "+root) {
		t.Fatalf("recordFile of a directory = %v, want a read error", err)
	}

	closed, err := os.Open(file) // #nosec G304 -- test path
	if err != nil {
		t.Fatal(err)
	}
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := fileIdentity(closed); !closedErr(err) {
		t.Fatalf("fileIdentity(closed) = %v, want a closed-file error", err)
	}
	if _, err := fdPath(closed); !closedErr(err) {
		t.Fatalf("fdPath(closed) = %v, want a closed-file error", err)
	}
	if _, err := readHandle(closed); !closedErr(err) {
		t.Fatalf("readHandle(closed) = %v, want a closed-file error", err)
	}
	if _, _, err := pageCacheClean(closed); !closedErr(err) {
		t.Fatalf("pageCacheClean(closed) = %v, want a closed-file error", err)
	}
	if err := r.recordFile(closed, file); !closedErr(err) {
		t.Fatalf("recordFile(closed) = %v, want a closed-file error", err)
	}

	r.root = missing
	if err := r.snapshot(); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("snapshot of a missing root = %v, want ErrNotExist", err)
	}
	tb.wantErrors(t)
}

// allocated returns the bytes the file at path takes on the disk.
func allocated(t *testing.T, path string) int64 {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		t.Fatal(err)
	}
	return st.Blocks * 512
}

// TestSyncOfAPreallocatedWALCopiesOnlyItsData: the recorder holds its lock,
// and the store's sync, while it copies a synced file. Copying all of a
// preallocated segment at each commit held a Raft shard's commits up until no
// leader kept its term (#3910).
func TestSyncOfAPreallocatedWALCopiesOnlyItsData(t *testing.T) {
	const segment, limit = 64 << 20, 1 << 20
	r, tb, root, image := newRec(t)
	wal := filepath.Join(root, "wal")
	f := openWAL(t, r, waldb.DefaultFS(), wal)
	mustDirSync(t, root)
	if err := f.(waldb.FilePreAllocator).PreAllocate(segment); err != nil {
		t.Fatal(err)
	}
	write(t, f, "first record")
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	tb.wantErrors(t)
	id, err := identity(wal)
	if err != nil {
		t.Fatal(err)
	}
	if n := allocated(t, filepath.Join(image, blobDir, id)); n > limit {
		t.Errorf("the sync of a %d-byte segment with one record wrote %d bytes, want at most %d", segment, n, limit)
	}
	got, ok := restored(t, root, image, "wal")
	if want := "first record"; !ok || len(got) != segment || strings.TrimRight(got, "\x00") != want {
		t.Fatalf("restored %d bytes (%t), want %d that begin with %q and are zero after it", len(got), ok, segment, want)
	}
	if n := allocated(t, wal); n > limit {
		t.Errorf("the restored segment takes %d bytes, want at most %d", n, limit)
	}
}

// TestSyncReplacesTheWholeDurableContent: nothing of an earlier sync shows
// through a hole of a later one.
func TestSyncReplacesTheWholeDurableContent(t *testing.T) {
	_, tb, root, image := newRec(t)
	put(t, root, "a", strings.Repeat("old", 5000))
	mustDirSync(t, root)
	f, err := os.OpenFile(filepath.Join(root, "a"), os.O_RDWR, 0) // #nosec G304 -- test path
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	for _, size := range []int64{0, 9000} {
		if err := f.Truncate(size); err != nil {
			t.Fatal(err)
		}
	}
	if err := fsync.File(f); err != nil {
		t.Fatal(err)
	}
	tb.wantErrors(t)
	if got, ok := restored(t, root, image, "a"); !ok || got != strings.Repeat("\x00", 9000) {
		t.Fatalf("restored %d bytes (%t), want 9000 zeros", len(got), ok)
	}
}

// TestCopySparseKeepsEveryByte copies files with holes before, between and
// after their data, none of it aligned to a block.
func TestCopySparseKeepsEveryByte(t *testing.T) {
	for name, tc := range map[string]struct {
		size int64
		at   []int64
	}{
		"empty":                  {0, nil},
		"hole only":              {300_001, nil},
		"data only":              {4, []int64{0}},
		"data, then a hole":      {300_001, []int64{0}},
		"hole, then data":        {300_001, []int64{299_997}},
		"data between two holes": {300_001, []int64{100_003}},
		"holes between data":     {300_001, []int64{0, 100_003, 200_005, 299_997}},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			src, dst := mustCreate(t, filepath.Join(dir, "src")), mustCreate(t, filepath.Join(dir, "dst"))
			if err := src.Truncate(tc.size); err != nil {
				t.Fatal(err)
			}
			want := make([]byte, tc.size)
			for _, at := range tc.at {
				copy(want[at:], "data")
				if _, err := src.WriteAt([]byte("data"), at); err != nil {
					t.Fatal(err)
				}
			}
			if err := copySparse(dst, src); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(dst.Name())
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("the copy of %d bytes has %d bytes or other content", len(want), len(got))
			}
		})
	}
}

// TestCopySparseReportsFailures: a file it cannot read, and one it cannot write.
func TestCopySparseReportsFailures(t *testing.T) {
	dir := t.TempDir()
	src := mustCreate(t, filepath.Join(dir, "src"))
	write(t, src, "data")
	closed := mustCreate(t, filepath.Join(dir, "closed"))
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := copySparse(closed, src); !errors.Is(err, fs.ErrClosed) {
		t.Errorf("copy to a closed file = %v, want a closed-file error", err)
	}
	if err := copySparse(src, closed); !errors.Is(err, fs.ErrClosed) {
		t.Errorf("copy of a closed file = %v, want a closed-file error", err)
	}
	d, err := os.Open(dir) // #nosec G304 -- test path
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	if err := copySparse(src, d); !errors.Is(err, errors.ErrUnsupported) {
		t.Errorf("copy of a directory = %v, want ErrUnsupported", err)
	}
}

func mustCreate(t *testing.T, path string) *os.File {
	t.Helper()
	f, err := os.Create(path) // #nosec G304 -- test path
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func TestUnobservedOfAMissingRootIsEmpty(t *testing.T) {
	r, tb, root, _ := newRec(t)
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	got, err := r.Unobserved()
	if err != nil || len(got) != 0 {
		t.Fatalf("Unobserved of a missing root = %q, %v; want none", got, err)
	}
	tb.wantErrors(t)
}

func TestUnobservedFailsWithoutTheDurableBlob(t *testing.T) {
	r, tb, root, image := newRec(t)
	put(t, root, "a", "synced")
	blobs := filepath.Join(image, blobDir)
	if err := os.RemoveAll(blobs); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Unobserved(); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Unobserved without the blob = %v, want ErrNotExist", err)
	}
	tb.wantErrors(t)
}

func TestRestoreLogsUnobservedSyncs(t *testing.T) {
	r, tb, root, image := newRec(t)
	put(t, root, "a", "synced")
	mustDirSync(t, root)
	r.mu.Lock()
	r.m.Unobserved = []string{filepath.Join(r.root, "raw")}
	err := r.writeManifest()
	r.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	Restore(tb, root, image)
	if len(tb.logs) != 1 || !strings.Contains(tb.logs[0], "UNOBSERVED SYNC of "+filepath.Join(r.root, "raw")) {
		t.Fatalf("Restore logged %q, want the unobserved sync named", tb.logs)
	}
	data, err := os.ReadFile(filepath.Join(root, "a")) // #nosec G304 -- test path
	if err != nil || string(data) != "synced" {
		t.Fatalf("a = %q, %v after the power loss, want synced", data, err)
	}
}

func TestRestoreFailsOnAMissingRootOrABadImage(t *testing.T) {
	r, tb, root, image := newRec(t)
	tb.wantErrors(t)

	wantFatal(t, tb, "powerloss: restore", func() { Restore(tb, filepath.Join(root, "missing"), image) })

	// A directory listed inside itself is a cycle, not a tree.
	r.mu.Lock()
	r.m.Dirs[r.m.Root] = []entry{{Name: "self", ID: r.m.Root, Dir: true, Mode: 0o700}}
	err := r.writeManifest()
	r.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	wantFatal(t, tb, "reached twice in the image", func() { Restore(tb, root, image) })

	if err := os.WriteFile(filepath.Join(image, manifestName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	wantFatal(t, tb, "powerloss: image", func() { ImageSyncs(tb, image) })
	if err := os.Remove(filepath.Join(image, manifestName)); err != nil {
		t.Fatal(err)
	}
	wantFatal(t, tb, "powerloss: image", func() { ImageSyncs(tb, image) })
}

func TestBuildFailsWhereItCannotMakeAnEntry(t *testing.T) {
	blobs := t.TempDir()
	// A blob that is a directory cannot be read.
	if err := os.Mkdir(filepath.Join(blobs, "dirblob"), 0o700); err != nil {
		t.Fatal(err)
	}
	none := func(string) error { return nil }
	for _, tc := range []struct {
		name    string
		entries []entry
		below   []entry                // the entries of directory D
		pre     func(dir string) error // what the target already holds
	}{
		{"directory over a file", []entry{{Name: "d", ID: "D", Dir: true}}, nil, func(dir string) error {
			return os.WriteFile(filepath.Join(dir, "d"), nil, 0o600)
		}},
		{"file over a directory", []entry{{Name: "f", ID: "F"}}, nil, func(dir string) error {
			return os.Mkdir(filepath.Join(dir, "f"), 0o700)
		}},
		{"hard link over a file", []entry{{Name: "a", ID: "F"}, {Name: "b", ID: "F"}}, nil, func(dir string) error {
			return os.WriteFile(filepath.Join(dir, "b"), nil, 0o600)
		}},
		{"unreadable blob", []entry{{Name: "f", ID: "dirblob"}}, nil, none},
		// D lists the root again: the failure is below the top level.
		{"failure below", []entry{{Name: "d", ID: "D", Dir: true}}, []entry{{Name: "x", ID: "R", Dir: true}}, none},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := tc.pre(dir); err != nil {
				t.Fatal(err)
			}
			m := manifest{Root: "R", Dirs: map[string][]entry{"R": tc.entries, "D": tc.below}}
			rt, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = rt.Close() }()
			b := &builder{m: m, root: rt, blobs: blobs, made: map[string]string{}, dirs: map[string]bool{}}
			if err := b.build(".", "R"); err == nil {
				t.Fatal("build succeeded")
			}
		})
	}
}

// hostFS is filesys.Default before any recorder is installed on it.
var hostFS = filesys.Default

// plainFS hides every optional interface of the FS it holds.
type plainFS struct{ filesys.FS }

// backedFS is a filesys.FS whose names are not host paths: every Create
// opens backing, and the file it returns is not an *os.File. wrap, when not
// nil, wraps that file.
type backedFS struct {
	filesys.FS
	backing string
	wrap    func(filesys.File) filesys.File
}

func (b backedFS) Create(string) (filesys.File, error) {
	f, err := b.FS.Create(b.backing)
	if err != nil {
		return nil, err
	}
	if b.wrap != nil {
		return b.wrap(f), nil
	}
	return struct{ filesys.File }{f}, nil
}

// syncFailFile is a filesys.File whose Sync fails.
type syncFailFile struct{ filesys.File }

func (syncFailFile) Sync() error { return errors.New("sync failed") }

func TestFSWithANilBaseSyncsOnce(t *testing.T) {
	r, tb, root, image := newRec(t)
	f, err := r.FS(nil).Create(filepath.Join(root, "a"))
	if err != nil {
		t.Fatal(err)
	}
	write(t, f, "durable")
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	// filesys.Default is the recorder's own FS after New: a nil base must be
	// the one before, or each sync is recorded twice.
	if n := r.Syncs(); n != 1 {
		t.Fatalf("Syncs = %d after one sync, want 1", n)
	}
	mustDirSync(t, root)
	if got, ok := restored(t, root, image, "a"); !ok || got != "durable" {
		t.Fatalf("a = %q, %v after the power loss, want durable", got, ok)
	}
	tb.wantErrors(t)
}

func TestRecFSOpenReadWriteSyncIsDurable(t *testing.T) {
	r, tb, root, image := newRec(t)
	rfs := r.FS(nil)
	f, err := rfs.OpenReadWrite(filepath.Join(root, "rw"))
	if err != nil {
		t.Fatal(err)
	}
	write(t, f, "synced")
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	write(t, f, " unsynced")
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	d, err := rfs.OpenDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if got, ok := restored(t, root, image, "rw"); !ok || got != "synced" {
		t.Fatalf("rw = %q, %v after the power loss, want synced", got, ok)
	}
	if _, err := rfs.Open(filepath.Join(root, "missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open(missing) = %v, want ErrNotExist", err)
	}
	tb.wantErrors(t)
}

func TestRecFSWithoutOptionalInterfacesRefusesThem(t *testing.T) {
	r, tb, root, _ := newRec(t)
	rfs := r.FS(plainFS{hostFS})
	if rfs.(filesys.HostFS).OnHost() {
		t.Fatal("OnHost = true over a base that does not say so")
	}
	var unsupported *filesys.UnsupportedError
	if _, err := rfs.(filesys.LockFS).Lock(filepath.Join(root, "LOCK")); !errors.As(err, &unsupported) {
		t.Fatalf("Lock over a base without locks = %v, want UnsupportedError", err)
	}
	if _, err := rfs.(filesys.DiskUsageFS).DiskUsage(root); !errors.As(err, &unsupported) {
		t.Fatalf("DiskUsage over a base without it = %v, want UnsupportedError", err)
	}
	tb.wantErrors(t)
}

func TestRecFileSyncFailureIsNoBoundary(t *testing.T) {
	r, tb, root, _ := newRec(t)
	name := filepath.Join(root, "a")
	base := backedFS{FS: hostFS, backing: name, wrap: func(f filesys.File) filesys.File { return syncFailFile{f} }}
	f, err := r.FS(base).Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err == nil || err.Error() != "sync failed" {
		t.Fatalf("Sync = %v, want the base's failure", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if n := r.Syncs(); n != 0 {
		t.Fatalf("Syncs = %d after a failed sync, want 0", n)
	}
	tb.wantErrors(t)
}

func TestRecFileWithoutAHandleIsReported(t *testing.T) {
	r, tb, root, _ := newRec(t)
	base := backedFS{FS: hostFS, backing: filepath.Join(root, "backing")}
	f, err := r.FS(base).Create("not/a/host/path")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	tb.wantErrors(t, "has no handle")
	if n := r.Syncs(); n != 0 {
		t.Fatalf("Syncs = %d for an unrecordable sync, want 0", n)
	}
}

func TestPebbleVFSWithANilBaseIsRecorded(t *testing.T) {
	r, tb, root, image := newRec(t)
	f, err := r.PebbleVFS(nil).Create(filepath.Join(root, "p"), vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatal(err)
	}
	write(t, f, "pebble")
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if n := r.Syncs(); n != 1 {
		t.Fatalf("Syncs = %d after one sync, want 1", n)
	}
	mustDirSync(t, root)
	if got, ok := restored(t, root, image, "p"); !ok || got != "pebble" {
		t.Fatalf("p = %q, %v after the power loss, want pebble", got, ok)
	}
	tb.wantErrors(t)
}

// backedWALFS is a waldb.FS like backedFS: when backing is set every
// OpenFile opens it, and wrap wraps what it opens.
type backedWALFS struct {
	waldb.FS
	backing string
	wrap    func(waldb.File) waldb.File
}

func (b backedWALFS) OpenFile(name string, flag int, perm fs.FileMode) (waldb.File, error) {
	if b.backing != "" {
		name = b.backing
	}
	f, err := b.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return b.wrap(f), nil
}

// plainWALFile hides every optional method of the waldb.File it holds.
type plainWALFile struct{ waldb.File }

// syncFailWALFile is a waldb.File without SyncMetadata whose Sync fails.
type syncFailWALFile struct{ waldb.File }

func (syncFailWALFile) Sync() error { return errors.New("sync failed") }

// metaFailWALFile is a waldb.File whose SyncMetadata fails.
type metaFailWALFile struct{ waldb.File }

func (metaFailWALFile) SyncMetadata() error { return errors.New("sync metadata failed") }

// openWAL opens root/name through a walFS over base.
func openWAL(t *testing.T, r *Recorder, base waldb.FS, name string) waldb.File {
	t.Helper()
	f, err := (&walFS{FS: base, r: r}).OpenFile(name, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func TestWALFileWithoutOptionalMethodsFallsBack(t *testing.T) {
	r, tb, root, image := newRec(t)
	name := filepath.Join(root, "wal")
	f := openWAL(t, r, backedWALFS{FS: waldb.DefaultFS(), wrap: func(f waldb.File) waldb.File { return plainWALFile{f} }}, name)
	write(t, f, "entry")
	// Without SyncMetadata a full sync is the boundary.
	if err := f.(*walFile).SyncMetadata(); err != nil {
		t.Fatal(err)
	}
	if n := r.Syncs(); n != 1 {
		t.Fatalf("Syncs = %d after SyncMetadata, want 1", n)
	}
	// Without PreAllocate the hint is dropped: the size does not change.
	if err := f.(*walFile).PreAllocate(1 << 20); err != nil {
		t.Fatal(err)
	}
	if fi, err := f.Stat(); err != nil || fi.Size() != int64(len("entry")) {
		t.Fatalf("size after a dropped PreAllocate = %v, %v; want %d", fi, err, len("entry"))
	}
	mustDirSync(t, root)
	if got, ok := restored(t, root, image, "wal"); !ok || got != "entry" {
		t.Fatalf("wal = %q, %v after the power loss, want entry", got, ok)
	}
	tb.wantErrors(t)
}

func mustDirSync(t *testing.T, dir string) {
	t.Helper()
	if err := fsync.Dir(dir); err != nil {
		t.Fatal(err)
	}
}

func TestWALFileSyncFailuresAreNoBoundary(t *testing.T) {
	r, tb, root, _ := newRec(t)
	syncFail := openWAL(t, r, backedWALFS{FS: waldb.DefaultFS(), wrap: func(f waldb.File) waldb.File { return syncFailWALFile{f} }},
		filepath.Join(root, "a"))
	if err := syncFail.Sync(); err == nil || err.Error() != "sync failed" {
		t.Fatalf("Sync = %v, want the base's failure", err)
	}
	if err := syncFail.(*walFile).SyncMetadata(); err == nil || err.Error() != "sync failed" {
		t.Fatalf("SyncMetadata falling back to Sync = %v, want the base's failure", err)
	}
	metaFail := openWAL(t, r, backedWALFS{FS: waldb.DefaultFS(), wrap: func(f waldb.File) waldb.File { return metaFailWALFile{f} }},
		filepath.Join(root, "b"))
	if err := metaFail.(*walFile).SyncMetadata(); err == nil || err.Error() != "sync metadata failed" {
		t.Fatalf("SyncMetadata = %v, want the base's failure", err)
	}
	if n := r.Syncs(); n != 0 {
		t.Fatalf("Syncs = %d after failed syncs, want 0", n)
	}
	tb.wantErrors(t)
}

func TestWALFileWithoutAHandleIsReported(t *testing.T) {
	r, tb, root, _ := newRec(t)
	base := backedWALFS{FS: waldb.DefaultFS(), backing: filepath.Join(root, "backing"),
		wrap: func(f waldb.File) waldb.File { return f }}
	f := openWAL(t, r, base, "not/a/host/path")
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	tb.wantErrors(t, "has no handle")
	if n := r.Syncs(); n != 0 {
		t.Fatalf("Syncs = %d for an unrecordable sync, want 0", n)
	}
}

func TestWALFSWithoutDirLockerRefusesLockDir(t *testing.T) {
	r, tb, root, _ := newRec(t)
	w := &walFS{FS: struct{ waldb.FS }{waldb.DefaultFS()}, r: r}
	var unsupported *filesys.UnsupportedError
	if _, err := w.LockDir(root, "LOCK"); !errors.As(err, &unsupported) {
		t.Fatalf("LockDir over a base without it = %v, want UnsupportedError", err)
	}
	if _, err := w.OpenFile(filepath.Join(root, "missing", "x"), os.O_RDONLY, 0); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("OpenFile(missing) = %v, want ErrNotExist", err)
	}
	tb.wantErrors(t)
}
