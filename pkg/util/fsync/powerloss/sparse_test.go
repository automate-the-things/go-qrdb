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
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// mustOpen opens the existing file at path with flag until the test ends.
func mustOpen(t *testing.T, path string, flag int) *os.File {
	t.Helper()
	f, err := openIn(filepath.Dir(path), filepath.Base(path), flag)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// mustPut makes the file dir/name with data and returns its path.
func mustPut(t *testing.T, dir, name, data string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// pathHandle opens path with O_PATH: the handle has a status, but no data can
// be sought or read through it.
func pathHandle(t *testing.T, path string) *os.File {
	t.Helper()
	fd, err := unix.Open(path, unix.O_PATH|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	f := os.NewFile(uintptr(fd), path)
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// notDir reports whether err says that a path is not a directory. os.OpenRoot
// has no typed error for it.
func notDir(err error) bool {
	return err != nil && strings.Contains(err.Error(), unix.ENOTDIR.Error())
}

// wantFile fails t unless the file at path holds exactly want.
func wantFile(t *testing.T, path string, want []byte) {
	t.Helper()
	f, err := openIn(filepath.Dir(path), filepath.Base(path), os.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	got, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s holds %d bytes, want %d, or its content differs", path, len(got), len(want))
	}
}

// wantDenied runs fn, which needs a permission the test took away, and fails t
// unless it stopped on a Fatalf of c with sub and the kernel's refusal. The
// superuser is refused nothing: for it, fn has to end without a Fatalf.
func wantDenied(t *testing.T, c *captureTB, sub string, fn func()) {
	t.Helper()
	if os.Geteuid() == 0 {
		fn()
		return
	}
	wantFatal(t, c, sub, func() {
		defer func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			if len(c.fatals) == 1 && !strings.Contains(c.fatals[0], unix.EACCES.Error()) {
				t.Errorf("fatal = %q, want %q in it", c.fatals[0], unix.EACCES.Error())
			}
		}()
		fn()
	})
}

// TestCopyHandleReadsAWriteOnlyFile: the copy reads through a handle that can
// only write, from the start of the file, and leaves the handle's offset.
func TestCopyHandleReadsAWriteOnlyFile(t *testing.T) {
	const size = 300_001
	for name, at := range map[string]int64{
		"only a hole":       -1,
		"data after a hole": 200_005,
		"data, then a hole": 0,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			h := mustOpen(t, mustPut(t, dir, "src", ""), os.O_WRONLY)
			if err := h.Truncate(size); err != nil {
				t.Fatal(err)
			}
			want := make([]byte, size)
			if at >= 0 {
				copy(want[at:], "data")
				if _, err := h.WriteAt([]byte("data"), at); err != nil {
					t.Fatal(err)
				}
			}
			const offset = 7
			if _, err := h.Seek(offset, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			dst := mustCreate(t, filepath.Join(dir, "dst"))
			if err := copyHandle(dst, h); err != nil {
				t.Fatal(err)
			}
			wantFile(t, dst.Name(), want)
			if pos, err := h.Seek(0, io.SeekCurrent); err != nil || pos != offset {
				t.Errorf("offset of the handle after the copy = %d, %v; want %d", pos, err, offset)
			}
		})
	}
}

// TestCopyHandleReportsAHandleItCannotOpen: a closed handle, no handle, and
// one on a socket, which has no file to open. The target stays empty.
func TestCopyHandleReportsAHandleItCannotOpen(t *testing.T) {
	dir := t.TempDir()
	closed := mustCreate(t, filepath.Join(dir, "closed"))
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	socket, peer := os.NewFile(uintptr(pair[0]), "socket"), os.NewFile(uintptr(pair[1]), "peer")
	defer func() { _, _ = socket.Close(), peer.Close() }()

	dst := mustCreate(t, filepath.Join(dir, "dst"))
	if err := copyHandle(dst, closed); !closedErr(err) {
		t.Errorf("copy of a closed handle = %v, want a closed-file error", err)
	}
	if err := copyHandle(dst, nil); !errors.Is(err, os.ErrInvalid) {
		t.Errorf("copy of no handle = %v, want ErrInvalid", err)
	}
	if err := copyHandle(dst, socket); !errors.Is(err, unix.ENXIO) {
		t.Errorf("copy of a socket = %v, want ENXIO", err)
	}
	wantFile(t, dst.Name(), nil)
}

// TestCopySparseReportsAHandleForTheWrongDirection: a source that cannot be
// sought or read and a target that cannot be written or cut are errors.
func TestCopySparseReportsAHandleForTheWrongDirection(t *testing.T) {
	dir := t.TempDir()
	data := mustPut(t, dir, "data", "data")
	hole := mustCreate(t, filepath.Join(dir, "hole"))
	if err := hole.Truncate(300_001); err != nil {
		t.Fatal(err)
	}

	dst := mustCreate(t, filepath.Join(dir, "dst"))
	if err := copySparse(dst, pathHandle(t, data)); !errors.Is(err, unix.EBADF) {
		t.Errorf("copy of a handle without data access = %v, want EBADF", err)
	}
	if err := copySparse(dst, mustOpen(t, data, os.O_WRONLY)); !errors.Is(err, unix.EBADF) {
		t.Errorf("copy of a write-only file = %v, want EBADF", err)
	}
	wantFile(t, dst.Name(), nil)

	readOnly := mustOpen(t, mustPut(t, dir, "readonly", ""), os.O_RDONLY)
	if err := copySparse(readOnly, mustOpen(t, data, os.O_RDONLY)); !errors.Is(err, unix.EBADF) {
		t.Errorf("copy of data to a read-only file = %v, want EBADF", err)
	}
	// Nothing is written for a hole: the size is what fails.
	if err := copySparse(readOnly, hole); !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.EBADF) {
		t.Errorf("copy of a hole to a read-only file = %v, want EINVAL or EBADF", err)
	}
	wantFile(t, readOnly.Name(), nil)
}

// TestCopySparseOfAFileCutShortDuringTheCopy cuts the source once the copy has
// begun to write. The target ends with exactly the bytes the source kept. A
// copy that ended before the cut holds the whole file, and is tried again.
func TestCopySparseOfAFileCutShortDuringTheCopy(t *testing.T) {
	const kept, attempts = 5000, 100
	dir := t.TempDir()
	want := bytes.Repeat([]byte("0123456789abcde"), 1<<20)
	src := mustCreate(t, filepath.Join(dir, "src"))
	for range attempts {
		if _, err := src.WriteAt(want, 0); err != nil {
			t.Fatal(err)
		}
		dst := mustCreate(t, filepath.Join(dir, "dst"))
		cut, done := make(chan error, 1), make(chan struct{})
		go func() {
			for {
				fi, err := dst.Stat()
				if err != nil {
					cut <- err
					return
				}
				if fi.Size() > 0 {
					cut <- src.Truncate(kept)
					return
				}
				select {
				case <-done:
					cut <- nil
					return
				default:
				}
			}
		}()
		err := copySparse(dst, src)
		close(done)
		if cerr := <-cut; cerr != nil {
			t.Fatal(cerr)
		}
		if err != nil {
			t.Fatalf("copy of a file cut short = %v", err)
		}
		fi, err := dst.Stat()
		if err != nil {
			t.Fatal(err)
		}
		if fi.Size() == int64(len(want)) {
			wantFile(t, dst.Name(), want)
			continue
		}
		wantFile(t, dst.Name(), want[:kept])
		return
	}
	t.Fatalf("no copy of %d was cut short", attempts)
}

// TestOpenInStaysInItsDirectory: a file it makes is the owner's alone; a
// directory is not opened for writing, a link out of the directory is not
// followed, and a directory that is a file is an error.
func TestOpenInStaysInItsDirectory(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "dir")
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	outside := mustPut(t, base, "outside", "kept")
	if err := os.Symlink(filepath.Join("..", "outside"), filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	const flag = os.O_WRONLY | os.O_CREATE | os.O_TRUNC

	f, err := openIn(dir, "new", flag)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if fi, err := f.Stat(); err != nil || fi.Mode().Perm()&0o077 != 0 {
		t.Errorf("new file = %v, %v; want no access for group and others", fi, err)
	}
	for _, tc := range []struct {
		dir, name, want string
	}{
		{dir, "sub", unix.EISDIR.Error()},
		{dir, "link", "escapes"},
		{outside, "x", unix.ENOTDIR.Error()},
		{filepath.Join(base, "missing"), "x", unix.ENOENT.Error()},
	} {
		f, err := openIn(tc.dir, tc.name, flag)
		if err == nil {
			_ = f.Close()
			t.Errorf("openIn(%s, %s) succeeded", tc.dir, tc.name)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("openIn(%s, %s) = %v, want %q", tc.dir, tc.name, err, tc.want)
		}
	}
	wantFile(t, outside, []byte("kept"))
}

// TestRecordFileFailsWhereTheBlobIsADirectory: the sync is not recorded, so the
// image does not claim the file's content.
func TestRecordFileFailsWhereTheBlobIsADirectory(t *testing.T) {
	r, tb, root, image := newRec(t)
	p := mustPut(t, root, "a", "data")
	id, err := identity(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(image, blobDir, id), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := r.recordFile(mustOpen(t, p, os.O_RDONLY), p); !errors.Is(err, unix.EISDIR) {
		t.Fatalf("recordFile over a directory = %v, want EISDIR", err)
	}
	if r.blobs[id] {
		t.Error("the image claims the content of a file it could not record")
	}
	tb.wantErrors(t)
}

// TestRestoredFileFailsOnABlobItCannotOpen: only a blob that does not exist
// means a file that was never synced. One that leads out of the image, or an
// image whose blob directory is a file, is an error.
func TestRestoredFileFailsOnABlobItCannotOpen(t *testing.T) {
	base := t.TempDir()
	for _, d := range []string{"root", "blobs"} {
		if err := os.Mkdir(filepath.Join(base, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	outside := mustPut(t, base, "outside", "not of the image")
	if err := os.Symlink(filepath.Join("..", "outside"), filepath.Join(base, "blobs", "link")); err != nil {
		t.Fatal(err)
	}
	rt, err := os.OpenRoot(filepath.Join(base, "root"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt.Close() }()

	b := &builder{root: rt, blobs: filepath.Join(base, "blobs")}
	if err := b.file("never", entry{Name: "never", ID: "none"}); err != nil {
		t.Errorf("a file without a blob = %v, want it restored empty", err)
	}
	if err := b.file("link", entry{Name: "link", ID: "link"}); err == nil || errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a blob outside the image = %v, want an error that is not ErrNotExist", err)
	}
	b.blobs = outside
	if err := b.file("nodir", entry{Name: "nodir", ID: "x"}); !notDir(err) {
		t.Errorf("a blob directory that is a file = %v, want it refused as no directory", err)
	}
	for _, name := range []string{"never", "link", "nodir"} {
		wantFile(t, filepath.Join(base, "root", name), nil)
	}
}

// TestPageCacheCleanReportsAHandleWithoutDataAccess: a failed query is an
// error, not an unknown state.
func TestPageCacheCleanReportsAHandleWithoutDataAccess(t *testing.T) {
	p := mustPut(t, t.TempDir(), "a", "data")
	want := error(unix.EBADF)
	if _, _, err := pageCacheClean(mustOpen(t, p, os.O_RDONLY)); errors.Is(err, errors.ErrUnsupported) {
		want = errors.ErrUnsupported // this kernel answers no query at all
	}
	if clean, known, err := pageCacheClean(pathHandle(t, p)); clean || known || !errors.Is(err, want) {
		t.Fatalf("pageCacheClean = %t, %t, %v; want false, false, %v", clean, known, err, want)
	}
}

// TestResolveDirWithoutAWorkingDirectory: a relative path has no absolute form
// once the working directory is removed.
func TestResolveDirWithoutAWorkingDirectory(t *testing.T) {
	gone := filepath.Join(t.TempDir(), "gone")
	if err := os.Mkdir(gone, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(gone)
	if err := os.Remove(gone); err != nil {
		t.Fatal(err)
	}
	if p, err := resolveDir("image"); !errors.Is(err, fs.ErrNotExist) || p != "" {
		t.Fatalf("resolveDir = %q, %v; want ErrNotExist", p, err)
	}
}

// TestNewRefusesAnImageItCannotEmpty: an old manifest that cannot be removed
// stops the recorder, and stays.
func TestNewRefusesAnImageItCannotEmpty(t *testing.T) {
	base := t.TempDir()
	image := filepath.Join(base, "image")
	if err := os.Mkdir(image, 0o700); err != nil {
		t.Fatal(err)
	}
	old := mustPut(t, image, manifestName, "old")
	dir := mustOpen(t, image, os.O_RDONLY)
	if err := dir.Chmod(0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Chmod(0o700) })
	if err := resetImage(image); errors.Is(err, fs.ErrPermission) != (os.Geteuid() != 0) {
		t.Errorf("resetImage = %v, want it denied to everyone but the superuser", err)
	}
	tb := &captureTB{TB: t}
	wantDenied(t, tb, manifestName, func() { New(tb, filepath.Join(base, "root"), image) })
	if os.Geteuid() != 0 {
		wantFile(t, old, []byte("old"))
	}
}

// TestNewRefusesARootItCannotRead: a file under the root that cannot be read
// has no durable state to start from.
func TestNewRefusesARootItCannotRead(t *testing.T) {
	base := t.TempDir()
	root, image := filepath.Join(base, "root"), filepath.Join(base, "image")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(mustPut(t, root, "secret", "data"), 0); err != nil {
		t.Fatal(err)
	}
	tb := &captureTB{TB: t}
	wantDenied(t, tb, "powerloss: snapshot", func() { New(tb, root, image) })
	if _, err := os.Stat(filepath.Join(image, manifestName)); (err == nil) != (os.Geteuid() == 0) {
		t.Errorf("manifest of the refused root: %v", err)
	}
}

// TestSnapshotOfARootThatIsAFile: a root replaced by a file is an error.
func TestSnapshotOfARootThatIsAFile(t *testing.T) {
	r := &Recorder{root: mustPut(t, t.TempDir(), "file", "x"), imageDir: t.TempDir()}
	if err := r.snapshot(); !notDir(err) {
		t.Fatalf("snapshot of a file = %v, want it refused as no directory", err)
	}
}
