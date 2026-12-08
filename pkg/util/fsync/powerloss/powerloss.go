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

package powerloss

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"
	"golang.org/x/sys/unix"

	"github.com/jeremyhahn/go-qrdb/internal/fsseam"
	"github.com/jeremyhahn/go-qrdb/internal/fsseam/pebblevfs"
	"github.com/jeremyhahn/go-qrdb/internal/fsseam/walfs"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
)

const (
	// EnvCut names the sync boundary after which a child built with FromEnv
	// kills itself. Zero or unset records without cutting.
	EnvCut = "QRDB_POWERLOSS_CUT"
	// EnvImage names the directory the child keeps the durable image in.
	EnvImage = "QRDB_POWERLOSS_IMAGE"
)

// manifestName and blobDir are the image's layout under imageDir.
const (
	manifestName = "manifest.json"
	blobDir      = "blobs"
)

// recordChunk is the unit recordFile compares a synced file with its blob in,
// and rewrites the blob in.
const recordChunk = 256 << 10

// entry is one durable directory entry.
type entry struct {
	Name string      `json:"name"`
	ID   string      `json:"id"`
	Dir  bool        `json:"dir"`
	Mode fs.FileMode `json:"mode"`
}

// manifest is the durable image's namespace: the root directory's identity
// and, per directory identity, the entries its last sync made durable. File
// contents are the blobs, one per file identity.
type manifest struct {
	Root       string             `json:"root"`
	Dirs       map[string][]entry `json:"dirs"`
	Syncs      int                `json:"syncs"`
	Cut        bool               `json:"cut"`
	Unobserved []string           `json:"unobserved,omitempty"`
}

// Recorder records the durable image of one root. Create it with New or
// FromEnv; its zero value is not usable.
type Recorder struct {
	t        testing.TB
	root     string
	imageDir string
	base     filesys.FS // filesys.Default before New installed the recorder

	mu     sync.Mutex
	m      manifest
	blobs  map[string]bool
	syncs  int
	frozen bool
	cutAt  int
	cutFn  func()
	kill   bool

	chunks       []byte // recordFile's scratch: 3 * recordChunk
	imageWritten int64  // blob bytes recordFile wrote
}

// New starts recording root, which it creates when missing, and takes what
// root holds now as durable. The durable image is kept in imageDir, which
// must lie outside root and is emptied first. New installs the recorder on
// fsync.Dir, fsync.Rename and fsync.File, on filesys.Default and on the
// default Pebble file system, and uninstalls it when the test ends.
func New(t testing.TB, root, imageDir string) *Recorder {
	t.Helper()
	r := &Recorder{t: t, blobs: map[string]bool{}}
	var err error
	if r.root, err = resolveDir(root, true); err != nil {
		t.Fatalf("powerloss: root %s: %v", root, err)
	}
	if r.imageDir, err = resolveDir(imageDir, true); err != nil {
		t.Fatalf("powerloss: image dir %s: %v", imageDir, err)
	}
	if within(r.root, r.imageDir) || within(r.imageDir, r.root) {
		t.Fatalf("powerloss: image dir %s and root %s overlap", r.imageDir, r.root)
	}
	if err := resetImage(r.imageDir); err != nil {
		t.Fatalf("powerloss: %v", err)
	}
	if err := r.snapshot(); err != nil {
		t.Fatalf("powerloss: snapshot %s: %v", r.root, err)
	}

	// The sync observer and the Pebble and WAL file systems are module-
	// internal slots (internal/fsseam): only this module can install them.
	// filesys.Default is the package's existing exported variable; the
	// recorder swaps it for the test and puts it back at cleanup.
	restoreObserver := fsseam.Observer.Set(r)
	r.base = filesys.Default
	filesys.Default = r.FS(r.base)
	restoreVFS := pebblevfs.Default.Set(r.PebbleVFS(vfs.Default))
	restoreWALFS := walfs.Default.Set(r.WALFS())
	t.Cleanup(func() {
		restoreWALFS()
		restoreVFS()
		filesys.Default = r.base
		restoreObserver()
	})
	return r
}

// FromEnv is New for a child process the parent started with Env: root is
// recorded into the image directory EnvImage names and, when EnvCut names a
// boundary n > 0, the child kills itself with SIGKILL right after the n-th
// sync boundary, with the image frozen there. It returns nil, installing
// nothing, when EnvImage is unset, so a child test can skip outside a child.
func FromEnv(t testing.TB, root string) *Recorder {
	t.Helper()
	imageDir := os.Getenv(EnvImage)
	if imageDir == "" {
		return nil
	}
	cut := 0
	if s := os.Getenv(EnvCut); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			t.Fatalf("powerloss: %s=%q is not a boundary number", EnvCut, s)
		}
		cut = n
	}
	r := New(t, root, imageDir)
	if cut > 0 {
		r.mu.Lock()
		r.cutAt, r.kill = cut, true
		r.mu.Unlock()
	}
	return r
}

// Env returns the environment entries that make a child's FromEnv record
// into imageDir and cut after boundary cut (0: no cut).
func Env(imageDir string, cut int) []string {
	return []string{EnvImage + "=" + imageDir, EnvCut + "=" + strconv.Itoa(cut)}
}

// Root returns the recorded root, absolute and with symlinks resolved: the
// form Unobserved names files in.
func (r *Recorder) Root() string { return r.root }

// Syncs returns the number of sync boundaries under root crossed so far,
// counting those after a cut.
func (r *Recorder) Syncs() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.syncs
}

// CutAfter cuts the power right after sync boundary n (counted from New):
// the image freezes there, and fn, when not nil, is called once on the
// goroutine that crossed the boundary, after the recorder's lock is released.
// A boundary already crossed cannot be cut; n <= Syncs() fails the test.
func (r *Recorder) CutAfter(n int, fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n <= r.syncs || r.frozen {
		r.t.Fatalf("powerloss: CutAfter(%d) with %d boundaries already crossed", n, r.syncs)
	}
	r.cutAt, r.cutFn = n, fn
}

// Cut reports whether the image is frozen: a cut boundary was crossed.
func (r *Recorder) Cut() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.frozen
}

// Unobserved returns the files under root that look synced although the
// harness never saw the sync: their content differs from the durable image
// and none of their pages is dirty or under writeback. A raw (*os.File).Sync
// leaves exactly that. The harness drops such bytes as unsynced; this names
// them, so the missing route can be fixed. Background writeback of a page
// older than the kernel's dirty expiry looks the same, so a long-idle file can
// be reported too. The error wraps errors.ErrUnsupported where cachestat(2)
// is not available, or where root's page cache is not visible to it, as on
// overlayfs (a container's /tmp).
func (r *Recorder) Unobserved() ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.unobserved()
}

// DirSynced implements fsync.Observer.
func (r *Recorder) DirSynced(dir string) {
	p, err := resolveDir(dir, false)
	if err != nil {
		r.t.Errorf("powerloss: synced dir %s: %v", dir, err)
		return
	}
	r.dirBoundary(p)
}

// FileSynced implements fsync.Observer.
func (r *Recorder) FileSynced(f *os.File) { r.fileBoundary(f, f.Name()) }

// dirBoundary records a sync of the directory at the resolved path p.
func (r *Recorder) dirBoundary(p string) {
	if !within(r.root, p) {
		return
	}
	r.boundary(func() error { return r.recordDir(p) })
}

// fileBoundary records a sync of the file h is open on; name is the name it
// was opened by, for messages.
func (r *Recorder) fileBoundary(h *os.File, name string) {
	p, err := fdPath(h)
	if err != nil {
		r.t.Errorf("powerloss: synced file %s: %v", name, err)
		return
	}
	if strings.HasSuffix(p, " (deleted)") || !within(r.root, p) {
		return
	}
	fi, err := h.Stat()
	if err != nil {
		r.t.Errorf("powerloss: synced file %s: %v", p, err)
		return
	}
	if fi.IsDir() {
		r.dirBoundary(p)
		return
	}
	r.boundary(func() error { return r.recordFile(h, p) })
}

// boundary counts one sync boundary under root and, unless the image is
// frozen, records it and writes the manifest. At the cut boundary it freezes
// the image and either kills the process or calls the cut function.
func (r *Recorder) boundary(record func() error) {
	r.mu.Lock()
	r.syncs++
	if r.frozen {
		r.mu.Unlock()
		return
	}
	if err := record(); err != nil {
		r.t.Errorf("powerloss: boundary %d: %v", r.syncs, err)
	}
	r.m.Syncs = r.syncs
	var fn func()
	if r.cutAt > 0 && r.syncs == r.cutAt {
		r.frozen, r.m.Cut = true, true
		fn = r.cutFn
		if r.kill {
			if u, err := r.unobserved(); err == nil {
				r.m.Unobserved = u
			}
		}
	}
	if err := r.writeManifest(); err != nil {
		r.t.Errorf("powerloss: boundary %d: %v", r.syncs, err)
	}
	if r.frozen && r.kill {
		// The lock is held: no other goroutine records past the cut while
		// the signal is on its way.
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	}
	r.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// snapshot takes everything under root as durable.
func (r *Recorder) snapshot() error {
	id, err := identity(r.root)
	if err != nil {
		return err
	}
	r.m = manifest{Root: id, Dirs: map[string][]entry{}}
	err = filepath.WalkDir(r.root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			return r.recordDir(p)
		case d.Type().IsRegular():
			f, err := os.Open(p) // #nosec G304 -- a test's own directory
			if err != nil {
				return err
			}
			err = r.recordFile(f, p)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	return r.writeManifest()
}

// recordDir makes the entries of the directory at p, as they stand now, its
// durable entries.
func (r *Recorder) recordDir(p string) error {
	id, err := identity(p)
	if err != nil {
		return err
	}
	des, err := os.ReadDir(p)
	if err != nil {
		return err
	}
	entries := make([]entry, 0, len(des))
	for _, de := range des {
		if !de.IsDir() && !de.Type().IsRegular() {
			continue // only files and directories are modelled
		}
		child := filepath.Join(p, de.Name())
		cid, err := identity(child)
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed since the listing
		}
		if err != nil {
			return err
		}
		fi, err := os.Lstat(child)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		entries = append(entries, entry{Name: de.Name(), ID: cid, Dir: fi.IsDir(), Mode: fi.Mode().Perm()})
	}
	r.m.Dirs[id] = entries
	return nil
}

// recordFile makes the bytes the file h is open on holds now its durable
// content. p is a path to it, for messages.
func (r *Recorder) recordFile(h *os.File, p string) error {
	id, err := fileIdentity(h)
	if err != nil {
		return err
	}
	src, err := openHandle(h)
	if err != nil {
		return fmt.Errorf("read %s: %w", p, err)
	}
	err = r.updateBlob(src, p, id)
	if cerr := src.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	r.blobs[id] = true
	return nil
}

// updateBlob makes the blob of the file identity id hold what src, the file
// at p, holds now. It compares the two a chunk at a time and writes only the
// chunks that differ; a chunk of zeros past the blob's end is not written
// either, since the final truncate extends the blob with zeros. r.mu is held.
//
// A WAL segment is preallocated (a raft shard's is 64 MiB) and synced after
// every append. Rewriting its whole blob at each of those syncs wrote about
// 1.5 GiB per raft node boot, under r.mu, so that every other sync in the
// process waited behind it: with the power-loss cuts running side by side,
// the disk saturated and a raft leader's first commit, which waits on its WAL
// sync, missed the shard readiness budget.
func (r *Recorder) updateBlob(src *os.File, p, id string) error {
	flag := os.O_RDWR | os.O_CREATE
	if !r.blobs[id] {
		flag |= os.O_TRUNC
	}
	dst, err := os.OpenFile(filepath.Join(r.imageDir, blobDir, id), flag, 0o600) // #nosec G304 -- the recorder's own image
	if err != nil {
		return fmt.Errorf("record %s: %w", p, err)
	}
	err = r.copyChanged(dst, src, p)
	if cerr := dst.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("record %s: %w", p, cerr)
	}
	return err
}

// copyChanged is updateBlob's copy from src, the file at p, into the blob
// dst. r.mu is held.
func (r *Recorder) copyChanged(dst, src *os.File, p string) error {
	fi, err := dst.Stat()
	if err != nil {
		return fmt.Errorf("record %s: %w", p, err)
	}
	blobSize := fi.Size()
	if r.chunks == nil {
		r.chunks = make([]byte, 3*recordChunk)
	}
	now, was, zero := r.chunks[:recordChunk], r.chunks[recordChunk:2*recordChunk], r.chunks[2*recordChunk:]
	var off int64
	for {
		n, rerr := src.ReadAt(now, off)
		if n > 0 {
			if err := r.writeChunk(dst, now[:n], was[:n], zero[:n], off, blobSize); err != nil {
				return fmt.Errorf("record %s: %w", p, err)
			}
			off += int64(n)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return fmt.Errorf("read %s: %w", p, rerr)
		}
	}
	if off != blobSize {
		if err := dst.Truncate(off); err != nil {
			return fmt.Errorf("record %s: %w", p, err)
		}
	}
	return nil
}

// writeChunk writes chunk, the synced file's bytes at off, into the blob dst
// unless the blob already holds them there; was is a scratch buffer of the
// chunk's length, and zero a buffer of zeros of that length.
func (r *Recorder) writeChunk(dst *os.File, chunk, was, zero []byte, off, blobSize int64) error {
	if off >= blobSize {
		if bytes.Equal(chunk, zero) {
			return nil // the final truncate extends the blob with these zeros
		}
	} else {
		m, err := dst.ReadAt(was, off)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if m == len(chunk) && bytes.Equal(chunk, was) {
			return nil
		}
	}
	if _, err := dst.WriteAt(chunk, off); err != nil {
		return err
	}
	r.imageWritten += int64(len(chunk))
	return nil
}

// unobserved implements Unobserved; r.mu is held.
func (r *Recorder) unobserved() ([]string, error) {
	var out []string
	var unknown, told int
	err := filepath.WalkDir(r.root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		f, err := os.Open(p) // #nosec G304 -- a test's own directory
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		id, err := fileIdentity(f)
		if err != nil {
			return err
		}
		now, err := readHandle(f)
		if err != nil {
			return err
		}
		durable, err := r.blob(id)
		if err != nil {
			return err
		}
		if string(now) == string(durable) {
			return nil
		}
		clean, known, err := pageCacheClean(f)
		if err != nil {
			return err
		}
		if !known {
			unknown++
			return nil
		}
		told++
		if clean {
			out = append(out, p)
		}
		return nil
	})
	if err == nil && unknown > 0 && told == 0 {
		err = fmt.Errorf("powerloss: the page cache of %s is not visible (overlayfs?): %w", r.root, errors.ErrUnsupported)
	}
	return out, err
}

// blob returns the durable content of the file identity id: empty when it was
// never synced.
func (r *Recorder) blob(id string) ([]byte, error) {
	if !r.blobs[id] {
		return nil, nil
	}
	return os.ReadFile(filepath.Join(r.imageDir, blobDir, id)) // #nosec G304 -- the recorder's own image
}

// writeManifest writes the manifest by rename, so a reader never sees half of
// one. No fsync: a SIGKILL keeps it, and that is the only crash it outlives.
func (r *Recorder) writeManifest() error {
	data, err := json.Marshal(&r.m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(r.imageDir, manifestName+".tmp")
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(r.imageDir, manifestName))
}

// ImageSyncs returns the number of sync boundaries the image in imageDir
// records: every boundary a run without a cut crossed, or the cut boundary.
func ImageSyncs(t testing.TB, imageDir string) int {
	t.Helper()
	return readManifest(t, imageDir).Syncs
}

// Restore replaces what root holds with the durable image in imageDir, as a
// power loss at the image's last boundary would leave it. Files the recorder
// in the child found synced behind its back are logged (see Unobserved).
func Restore(t testing.TB, root, imageDir string) {
	t.Helper()
	m := readManifest(t, imageDir)
	for _, p := range m.Unobserved {
		t.Logf("powerloss: UNOBSERVED SYNC of %s: synced outside fsync.File/Dir/Rename and the recorder's file systems; its bytes are dropped as unsynced", p)
	}
	des, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("powerloss: restore %s: %v", root, err)
	}
	for _, de := range des {
		if err := os.RemoveAll(filepath.Join(root, de.Name())); err != nil {
			t.Fatalf("powerloss: restore %s: %v", root, err)
		}
	}
	b := &builder{m: m, blobs: filepath.Join(imageDir, blobDir), made: map[string]string{}, dirs: map[string]bool{}}
	if err := b.build(root, m.Root); err != nil {
		t.Fatalf("powerloss: restore %s: %v", root, err)
	}
}

// builder materialises a manifest under a directory.
type builder struct {
	m     manifest
	blobs string
	made  map[string]string // file identity -> first path made, for hard links
	dirs  map[string]bool   // directory identities made, against cycles
}

// build fills dir with the durable entries of the directory identity id.
func (b *builder) build(dir, id string) error {
	if b.dirs[id] {
		return fmt.Errorf("directory %s reached twice in the image", dir)
	}
	b.dirs[id] = true
	entries := append([]entry(nil), b.m.Dirs[id]...)
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	for _, e := range entries {
		p := filepath.Join(dir, e.Name)
		if e.Dir {
			if err := os.Mkdir(p, e.Mode|0o700); err != nil {
				return err
			}
			if err := b.build(p, e.ID); err != nil {
				return err
			}
			continue
		}
		if first, ok := b.made[e.ID]; ok {
			if err := os.Link(first, p); err != nil {
				return err
			}
			continue
		}
		data, err := os.ReadFile(filepath.Join(b.blobs, e.ID)) // #nosec G304 -- the recorder's own image
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if err := os.WriteFile(p, data, e.Mode|0o600); err != nil {
			return err
		}
		b.made[e.ID] = p
	}
	return nil
}

// readManifest reads the manifest in imageDir, failing the test without one.
func readManifest(t testing.TB, imageDir string) manifest {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(imageDir, manifestName)) // #nosec G304 -- the test's own image
	if err != nil {
		t.Fatalf("powerloss: image %s: %v", imageDir, err)
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("powerloss: image %s: %v", imageDir, err)
	}
	return m
}

// resetImage empties imageDir and makes its blob directory.
func resetImage(imageDir string) error {
	for _, name := range []string{manifestName, manifestName + ".tmp", blobDir} {
		if err := os.RemoveAll(filepath.Join(imageDir, name)); err != nil {
			return err
		}
	}
	return os.Mkdir(filepath.Join(imageDir, blobDir), 0o700)
}

// resolveDir returns dir absolute with symlinks resolved, creating it first
// when create is set.
func resolveDir(dir string, create bool) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if create {
		if err := os.MkdirAll(abs, 0o750); err != nil {
			return "", err
		}
	}
	return filepath.EvalSymlinks(abs)
}

// within reports whether p is root or lies below it; both are clean,
// absolute paths.
func within(root, p string) bool {
	return p == root || strings.HasPrefix(p, root+string(filepath.Separator))
}

// identity names the file or directory at p by device, inode and birth time:
// a new file that reuses a freed inode is a different file.
func identity(p string) (string, error) {
	var st unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, p, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_INO|unix.STATX_BTIME, &st); err != nil {
		return "", &fs.PathError{Op: "statx", Path: p, Err: err}
	}
	return statxID(&st), nil
}

// fileIdentity is identity for an open file.
func fileIdentity(h *os.File) (string, error) {
	var st unix.Statx_t
	var serr error
	if err := control(h, func(fd int) {
		serr = unix.Statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_INO|unix.STATX_BTIME, &st)
	}); err != nil {
		return "", err
	}
	if serr != nil {
		return "", &fs.PathError{Op: "statx", Path: h.Name(), Err: serr}
	}
	return statxID(&st), nil
}

// statxID formats an identity. A file system without birth times falls back
// to the inode alone.
func statxID(st *unix.Statx_t) string {
	id := fmt.Sprintf("%d.%d-%d", st.Dev_major, st.Dev_minor, st.Ino)
	if st.Mask&unix.STATX_BTIME != 0 {
		id += fmt.Sprintf("-%d.%09d", st.Btime.Sec, st.Btime.Nsec)
	}
	return id
}

// control runs fn on h's descriptor.
func control(h *os.File, fn func(fd int)) error {
	rc, err := h.SyscallConn()
	if err != nil {
		return err
	}
	return rc.Control(func(fd uintptr) { fn(int(fd)) })
}

// fdPath returns the path h is open on now, following renames, from
// /proc/self/fd. A file unlinked since has " (deleted)" appended.
func fdPath(h *os.File) (string, error) {
	var p string
	var lerr error
	if err := control(h, func(fd int) {
		p, lerr = os.Readlink("/proc/self/fd/" + strconv.Itoa(fd))
	}); err != nil {
		return "", err
	}
	return p, lerr
}

// readHandle returns all the bytes of the file h is open on, through a fresh
// read-only open of /proc/self/fd, so a write-only handle and a renamed file
// both read.
func readHandle(h *os.File) ([]byte, error) {
	var data []byte
	var rerr error
	if err := control(h, func(fd int) {
		data, rerr = os.ReadFile("/proc/self/fd/" + strconv.Itoa(fd))
	}); err != nil {
		return nil, err
	}
	return data, rerr
}

// openHandle opens the file h is open on read-only, through /proc/self/fd as
// readHandle does.
func openHandle(h *os.File) (*os.File, error) {
	var f *os.File
	var oerr error
	if err := control(h, func(fd int) {
		f, oerr = os.Open("/proc/self/fd/" + strconv.Itoa(fd))
	}); err != nil {
		return nil, err
	}
	return f, oerr
}

// pageCacheClean reports whether none of h's cached pages is dirty or under
// writeback. known is false when h has no page in this file's cache at all,
// which is what an overlayfs file shows (its pages are the backing file's),
// and what a non-empty file whose pages were all evicted shows: either way
// nothing can be told from it.
func pageCacheClean(h *os.File) (clean, known bool, err error) {
	var st unix.Cachestat_t
	var cerr error
	if err := control(h, func(fd int) {
		cerr = unix.Cachestat(uint(fd), &unix.CachestatRange{}, &st, 0)
	}); err != nil {
		return false, false, err
	}
	if errors.Is(cerr, unix.ENOSYS) || errors.Is(cerr, unix.EPERM) || errors.Is(cerr, unix.EOPNOTSUPP) {
		return false, false, fmt.Errorf("powerloss: cachestat: %w (%w)", errors.ErrUnsupported, cerr)
	}
	if cerr != nil {
		return false, false, cerr
	}
	if st.Cache == 0 {
		return false, false, nil
	}
	return st.Dirty == 0 && st.Writeback == 0, true, nil
}
