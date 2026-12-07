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
	"io"
	"io/fs"
	"os"

	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"

	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// FS returns base with every file and directory sync reported to r. A nil
// base is filesys.Default as it stood before New: the one after is r's own,
// and wrapping it again would record every sync twice.
//
// The recorder reads a synced file's bytes from the disk, not through base,
// so base may be an encrypting FS: the image holds the ciphertext, as a disk
// would.
func (r *Recorder) FS(base filesys.FS) filesys.FS {
	if base == nil {
		base = r.base
	}
	return &recFS{FS: base, r: r}
}

// PebbleVFS returns base, for Pebble, with every file and directory sync
// reported to r. A nil base is vfs.Default. Pebble's partial syncs (SyncData,
// SyncTo) become full syncs, which is what each is on a power loss that keeps
// the synced bytes.
func (r *Recorder) PebbleVFS(base vfs.FS) vfs.FS {
	if base == nil {
		base = vfs.Default
	}
	return pebblestore.VFS(r.FS(pebblestore.FromVFS(base)))
}

// WALFS returns go-quicraft's production WAL file system with every file and
// directory sync reported to r, for waldb.WithFS.
func (r *Recorder) WALFS() waldb.FS {
	return &walFS{FS: waldb.DefaultFS(), r: r}
}

// recFS is a filesys.FS reporting syncs to a Recorder.
type recFS struct {
	filesys.FS
	r *Recorder
}

var (
	_ filesys.HostFS      = (*recFS)(nil)
	_ filesys.LockFS      = (*recFS)(nil)
	_ filesys.DiskUsageFS = (*recFS)(nil)
)

func (f *recFS) Create(name string) (filesys.File, error) {
	return f.wrap(name)(f.FS.Create(name))
}

func (f *recFS) Open(name string) (filesys.File, error) {
	return f.wrap(name)(f.FS.Open(name))
}

func (f *recFS) OpenReadWrite(name string) (filesys.File, error) {
	return f.wrap(name)(f.FS.OpenReadWrite(name))
}

func (f *recFS) OpenDir(name string) (filesys.File, error) {
	return f.wrap(name)(f.FS.OpenDir(name))
}

// OnHost reports what the base reports.
func (f *recFS) OnHost() bool {
	h, ok := f.FS.(filesys.HostFS)
	return ok && h.OnHost()
}

// Lock forwards to the base's lock.
func (f *recFS) Lock(name string) (io.Closer, error) {
	l, ok := f.FS.(filesys.LockFS)
	if !ok {
		return nil, &filesys.UnsupportedError{Op: "lock"}
	}
	return l.Lock(name)
}

// DiskUsage forwards to the base's disk usage.
func (f *recFS) DiskUsage(path string) (filesys.DiskUsage, error) {
	d, ok := f.FS.(filesys.DiskUsageFS)
	if !ok {
		return filesys.DiskUsage{}, &filesys.UnsupportedError{Op: "disk usage"}
	}
	return d.DiskUsage(path)
}

// wrap returns a function pairing the file opened by name with the handle
// the recorder reads it through at a sync: the file itself when it is an
// *os.File, otherwise a read-only open of name taken now, so it stays on the
// same inode across a rename.
func (f *recFS) wrap(name string) func(filesys.File, error) (filesys.File, error) {
	return func(file filesys.File, err error) (filesys.File, error) {
		if err != nil {
			return nil, err
		}
		rf := &recFile{File: file, r: f.r}
		if osf, ok := file.(*os.File); ok {
			rf.handle = osf
			return rf, nil
		}
		if h, herr := os.Open(name); herr == nil { // #nosec G304 -- a name the caller just opened
			rf.handle, rf.shadow = h, true
		}
		return rf, nil
	}
}

// recFile is a filesys.File reporting its syncs to a Recorder.
type recFile struct {
	filesys.File
	r      *Recorder
	handle *os.File // read through at a sync; nil when none could be opened
	shadow bool     // handle is the recorder's own, closed with the file
}

// Sync syncs the file and reports the boundary.
func (f *recFile) Sync() error {
	if err := f.File.Sync(); err != nil {
		return err
	}
	if f.handle == nil {
		f.r.t.Errorf("powerloss: a synced file has no handle to read it through; its sync is not recorded")
		return nil
	}
	f.r.fileBoundary(f.handle, f.handle.Name())
	return nil
}

// Close closes the file and the shadow handle.
func (f *recFile) Close() error {
	err := f.File.Close()
	if f.shadow {
		_ = f.handle.Close()
	}
	return err
}

// walFS is a waldb.FS reporting syncs to a Recorder.
type walFS struct {
	waldb.FS
	r *Recorder
}

var _ waldb.DirLocker = (*walFS)(nil)

func (f *walFS) OpenFile(name string, flag int, perm fs.FileMode) (waldb.File, error) {
	return f.wrap(name)(f.FS.OpenFile(name, flag, perm))
}

func (f *walFS) Open(name string) (waldb.File, error) {
	return f.wrap(name)(f.FS.Open(name))
}

// LockDir forwards to the base's directory lock.
func (f *walFS) LockDir(dir, name string) (io.Closer, error) {
	l, ok := f.FS.(waldb.DirLocker)
	if !ok {
		return nil, &filesys.UnsupportedError{Op: "lock"}
	}
	return l.LockDir(dir, name)
}

// wrap returns a function pairing the WAL file opened by name with a shadow
// handle opened on name now.
func (f *walFS) wrap(name string) func(waldb.File, error) (waldb.File, error) {
	return func(file waldb.File, err error) (waldb.File, error) {
		if err != nil {
			return nil, err
		}
		wf := &walFile{File: file, r: f.r}
		if h, herr := os.Open(name); herr == nil { // #nosec G304 -- a name the caller just opened
			wf.handle = h
		}
		return wf, nil
	}
}

// walFile is a waldb.File reporting its syncs to a Recorder.
type walFile struct {
	waldb.File
	r      *Recorder
	handle *os.File
}

// Sync syncs the file and reports the boundary.
func (f *walFile) Sync() error {
	if err := f.File.Sync(); err != nil {
		return err
	}
	f.report()
	return nil
}

// SyncMetadata syncs a directory handle's entries and reports the boundary.
func (f *walFile) SyncMetadata() error {
	if s, ok := f.File.(interface{ SyncMetadata() error }); ok {
		if err := s.SyncMetadata(); err != nil {
			return err
		}
	} else if err := f.File.Sync(); err != nil {
		return err
	}
	f.report()
	return nil
}

// PreAllocate forwards to the base's preallocation, a hint.
func (f *walFile) PreAllocate(size int64) error {
	if p, ok := f.File.(waldb.FilePreAllocator); ok {
		return p.PreAllocate(size)
	}
	return nil
}

// Close closes the file and the shadow handle.
func (f *walFile) Close() error {
	err := f.File.Close()
	if f.handle != nil {
		_ = f.handle.Close()
	}
	return err
}

func (f *walFile) report() {
	if f.handle == nil {
		f.r.t.Errorf("powerloss: a synced WAL file has no handle to read it through; its sync is not recorded")
		return
	}
	f.r.fileBoundary(f.handle, f.handle.Name())
}
