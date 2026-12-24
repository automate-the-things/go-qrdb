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

// Package fsync makes a rename crash-durable.
//
// Atomic visibility and crash durability are different properties, and rename
// gives only the first. A concurrent reader sees either the old entry or the
// new one and never a mix -- but the entry itself lives in the containing
// DIRECTORY's metadata, and that metadata is not on stable storage until the
// directory is fsynced. Without the sync a power loss can recover a set of
// names in an order the writer never wrote them in: a file whose contents were
// synced can come back without the directory entry that publishes it, and a
// staged file renamed over its live counterpart can come back as either name,
// or both.
//
// That ordering is load-bearing wherever a caller uses rename as a commit
// point -- an audit log rotating to an archive name, a migration swapping a
// store directory into place, a re-encryption committing a keyed snapshot over
// the original. Each of those means "this step is done" and none of them are,
// until the directory is durable.
//
// This package is the single implementation. It exists because the operation
// had been hand-rolled: two independent, correct copies of the directory fsync
// (pkg/clustertls, pkg/storage/file) and eight rename sites with none at all
// (go-qrdb#268). One copy of a durability primitive is how it stays right;
// several is how one of them drifts.
package fsync

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
)

// Dir fsyncs dir, so an entry created, renamed, or removed inside it survives
// a crash.
//
// It is the operation callers reach for after os.Remove as well as after
// os.Rename: unlinking a name is a directory-metadata change like any other,
// and a "deleted" file can come back if the directory is never synced.
func Dir(dir string) error { return syncDir(dir) }

// File fsyncs f, so the bytes written to it survive a crash.
//
// It is f.Sync and nothing more in production; routing a file sync through
// here rather than calling (*os.File).Sync directly is what lets a power-loss
// test (pkg/util/fsync/powerloss) see the sync boundary and keep exactly the
// bytes the file held at it. A file's NAME is a different matter: a newly
// created or renamed file also needs Dir on its parent.
func File(f *os.File) error {
	if err := f.Sync(); err != nil {
		return err
	}
	if o := observer.Load(); o != nil {
		(*o).FileSynced(f)
	}
	return nil
}

// Rename renames oldpath to newpath and then fsyncs the containing
// directories, so both halves of the operation -- the new name appearing and
// the old one disappearing -- are durable when it returns nil.
//
// When the two paths share a parent, that one directory is synced once. When
// they do not, BOTH are synced: the destination publishes the new name and the
// source records the removal of the old one, and a crash that keeps one
// without the other recovers the entry under two names or under none.
//
// The error from the rename itself is returned unwrapped, so callers keep
// their existing os.IsNotExist / errors.Is handling.
func Rename(oldpath, newpath string) error {
	if err := os.Rename(oldpath, newpath); err != nil {
		return err
	}
	newDir := filepath.Dir(newpath)
	if err := syncDir(newDir); err != nil {
		return err
	}
	if oldDir := filepath.Dir(oldpath); oldDir != newDir {
		return syncDir(oldDir)
	}
	return nil
}

// RemoveAll removes path and everything under it, one entry at a time and
// children before their directory, each through the remove seam, then syncs
// the parent directory of path so the removal is durable. A path that does
// not exist is no error, as with os.RemoveAll, and its parent is still
// synced: a removal an earlier run made but never synced becomes durable.
// A parent that does not exist either holds nothing to make durable.
//
// Each single removal is reported to an Observer that implements
// RemoveObserver, so a power-loss test can cut between two of them.
func RemoveAll(path string) error {
	if err := removeTree(path); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(path)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// removeTree removes p and, when p is a directory, everything under it,
// children first. Symbolic links are removed, never followed.
func removeTree(p string) error {
	fi, err := os.Lstat(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.IsDir() {
		des, err := os.ReadDir(p)
		if err != nil {
			return err
		}
		for _, de := range des {
			if err := removeTree(filepath.Join(p, de.Name())); err != nil {
				return err
			}
		}
	}
	if err := removeFn(p); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	if o := observer.Load(); o != nil {
		if ro, ok := (*o).(RemoveObserver); ok {
			ro.Removed(p)
		}
	}
	return nil
}

// RemoveAllIn removes name (a single path element) and everything under it
// from the directory r holds, one entry at a time and children before their
// directory, then syncs that directory so the removal is durable. Every
// lookup resolves inside the directory r was opened on, so a directory
// renamed into its path afterwards is never reached, and the traversal is
// descriptor-relative and never follows a symbolic link: each directory is
// opened as a root of its own and checked to be the one its Lstat found, so
// a component replaced by a link mid-removal is refused, not followed. dir is the path r was opened at; it names the entries
// reported to an Observer (Removed for each removal, DirSynced for the sync)
// and is never resolved. A name that does not exist is no error.
func RemoveAllIn(r *os.Root, dir, name string) error {
	if err := removeTreeIn(r, dir, name); err != nil {
		return err
	}
	return SyncRoot(r, dir)
}

// RemoveEntryIn removes the single file or empty directory name from the
// directory r holds, never recursively, and reports the removal of
// dir/name to a RemoveObserver. dir is the path r was opened at and is never
// resolved. A name that does not exist is no error; a nonempty directory is
// refused by the file system and left in place.
func RemoveEntryIn(r *os.Root, dir, name string) error {
	if err := r.Remove(name); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	if o := observer.Load(); o != nil {
		if ro, ok := (*o).(RemoveObserver); ok {
			ro.Removed(filepath.Join(dir, name))
		}
	}
	return nil
}

// removeTreeIn is removeTree resolved inside r. Symbolic links are removed,
// never followed.
func removeTreeIn(r *os.Root, dir, name string) error {
	fi, err := r.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	path := filepath.Join(dir, name)
	if fi.IsDir() {
		if err := removeChildrenIn(r, name, path, fi); err != nil {
			return err
		}
	}
	if err := removeInFn(r, name, path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	if o := observer.Load(); o != nil {
		if ro, ok := (*o).(RemoveObserver); ok {
			ro.Removed(path)
		}
	}
	return nil
}

// removeChildrenIn empties the directory name in r (reached at path, which
// is never resolved), whose Lstat is fi. The directory is opened as a root
// of its own and checked to be the very directory fi describes, so a
// symbolic link or another directory renamed into its place after the Lstat
// is never traversed; every child is then looked up by its single name
// inside that root, never through a path string.
func removeChildrenIn(r *os.Root, name, path string, fi fs.FileInfo) error {
	c, err := r.OpenRoot(name)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	d, err := c.Open(".")
	if err != nil {
		return err
	}
	ofi, err := d.Stat()
	var des []fs.DirEntry
	if err == nil {
		if !os.SameFile(fi, ofi) {
			err = fmt.Errorf("%s was replaced during its removal and is left in place", path)
		} else {
			des, err = readDirFn(d, -1)
		}
	}
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	for _, de := range des {
		if err := removeTreeIn(c, path, de.Name()); err != nil {
			return err
		}
	}
	return nil
}

// SyncRoot fsyncs the directory r holds, so the entries in it as they stand
// now are durable, and reports the sync of dir (the path r was opened at) to
// the observer. The close error is reported when the sync itself succeeded.
func SyncRoot(r *os.Root, dir string) error {
	d, err := r.Open(".")
	if err != nil {
		return err
	}
	serr := syncHandleFn(d)
	if cerr := d.Close(); serr == nil {
		serr = cerr
	}
	if serr != nil {
		return serr
	}
	if o := observer.Load(); o != nil {
		(*o).DirSynced(dir)
	}
	return nil
}

// removeFn removes one file or empty directory. It is os.Remove; a test
// replaces it through SetRemoveForTest to inject a failure.
var removeFn = os.Remove

// readDirFn lists the directory removeTreeIn opened. It is (*os.File).ReadDir;
// a test replaces it to fail a listing whose open succeeded, which no real
// filesystem does on demand.
var readDirFn = (*os.File).ReadDir

// removeInFn removes the single entry name from the directory r holds (path
// names it in messages and observers). It is (*os.Root).Remove; a test
// replaces it through SetRemoveInForTest to inject a failure.
var removeInFn = func(r *os.Root, name, _ string) error { return r.Remove(name) }

// syncHandleFn fsyncs the directory SyncRoot opened. It is (*os.File).Sync; a
// test replaces it to fail the sync, which no real filesystem does on demand.
var syncHandleFn = (*os.File).Sync

// RemoveObserver is an Observer that is also told of every single removal
// RemoveAll makes. Removed is called after path is gone and before its
// parent is synced: the removal is issued but not yet durable.
type RemoveObserver interface {
	Removed(path string)
}

// Observer is told about each sync boundary Dir, Rename and File cross, once
// the sync has succeeded. See ObserveForTest.
type Observer interface {
	// DirSynced reports that dir was fsynced: the entries in it as they
	// stand now are durable.
	DirSynced(dir string)
	// FileSynced reports that f was fsynced: the bytes it holds now are
	// durable. f is the caller's handle, still open.
	FileSynced(f *os.File)
}

// observer is the installed Observer, nil in production. It is atomic so a
// sync on another goroutine never races the install.
var observer atomic.Pointer[Observer]

// syncDir runs the directory-fsync step and reports the boundary to the
// observer when it succeeded.
func syncDir(dir string) error {
	if err := syncDirFn(dir); err != nil {
		return err
	}
	if o := observer.Load(); o != nil {
		(*o).DirSynced(dir)
	}
	return nil
}

// syncDirFn is indirected so a test can fail the directory sync on a
// filesystem that would otherwise always succeed. The post-state of a
// successful sync is byte-identical to that of a skipped one, so a test has to
// observe the OPERATION rather than the result -- see SetForTest.
var syncDirFn = fsyncDir

// fsyncDir opens dir and fsyncs it. The close error is reported when the sync
// itself succeeded, because a failed close can mean the sync did not reach
// stable storage.
func fsyncDir(dir string) error {
	d, err := os.Open(dir) // #nosec G304 -- caller-owned data directory
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
