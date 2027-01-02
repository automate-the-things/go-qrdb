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

package main

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/util/filelock"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// bootRestoreTrailLockSuffix names the lock file beside a trail that every
// audit logger holds while it has the trail open.
const bootRestoreTrailLockSuffix = ".lock"

var (
	// errBootRestoreTrailNotRegular refuses a boot restore over a trail path
	// that is a symbolic link, a directory or another non-regular file.
	errBootRestoreTrailNotRegular = errors.New("the audit trail is not a regular file")
	// errBootRestoreTrailNotOurs reports a trail the boot restore did not
	// write, which its undo leaves as it is.
	errBootRestoreTrailNotOurs = errors.New("the audit trail holds records this restore did not write")
)

// bootRestoreTrail undoes the audit phase of a standalone boot restore that
// does not complete. The audit phase imports the backup's trail into an
// empty one, and RestoreAudit refuses a trail that is not empty, so a boot
// restore that failed after the import left a trail that refused the retry
// of the same command (#1777). begin claims the trail before the audit
// phase: it creates the file when there is none, or opens the empty one, and
// keeps it open. When the boot ends before the restore is done, undo removes
// what the restore wrote and leaves no trail, or an empty one where there was
// one, so the retry starts from the state the failed attempt started from.
//
// The backup's trail is the active file and the rotated files beside it, and
// RestoreAudit writes each of them as a new file, the active one in the
// claimed file's place. importTrail keeps the files the audit phase left
// open, so undo takes back those and the claimed one.
//
// undo acts on no other file: a trail that held any record before the restore
// is never claimed, and one with a file that was replaced, or that holds more
// or less than the import left, is left as it is. The trail's lock is held
// from begin until handOver, and again over undo, so no audit logger writes
// the trail, or puts another in its place, while it is imported, compared or
// taken back.
type bootRestoreTrail struct {
	path string
	// root and file are the trail's directory and the claimed trail, nil
	// when the trail held records and after release. The open file keeps its
	// inode from being reused, so it identifies the claimed file.
	root *os.Root
	file *os.File
	// lock is the trail's lock, nil while it is not held.
	lock *filelock.File
	// created is set when there was no trail before the audit phase.
	created bool
	// imported is set once the audit phase may have written the trail, and
	// written holds the trail's files as that phase left them.
	imported bool
	written  []writtenTrailFile
}

// writtenTrailFile is a trail file the audit phase wrote, open for the same
// reason as the claimed one, and the size that phase left it with.
type writtenTrailFile struct {
	file *os.File
	size int64
}

// beginBootRestoreTrail claims the trail at path before a boot restore's
// audit phase. A trail that is not a regular file, that cannot be opened for
// reading and writing, or that an audit logger has open
// (audit.ErrTrailInUse) is *DataDirError. The caller defers undo.
func beginBootRestoreTrail(path string) (*bootRestoreTrail, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, &DataDirError{Path: path, Err: err}
	}
	t := &bootRestoreTrail{path: path, root: root}
	if err := t.takeLock(); err != nil {
		t.release()
		return nil, &DataDirError{Path: path, Err: err}
	}
	if err := t.claim(); err != nil {
		t.release()
		return nil, &DataDirError{Path: path, Err: err}
	}
	return t, nil
}

// takeLock takes the trail's lock without waiting for it. The lock file
// stays when the lock is released, as an audit logger leaves it.
func (t *bootRestoreTrail) takeLock() error {
	f, err := t.root.OpenFile(filepath.Base(t.path)+bootRestoreTrailLockSuffix, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	lock := filelock.FromFile(f)
	ok, err := lock.TryLock()
	if err == nil && !ok {
		err = audit.ErrTrailInUse
	}
	if err != nil {
		_ = lock.Close()
		return err
	}
	t.lock = lock
	return nil
}

// handOver releases the trail's lock to the node's own audit logger, which is
// about to open the trail.
func (t *bootRestoreTrail) handOver() {
	if t.lock != nil {
		_ = t.lock.Close()
		t.lock = nil
	}
}

// claim creates the trail, or opens the one that is there and keeps it when
// it is empty.
func (t *bootRestoreTrail) claim() error {
	name := filepath.Base(t.path)
	f, err := t.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err == nil {
		t.file, t.created = f, true
		return nil
	}
	if !errors.Is(err, fs.ErrExist) {
		return err
	}
	fi, err := t.root.Lstat(name)
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return errBootRestoreTrailNotRegular
	}
	if t.file, err = t.root.OpenFile(name, os.O_RDWR, 0); err != nil {
		return err
	}
	if fi, err = t.file.Stat(); err != nil {
		return err
	}
	if fi.Size() > 0 {
		t.release()
	}
	return nil
}

// files names the trail's files in its directory: the rotated ones, and the
// active one when it exists. A rotated file has the active one's name with a
// suffix that starts with "-" before the extension.
func (t *bootRestoreTrail) files() ([]string, error) {
	dir, err := t.root.Open(".")
	if err != nil {
		return nil, err
	}
	entries, err := dir.ReadDir(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return nil, err
	}
	active := filepath.Base(t.path)
	ext := filepath.Ext(active)
	rotated := strings.TrimSuffix(active, ext) + "-"
	var names []string
	for _, e := range entries {
		name := e.Name()
		if name == active || (!e.IsDir() && strings.HasPrefix(name, rotated) && filepath.Ext(name) == ext) {
			names = append(names, name)
		}
	}
	return names, nil
}

// importTrail runs the audit phase, which writes the backup's trail files. A
// phase that refuses its target as not empty wrote nothing, so undo then
// leaves whatever the trail holds. A trail another writer filled since begin,
// or one with a rotated file, is refused before run.
func (t *bootRestoreTrail) importTrail(run func() error) error {
	if t.file == nil {
		return run()
	}
	fi, err := t.file.Stat()
	if err != nil {
		return &DataDirError{Path: t.path, Err: err}
	}
	names, err := t.files()
	if err != nil {
		return &DataDirError{Path: t.path, Err: err}
	}
	active := filepath.Base(t.path)
	if fi.Size() > 0 || slices.ContainsFunc(names, func(name string) bool { return name != active }) {
		return &service.RestoreTargetNotEmptyError{Unit: t.path}
	}
	err = run()
	var notEmpty *service.RestoreTargetNotEmptyError
	if errors.As(err, &notEmpty) {
		return err
	}
	t.imported = true
	if kerr := t.keepWritten(); kerr != nil {
		return errors.Join(err, &DataDirError{Path: t.path, Err: kerr})
	}
	return err
}

// keepWritten opens every file the audit phase left in the trail and records
// its size.
func (t *bootRestoreTrail) keepWritten() error {
	names, err := t.files()
	if err != nil {
		return err
	}
	for _, name := range names {
		f, err := t.root.Open(name)
		if err != nil {
			return err
		}
		t.written = append(t.written, writtenTrailFile{file: f})
		fi, err := f.Stat()
		if err != nil {
			return err
		}
		t.written[len(t.written)-1].size = fi.Size()
	}
	return nil
}

// complete marks the boot restore done: the trail it imported stays.
func (t *bootRestoreTrail) complete() {
	if t != nil {
		t.release()
	}
}

// undo returns the trail to its state before the audit phase unless the
// boot restore completed. It runs after the compliance trail is closed. The
// boot has already failed with its own error, so a trail that could not be
// taken back is logged.
func (t *bootRestoreTrail) undo() {
	if t == nil || t.file == nil {
		return
	}
	defer t.release()
	if err := t.takeBack(); err != nil {
		slog.Error("boot restore failed; its audit trail was not taken back, and a retry refuses while the trail holds records",
			"path", t.path, "error", err)
		return
	}
	slog.Warn("boot restore failed; the audit trail is as it was before, so the restore can be retried", "path", t.path)
}

// takeBack removes the files the audit phase wrote and the one begin created,
// leaves an empty active file where there was one, and makes that durable. It
// changes nothing when any file of the trail is not one of those. Without an
// import the restore wrote no rotated file, so only the active one counts. It
// holds the trail's lock: a trail an audit logger has open is left as it is.
func (t *bootRestoreTrail) takeBack() error {
	if t.lock == nil {
		if err := t.takeLock(); err != nil {
			return err
		}
	}
	names, err := t.files()
	if err != nil {
		return err
	}
	active := filepath.Base(t.path)
	if !t.imported {
		names = slices.DeleteFunc(names, func(name string) bool { return name != active })
	}
	for _, name := range names {
		ours, err := t.wrote(name)
		if err != nil {
			return err
		}
		if !ours {
			return errBootRestoreTrailNotOurs
		}
	}
	if !t.created && !t.imported {
		return nil
	}
	for _, name := range names {
		if err := t.root.Remove(name); err != nil {
			return err
		}
	}
	if !t.created {
		f, err := t.root.OpenFile(active, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	return fsync.Dir(filepath.Dir(t.path))
}

// wrote reports whether the trail file name is the claimed file, still empty,
// or one the audit phase wrote, still the size that phase left it with.
func (t *bootRestoreTrail) wrote(name string) (bool, error) {
	current, err := t.root.Lstat(name)
	if err != nil {
		return false, err
	}
	for _, w := range t.written {
		fi, err := w.file.Stat()
		if err != nil {
			return false, err
		}
		if os.SameFile(fi, current) {
			return current.Size() == w.size, nil
		}
	}
	claimed, err := t.file.Stat()
	if err != nil {
		return false, err
	}
	return os.SameFile(claimed, current) && current.Size() == 0, nil
}

// release closes the claimed trail, the files the audit phase wrote and their
// directory, and releases the trail's lock. Nothing is written through them.
func (t *bootRestoreTrail) release() {
	t.handOver()
	for _, w := range t.written {
		_ = w.file.Close()
	}
	t.written = nil
	if t.file != nil {
		_ = t.file.Close()
	}
	if t.root != nil {
		_ = t.root.Close()
	}
	t.file, t.root = nil, nil
}
