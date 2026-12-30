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
// the file begin created, or empties the one that was empty, so the retry
// starts from the state the failed attempt started from.
//
// undo acts on the claimed file only, and only on records importTrail wrote:
// a trail that held any record before the restore is never claimed, and one
// that was replaced, or that holds more or less than the import left, is left
// as it is. The trail's lock is held from begin until handOver, and again
// over undo, so no audit logger writes the trail, or puts another in its
// place, while it is imported, compared or taken back.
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
	// imported is the size the audit phase left the trail with, zero when it
	// wrote nothing.
	imported int64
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

// importTrail runs the audit phase, which writes the backup's trail to the
// claimed file. A phase that refuses its target as not empty wrote nothing,
// so undo then leaves whatever the trail holds. A trail another writer
// filled since begin is refused before run.
func (t *bootRestoreTrail) importTrail(run func() error) error {
	if t.file != nil {
		fi, err := t.file.Stat()
		if err != nil {
			return &DataDirError{Path: t.path, Err: err}
		}
		if fi.Size() > 0 {
			return &service.RestoreTargetNotEmptyError{Unit: t.path}
		}
	}
	err := run()
	var notEmpty *service.RestoreTargetNotEmptyError
	if t.file == nil || errors.As(err, &notEmpty) {
		return err
	}
	fi, serr := t.file.Stat()
	if serr != nil {
		return errors.Join(err, &DataDirError{Path: t.path, Err: serr})
	}
	t.imported = fi.Size()
	return err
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

// takeBack removes the trail begin created, or empties the one that was
// empty, and makes that durable. It holds the trail's lock: a trail an audit
// logger has open is left as it is.
func (t *bootRestoreTrail) takeBack() error {
	if t.lock == nil {
		if err := t.takeLock(); err != nil {
			return err
		}
	}
	name := filepath.Base(t.path)
	claimed, err := t.file.Stat()
	if err != nil {
		return err
	}
	current, err := t.root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !os.SameFile(claimed, current) || claimed.Size() != t.imported {
		return errBootRestoreTrailNotOurs
	}
	if !t.created {
		if err := t.file.Truncate(0); err != nil {
			return err
		}
		return t.file.Sync()
	}
	if err := t.root.Remove(name); err != nil {
		return err
	}
	return fsync.Dir(filepath.Dir(t.path))
}

// release closes the claimed trail and its directory, and releases the
// trail's lock. Nothing is written through them that is not already synced.
func (t *bootRestoreTrail) release() {
	t.handOver()
	if t.file != nil {
		_ = t.file.Close()
	}
	if t.root != nil {
		_ = t.root.Close()
	}
	t.file, t.root = nil, nil
}
