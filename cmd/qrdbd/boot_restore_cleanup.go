package main

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
)

// bootRestoreFault, when set, fails a standalone boot restore once its audit
// phase has imported the trail, before the system part: the point at which
// a failed boot restore used to leave a trail that refused the retry. Tests
// set it; production never does.
var bootRestoreFault func() error

// bootRestoreDone, when set, is called once a standalone boot restore has
// imported every part (audit, system and tenants), before the compliance
// trail opens and before any listener opens. Tests set it to prove that
// order; production never does.
var bootRestoreDone func()

// clusterJoinStarted, when set, is called once the member-side CSR join
// has started (its listener bound, with --cluster-join-enabled). Tests set
// it to prove a boot restore starts it after the restore; production never
// does.
var clusterJoinStarted func()

// bootRestoreTrail undoes the audit phase of a standalone boot restore that
// does not complete. The audit phase imports the backup's trail into an
// empty one, and RestoreAudit refuses a trail that is not empty, so a boot
// restore that failed after the import left a trail that refused the retry
// of the same command (#1777). The trail's state is recorded before the
// audit phase runs; when the boot ends before the restore is done, a trail
// that was absent is removed and one that was empty is emptied again, so
// the retry starts from the state the failed attempt started from. A trail
// that held any record before the restore is never touched.
type bootRestoreTrail struct {
	path string
	// absent and empty record the trail before the audit phase; with
	// neither set the trail held records and is left as it is.
	absent, empty bool
	// done is set once the boot restore has completed every part.
	done bool
}

// beginBootRestoreTrail records the state of the trail at path before a
// boot restore's audit phase.
func beginBootRestoreTrail(path string) (*bootRestoreTrail, error) {
	t := &bootRestoreTrail{path: path}
	fi, err := os.Lstat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		t.absent = true
	case err != nil:
		return nil, &DataDirError{Path: path, Err: err}
	case fi.Mode().IsRegular() && fi.Size() == 0:
		t.empty = true
	}
	return t, nil
}

// complete marks the boot restore done: the trail it imported stays.
func (t *bootRestoreTrail) complete() {
	if t != nil {
		t.done = true
	}
}

// undo returns the trail to its state before the audit phase unless the
// boot restore completed. It runs after the compliance trail is closed.
func (t *bootRestoreTrail) undo() {
	if t == nil || t.done || (!t.absent && !t.empty) {
		return
	}
	var err error
	if t.absent {
		err = os.Remove(t.path)
		if errors.Is(err, fs.ErrNotExist) {
			// The restore stopped before it wrote the trail.
			return
		}
	} else {
		err = os.Truncate(t.path, 0)
	}
	if err != nil {
		slog.Error("boot restore failed; the audit trail it imported could not be removed, and a retry refuses until it is",
			"path", t.path, "error", err)
		return
	}
	slog.Warn("boot restore failed; the audit trail it imported was removed, so the restore can be retried", "path", t.path)
}
