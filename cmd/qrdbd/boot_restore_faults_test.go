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
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func writeTrail(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func wantTrail(t *testing.T, path, content string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != content {
		t.Fatalf("trail = %q, %v; want %q", got, err, content)
	}
}

func wantNoTrail(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Lstat(%s) = %v; want no trail", path, err)
	}
}

func TestBootRestoreTrail_StatesAndUndo(t *testing.T) {
	errPhase := errors.New("audit phase failed")
	begin := func(t *testing.T, path string) *bootRestoreTrail {
		t.Helper()
		tr, err := beginBootRestoreTrail(path)
		if err != nil {
			t.Fatalf("beginBootRestoreTrail: %v", err)
		}
		t.Cleanup(tr.release)
		return tr
	}
	// importing returns an audit phase that writes content to path in place,
	// as RestoreAudit does, and then returns err.
	importing := func(t *testing.T, path, content string, err error) func() error {
		return func() error { writeTrail(t, path, content); return err }
	}

	for _, before := range []string{"absent", "empty"} {
		restored := func(t *testing.T, path string) {
			t.Helper()
			if before == "absent" {
				wantNoTrail(t, path)
			} else {
				wantTrail(t, path, "")
			}
		}
		setup := func(t *testing.T) (string, *bootRestoreTrail) {
			t.Helper()
			path := filepath.Join(t.TempDir(), "audit.trail")
			if before == "empty" {
				writeTrail(t, path, "")
			}
			return path, begin(t, path)
		}
		t.Run(before, func(t *testing.T) {
			t.Run("imported", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(importing(t, path, "imported", nil)); err != nil {
					t.Fatal(err)
				}
				tr.undo()
				restored(t, path)
				tr.undo()
			})
			t.Run("part imported", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(importing(t, path, "imp", errPhase)); !errors.Is(err, errPhase) {
					t.Fatalf("importTrail = %v; want the phase's error", err)
				}
				tr.undo()
				restored(t, path)
			})
			t.Run("stopped before the import", func(t *testing.T) {
				path, tr := setup(t)
				tr.undo()
				restored(t, path)
			})
			t.Run("completed", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(importing(t, path, "imported", nil)); err != nil {
					t.Fatal(err)
				}
				tr.complete()
				tr.undo()
				wantTrail(t, path, "imported")
			})
			t.Run("filled by another writer", func(t *testing.T) {
				path, tr := setup(t)
				writeTrail(t, path, "other")
				var notEmpty *service.RestoreTargetNotEmptyError
				if err := tr.importTrail(func() error { t.Error("the audit phase ran"); return nil }); !errors.As(err, &notEmpty) {
					t.Fatalf("importTrail = %v; want *RestoreTargetNotEmptyError", err)
				}
				tr.undo()
				wantTrail(t, path, "other")
			})
			t.Run("refused by the audit phase", func(t *testing.T) {
				path, tr := setup(t)
				var notEmpty *service.RestoreTargetNotEmptyError
				if err := tr.importTrail(importing(t, path, "other", &service.RestoreTargetNotEmptyError{Unit: "audit"})); !errors.As(err, &notEmpty) {
					t.Fatalf("importTrail = %v; want *RestoreTargetNotEmptyError", err)
				}
				tr.undo()
				wantTrail(t, path, "other")
			})
			t.Run("replaced", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(importing(t, path, "imported", nil)); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				writeTrail(t, path, "other")
				tr.undo()
				wantTrail(t, path, "other")
			})
			t.Run("gone", func(t *testing.T) {
				path, tr := setup(t)
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := tr.takeBack(); err != nil {
					t.Fatalf("takeBack = %v; want nothing to take back", err)
				}
				wantNoTrail(t, path)
			})
		})
	}

	t.Run("with records", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "audit.trail")
		writeTrail(t, path, "records")
		tr := begin(t, path)
		if err := tr.importTrail(func() error { return errPhase }); !errors.Is(err, errPhase) {
			t.Fatalf("importTrail = %v; want the phase's error", err)
		}
		tr.undo()
		wantTrail(t, path, "records")
	})

	t.Run("unreadable", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Log("root reads every file; the mode cases below prove nothing for it")
			return
		}
		for _, content := range []string{"", "records"} {
			path := filepath.Join(t.TempDir(), "audit.trail")
			writeTrail(t, path, content)
			if err := os.Chmod(path, 0); err != nil {
				t.Fatal(err)
			}
			var dde *DataDirError
			if tr, err := beginBootRestoreTrail(path); tr != nil || !errors.As(err, &dde) {
				t.Fatalf("beginBootRestoreTrail = %v, %v; want *DataDirError", tr, err)
			}
			if err := os.Chmod(path, 0o600); err != nil {
				t.Fatal(err)
			}
			wantTrail(t, path, content)
		}
	})

	t.Run("not a trail file", func(t *testing.T) {
		dir := t.TempDir()
		file := filepath.Join(dir, "file")
		writeTrail(t, file, "")
		link, sub := filepath.Join(dir, "link"), filepath.Join(dir, "sub")
		if err := os.Symlink("file", link); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(sub, 0o700); err != nil {
			t.Fatal(err)
		}
		var dde *DataDirError
		for _, path := range []string{link, sub} {
			if tr, err := beginBootRestoreTrail(path); tr != nil || !errors.As(err, &dde) || !errors.Is(err, errBootRestoreTrailNotRegular) {
				t.Fatalf("beginBootRestoreTrail(%s) = %v, %v; want not a regular file", path, tr, err)
			}
		}
		if tr, err := beginBootRestoreTrail(filepath.Join(file, "audit.trail")); tr != nil || !errors.As(err, &dde) {
			t.Fatalf("beginBootRestoreTrail under a file = %v, %v; want *DataDirError", tr, err)
		}
	})

	t.Run("no boot restore", func(_ *testing.T) {
		var none *bootRestoreTrail
		none.complete()
		none.undo()
	})
}
