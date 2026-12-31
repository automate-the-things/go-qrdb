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

package database

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/testfs"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// errSyncFailed is the directory-sync failure failSyncOf injects.
var errSyncFailed = errors.New("injected directory sync failure")

// testStagingID is a staging identity of the length newStagingID makes.
const testStagingID = "0123456789abcdef0123456789abcdef"

// failSyncOf fails the nth directory sync of target (1-based) with
// errSyncFailed; every other sync succeeds without touching the disk. onFail,
// when set, runs at the failing sync instead of failing it, and its error is
// returned in place of errSyncFailed.
func failSyncOf(t *testing.T, target string, nth int, onFail func() error) {
	t.Helper()
	seen := 0
	t.Cleanup(fsync.SetForTest(func(dir string) error {
		if dir != target {
			return nil
		}
		seen++
		if seen != nth {
			return nil
		}
		if onFail != nil {
			return onFail()
		}
		return errSyncFailed
	}))
}

// place is a path and base, the directory of the test it is below.
type place struct{ base, path string }

// nameIn is path as a name relative to base, the directory a test made for its
// files: testfs refuses it if it leads out of base.
func nameIn(t *testing.T, base, path string) string {
	t.Helper()
	name, err := filepath.Rel(base, path)
	if err != nil {
		t.Fatal(err)
	}
	return name
}

// removeIn removes the single entry path, which is below base.
func removeIn(base, path string) error {
	name, err := filepath.Rel(base, path)
	if err != nil {
		return err
	}
	return testfs.Remove(base, name)
}

// renameIn renames oldPath to newPath, both below base.
func renameIn(base, oldPath, newPath string) error {
	oldName, err := filepath.Rel(base, oldPath)
	if err != nil {
		return err
	}
	newName, err := filepath.Rel(base, newPath)
	if err != nil {
		return err
	}
	return testfs.Rename(base, oldName, newName)
}

// mkdir makes the directory path, which is below base.
func mkdir(t *testing.T, base, path string) {
	t.Helper()
	if err := testfs.MkdirAll(base, nameIn(t, base, path), 0o700); err != nil {
		t.Fatal(err)
	}
}

// writeFile writes the file path, which is below base.
func writeFile(t *testing.T, base, path, content string) {
	t.Helper()
	if err := testfs.WriteFile(base, nameIn(t, base, path), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

func TestStoreIdentity_RefusesWhatItCannotShow(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "pebble")
	j := &seal.MigrationJournal{}
	if got := stagingDir(j, dir); got != dir+keyedSuffix {
		t.Fatalf("stagingDir without an identity = %q, want the legacy sibling", got)
	}
	if err := recordStoreIdentity(j, dir); err == nil {
		t.Fatal("recordStoreIdentity of a missing copy succeeded")
	}
	if err := requireStoreIdentity(j, dir); !errors.Is(err, ErrMigrationStagingUnverified) {
		t.Fatalf("requireStoreIdentity with no record = %v, want ErrMigrationStagingUnverified", err)
	}
	mkdir(t, base, dir+keyedSuffix)
	if err := recordStoreIdentity(j, dir); err != nil {
		t.Fatalf("recordStoreIdentity: %v", err)
	}
	if err := requireStoreIdentity(j, dir); err != nil {
		t.Fatalf("requireStoreIdentity of the recorded copy: %v", err)
	}
	if err := os.Rename(dir+keyedSuffix, dir+".aside"); err != nil {
		t.Fatal(err)
	}
	if err := requireStoreIdentity(j, dir); !errors.Is(err, ErrMigrationStagingUnverified) {
		t.Fatalf("requireStoreIdentity of a vanished copy = %v, want ErrMigrationStagingUnverified", err)
	}
	mkdir(t, base, dir+keyedSuffix)
	if err := requireStoreIdentity(j, dir); !errors.Is(err, ErrMigrationStagingUnverified) {
		t.Fatalf("requireStoreIdentity of a replaced copy = %v, want ErrMigrationStagingUnverified", err)
	}
	writeFile(t, base, dir+".file", "x")
	if _, err := pathIdentity(dir + ".file"); err == nil {
		t.Fatal("pathIdentity of a regular file succeeded")
	}
}

func TestUnionDirsAndStrategyOf_Edges(t *testing.T) {
	got := unionDirs([]string{"", "a"}, []string{"a", "b"})
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("unionDirs = %q, want [a b]", got)
	}
	if s := strategyOf(nil); s != "" {
		t.Fatalf("strategyOf(nil) = %q, want empty", s)
	}
}

func TestClaimStaging_FailuresAreReturned(t *testing.T) {
	base := t.TempDir()
	if _, err := claimStaging(filepath.Join(base, "missing", "pebble"), testStagingID); err == nil || errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("claimStaging under a missing parent = %v, want a creation error", err)
	}
	cases := []struct {
		name   string
		target func(root string) string
		nth    int
	}{
		{"parent sync", filepath.Dir, 1},
		{"owner file commit", func(root string) string { return root }, 1},
		{"copy directory sync", func(root string) string { return root }, 2},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(base, "pebble"+string(rune('a'+i)))
			failSyncOf(t, tc.target(stagingRoot(dir, testStagingID)), tc.nth, nil)
			if _, err := claimStaging(dir, testStagingID); !errors.Is(err, errSyncFailed) {
				t.Fatalf("claimStaging = %v, want %v", err, errSyncFailed)
			}
		})
	}
}

func TestInspectStagingAt_UninspectableAndNonDirectoryRoots(t *testing.T) {
	base := t.TempDir()
	file := filepath.Join(base, "file")
	writeFile(t, base, file, "x")
	if state, err := inspectStagingAt(filepath.Join(file, "root"), testStagingID); err == nil || state != stagingForeign {
		t.Fatalf("inspectStagingAt under a file = %v, %v; want stagingForeign and an error", state, err)
	}
	if state, err := inspectStagingAt(file, testStagingID); err != nil || state != stagingForeign {
		t.Fatalf("inspectStagingAt of a file = %v, %v; want stagingForeign", state, err)
	}
}

// claimedJournal claims a staging directory for dir and returns a journal
// recording it, with the copy's identity when withIdentity is set.
func claimedJournal(t *testing.T, dir string, withIdentity bool) *seal.MigrationJournal {
	t.Helper()
	if _, err := claimStaging(dir, testStagingID); err != nil {
		t.Fatal(err)
	}
	j := &seal.MigrationJournal{StagingOwned: true, Staging: map[string]string{dir: testStagingID}}
	if withIdentity {
		if err := recordStoreIdentity(j, dir); err != nil {
			t.Fatal(err)
		}
	}
	return j
}

func noPersist() error { return nil }

func TestSwapStaged_RefusesWhatItCannotVerify(t *testing.T) {
	t.Run("no recorded identity", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "pebble")
		j := claimedJournal(t, dir, false)
		if err := swapStaged(j, dir, noPersist); !errors.Is(err, ErrMigrationStagingUnverified) {
			t.Fatalf("swapStaged = %v, want ErrMigrationStagingUnverified", err)
		}
	})
	t.Run("uninspectable staging", func(t *testing.T) {
		base := t.TempDir()
		writeFile(t, base, filepath.Join(base, "file"), "x")
		dir := filepath.Join(base, "file", "pebble")
		j := &seal.MigrationJournal{
			Staging:       map[string]string{dir: testStagingID},
			StoreIdentity: map[string]seal.DirIdentity{dir: identityOf(t, base)},
		}
		if err := swapStaged(j, dir, noPersist); err == nil {
			t.Fatal("swapStaged of an uninspectable staging directory succeeded")
		}
	})
	t.Run("copy is not a directory", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		j := claimedJournal(t, dir, true)
		store := stagingDir(j, dir)
		if err := os.Remove(store); err != nil {
			t.Fatal(err)
		}
		writeFile(t, base, store, "x")
		if err := swapStaged(j, dir, noPersist); !errors.Is(err, ErrMigrationStagingUnverified) {
			t.Fatalf("swapStaged = %v, want ErrMigrationStagingUnverified", err)
		}
	})
	t.Run("copy and live directory both gone", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "pebble")
		j := claimedJournal(t, dir, true)
		if err := os.Remove(stagingDir(j, dir)); err != nil {
			t.Fatal(err)
		}
		if err := swapStaged(j, dir, noPersist); !errors.Is(err, ErrMigrationStagingUnverified) {
			t.Fatalf("swapStaged = %v, want ErrMigrationStagingUnverified", err)
		}
	})
	t.Run("swap fails", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "pebble")
		j := claimedJournal(t, dir, true)
		failSyncOf(t, filepath.Dir(dir), 1, nil)
		if err := swapStaged(j, dir, noPersist); !errors.Is(err, errSyncFailed) {
			t.Fatalf("swapStaged = %v, want %v", err, errSyncFailed)
		}
		if j.Swapped[dir] {
			t.Fatal("a failed swap was recorded as done")
		}
	})
	t.Run("swap record fails", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "pebble")
		j := claimedJournal(t, dir, true)
		boom := errors.New("checkpoint failed")
		if err := swapStaged(j, dir, func() error { return boom }); !errors.Is(err, boom) {
			t.Fatalf("swapStaged = %v, want %v", err, boom)
		}
		if got := identityOf(t, dir); got != j.StoreIdentity[dir] {
			t.Fatal("the live directory is not the verified copy")
		}
	})
}

// A live directory with a backup already in place is an earlier attempt's
// half-done swap: the live directory is replaced and the backup kept.
func TestSwapInto_BackupAlreadyPresentReplacesLive(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "pebble")
	for _, d := range []string{dir, dir + backupSuffix, dir + keyedSuffix} {
		mkdir(t, base, d)
		writeFile(t, base, filepath.Join(d, "marker"), filepath.Base(d))
	}
	if _, err := swapInto(dir, dir+keyedSuffix); err != nil {
		t.Fatalf("swapInto: %v", err)
	}
	for path, want := range map[string]string{dir: "pebble" + keyedSuffix, dir + backupSuffix: "pebble" + backupSuffix} {
		if b, err := os.ReadFile(filepath.Join(path, "marker")); err != nil || string(b) != want {
			t.Fatalf("%s holds %q, %v; want %q", path, b, err, want)
		}
	}
}

func TestRemoveOwnedStaging_SyncFailuresAreReturned(t *testing.T) {
	t.Run("absent staging, parent sync", func(t *testing.T) {
		base := t.TempDir()
		failSyncOf(t, base, 1, nil)
		if err := removeOwnedStaging(filepath.Join(base, "pebble"), testStagingID, true, nil); !errors.Is(err, errSyncFailed) {
			t.Fatalf("removeOwnedStaging = %v, want %v", err, errSyncFailed)
		}
	})
	t.Run("isolation rename", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		claimedJournal(t, dir, false)
		failSyncOf(t, base, 1, nil)
		if err := removeOwnedStaging(dir, testStagingID, true, nil); !errors.Is(err, errSyncFailed) {
			t.Fatalf("removeOwnedStaging = %v, want %v", err, errSyncFailed)
		}
	})
}

func TestPurgeIsolated_ForeignAndReplacedDirectories(t *testing.T) {
	t.Run("foreign isolated directory beside a live staging root", func(t *testing.T) {
		dirBase := t.TempDir()
		dir := filepath.Join(dirBase, "pebble")
		root, isolated := stagingRoot(dir, testStagingID), stagingIsolated(dir, testStagingID)
		mkdir(t, dirBase, root)
		mkdir(t, dirBase, isolated)
		writeFile(t, dirBase, filepath.Join(isolated, "data"), "x")
		if err := purgeIsolated(isolated, root, testStagingID, false, nil); !errors.Is(err, ErrMigrationForeignStaging) {
			t.Fatalf("purgeIsolated = %v, want ErrMigrationForeignStaging", err)
		}
		if !exists(filepath.Join(isolated, "data")) {
			t.Fatal("a foreign directory was touched")
		}
	})
	t.Run("foreign directory cannot be returned", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		root, isolated := stagingRoot(dir, testStagingID), stagingIsolated(dir, testStagingID)
		mkdir(t, base, isolated)
		writeFile(t, base, filepath.Join(isolated, "data"), "x")
		failSyncOf(t, base, 1, nil)
		if err := purgeIsolated(isolated, root, testStagingID, false, nil); !errors.Is(err, errSyncFailed) || !errors.Is(err, ErrMigrationForeignStaging) {
			t.Fatalf("purgeIsolated = %v, want ErrMigrationForeignStaging and %v", err, errSyncFailed)
		}
	})
	// A claim cut short is this migration's only before its claim completed:
	// once the migration holds a claimed directory, an isolated directory
	// holding a partial owner file is someone else's and is returned.
	t.Run("interrupted claim after the claim completed", func(t *testing.T) {
		dirBase := t.TempDir()
		dir := filepath.Join(dirBase, "pebble")
		root, isolated := stagingRoot(dir, testStagingID), stagingIsolated(dir, testStagingID)
		mkdir(t, dirBase, isolated)
		writeFile(t, dirBase, filepath.Join(isolated, stagingOwnerTemp), testStagingID[:8])
		if err := purgeIsolated(isolated, root, testStagingID, true, nil); !errors.Is(err, ErrMigrationForeignStaging) {
			t.Fatalf("purgeIsolated = %v, want ErrMigrationForeignStaging", err)
		}
		if !exists(filepath.Join(root, stagingOwnerTemp)) {
			t.Fatal("the foreign directory was not returned to the staging path")
		}
	})
	t.Run("entry added during the purge", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		claimedJournal(t, dir, false)
		root, isolated := stagingRoot(dir, testStagingID), stagingIsolated(dir, testStagingID)
		if err := os.Rename(root, isolated); err != nil {
			t.Fatal(err)
		}
		prev := stagingPurgeHook
		stagingPurgeHook = func(p string) { writeFile(t, base, filepath.Join(p, "intruder"), "x") }
		defer func() { stagingPurgeHook = prev }()
		if err := purgeIsolated(isolated, root, testStagingID, true, nil); err == nil {
			t.Fatal("purgeIsolated removed a directory holding an unknown entry")
		}
		if !exists(filepath.Join(isolated, "intruder")) {
			t.Fatal("the unknown entry was removed")
		}
	})
}

// legacyJournal makes the <dir>.keyed copy of a legacy journal, below base, and
// returns the journal recording it under testStagingID.
func legacyJournal(t *testing.T, base, dir string) *seal.MigrationJournal {
	t.Helper()
	mkdir(t, base, dir+keyedSuffix)
	writeFile(t, base, filepath.Join(dir+keyedSuffix, "data"), "copy")
	return &seal.MigrationJournal{
		Staging:       map[string]string{dir: testStagingID},
		StoreIdentity: map[string]seal.DirIdentity{dir: identityOf(t, dir+keyedSuffix)},
	}
}

func TestMoveLegacyStaging_Refusals(t *testing.T) {
	t.Run("no recorded identity", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		j := legacyJournal(t, base, dir)
		delete(j.StoreIdentity, dir)
		if err := moveLegacyStaging(j, dir); !errors.Is(err, ErrMigrationStagingUnverified) {
			t.Fatalf("moveLegacyStaging = %v, want ErrMigrationStagingUnverified", err)
		}
	})
	t.Run("copy is not a directory", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		j := legacyJournal(t, base, dir)
		if err := os.RemoveAll(dir + keyedSuffix); err != nil {
			t.Fatal(err)
		}
		writeFile(t, base, dir+keyedSuffix, "x")
		if err := moveLegacyStaging(j, dir); err == nil || errors.Is(err, ErrMigrationForeignStaging) {
			t.Fatalf("moveLegacyStaging = %v, want an inspection error", err)
		}
	})
	t.Run("different directory at the sibling", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		j := legacyJournal(t, base, dir)
		j.StoreIdentity[dir] = identityOf(t, filepath.Dir(dir))
		if err := moveLegacyStaging(j, dir); !errors.Is(err, ErrMigrationForeignStaging) {
			t.Fatalf("moveLegacyStaging = %v, want ErrMigrationForeignStaging", err)
		}
	})
	t.Run("foreign staging directory", func(t *testing.T) {
		dirBase := t.TempDir()
		dir := filepath.Join(dirBase, "pebble")
		j := legacyJournal(t, dirBase, dir)
		root := stagingRoot(dir, testStagingID)
		mkdir(t, dirBase, root)
		writeFile(t, dirBase, filepath.Join(root, "data"), "x")
		if err := moveLegacyStaging(j, dir); !errors.Is(err, ErrMigrationForeignStaging) {
			t.Fatalf("moveLegacyStaging = %v, want ErrMigrationForeignStaging", err)
		}
		if !exists(dir + keyedSuffix) {
			t.Fatal("the copy moved into a foreign staging directory")
		}
	})
	t.Run("staging directory already holds a copy", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		j := legacyJournal(t, base, dir)
		if _, err := claimStaging(dir, testStagingID); err != nil {
			t.Fatal(err)
		}
		if err := moveLegacyStaging(j, dir); !errors.Is(err, ErrMigrationForeignStaging) {
			t.Fatalf("moveLegacyStaging = %v, want ErrMigrationForeignStaging", err)
		}
	})
}

func TestMoveLegacyStaging_AlreadyMovedSyncFailures(t *testing.T) {
	t.Run("already moved", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		j := legacyJournal(t, base, dir)
		if err := os.RemoveAll(dir + keyedSuffix); err != nil {
			t.Fatal(err)
		}
		if err := moveLegacyStaging(j, dir); err != nil {
			t.Fatalf("moveLegacyStaging of a moved copy = %v, want nil", err)
		}
	})
	for _, tc := range []struct {
		name   string
		target func(dir string) string
	}{
		{"sibling parent", filepath.Dir},
		{"staging directory", func(dir string) string { return stagingRoot(dir, testStagingID) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			dir := filepath.Join(base, "pebble")
			j := legacyJournal(t, base, dir)
			if err := os.RemoveAll(dir + keyedSuffix); err != nil {
				t.Fatal(err)
			}
			failSyncOf(t, tc.target(dir), 1, nil)
			if err := moveLegacyStaging(j, dir); !errors.Is(err, errSyncFailed) {
				t.Fatalf("moveLegacyStaging = %v, want %v", err, errSyncFailed)
			}
		})
	}
}

func TestMoveLegacyStaging_MovesAfterAnInterruptedClaim(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "pebble")
	j := legacyJournal(t, base, dir)
	root := stagingRoot(dir, testStagingID)
	mkdir(t, base, root)
	writeFile(t, base, filepath.Join(root, stagingOwnerTemp), testStagingID[:8])
	if err := moveLegacyStaging(j, dir); err != nil {
		t.Fatalf("moveLegacyStaging: %v", err)
	}
	store := filepath.Join(root, stagingStoreName)
	if got := identityOf(t, store); got != j.StoreIdentity[dir] {
		t.Fatal("the staging copy is not the recorded one")
	}
	if exists(dir + keyedSuffix) {
		t.Fatal("the legacy sibling is still present")
	}
	if state, err := inspectStaging(dir, testStagingID); err != nil || state != stagingOurs {
		t.Fatalf("staging state = %v, %v; want stagingOurs", state, err)
	}
}

func TestMoveLegacyStaging_ClaimAndMoveFailures(t *testing.T) {
	t.Run("claim", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		j := legacyJournal(t, base, dir)
		failSyncOf(t, filepath.Dir(dir), 1, nil)
		if err := moveLegacyStaging(j, dir); !errors.Is(err, errSyncFailed) {
			t.Fatalf("moveLegacyStaging = %v, want %v", err, errSyncFailed)
		}
		if !exists(dir + keyedSuffix) {
			t.Fatal("the copy moved after a failed claim")
		}
	})
	t.Run("move", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "pebble")
		j := legacyJournal(t, base, dir)
		// The claim syncs the staging directory once (its owner file); the
		// move syncs it next.
		failSyncOf(t, stagingRoot(dir, testStagingID), 2, nil)
		if err := moveLegacyStaging(j, dir); !errors.Is(err, errSyncFailed) {
			t.Fatalf("moveLegacyStaging = %v, want %v", err, errSyncFailed)
		}
	})
}

// A directory renamed into <dir>.keyed between the identity check and the
// move is not the recorded copy: it is returned to the sibling path, or,
// when that cannot be done, left where it is and reported.
func TestMoveLegacyStaging_ReplacedCopyIsReturned(t *testing.T) {
	for _, blockReturn := range []bool{false, true} {
		name := "returned"
		if blockReturn {
			name = "cannot be returned"
		}
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			dir := filepath.Join(base, "pebble")
			j := legacyJournal(t, base, dir)
			store := filepath.Join(stagingRoot(dir, testStagingID), stagingStoreName)
			failSyncOf(t, stagingRoot(dir, testStagingID), 2, func() error {
				if err := os.Rename(store, filepath.Join(base, "aside")); err != nil {
					return err
				}
				if err := os.Mkdir(store, 0o700); err != nil {
					return err
				}
				if blockReturn {
					if err := os.Mkdir(dir+keyedSuffix, 0o700); err != nil {
						return err
					}
					return os.WriteFile(filepath.Join(dir+keyedSuffix, "occupant"), []byte("x"), 0o600)
				}
				return nil
			})
			err := moveLegacyStaging(j, dir)
			if !errors.Is(err, ErrMigrationForeignStaging) {
				t.Fatalf("moveLegacyStaging = %v, want ErrMigrationForeignStaging", err)
			}
			if blockReturn != exists(store) {
				t.Fatalf("replacement at the staging path = %v, want %v", exists(store), blockReturn)
			}
		})
	}
}
