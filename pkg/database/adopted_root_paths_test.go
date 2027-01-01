package database

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/testfs"
)

// corruptRootsDir returns a catalog directory whose adoptedRootsFile is not
// JSON, so every read of its records fails.
func corruptRootsDir(t *testing.T) string {
	t.Helper()
	dbDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dbDir, adoptedRootsFile), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	return dbDir
}

// requireNoEntry fails the test when name exists below root.
func requireNoEntry(t *testing.T, root, name string) {
	t.Helper()
	if _, err := testfs.Lstat(root, name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s: Lstat err = %v, want it absent", filepath.Join(root, name), err)
	}
}

// requireRootsReadError fails the test unless err is the read failure of
// dbDir's adoptedRootsFile, naming its path.
func requireRootsReadError(t *testing.T, err error, dbDir string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), filepath.Join(dbDir, adoptedRootsFile)) {
		t.Fatalf("err = %v, want the read failure of %s", err, filepath.Join(dbDir, adoptedRootsFile))
	}
}

// A data directory reached through a symlink is adopted where the link
// points, a link that points nowhere is refused, and a root that is not a
// directory adopts nothing.
func TestResolveAdoptedRoot_Links(t *testing.T) {
	t.Run("no root", func(t *testing.T) {
		store, adopted, err := resolveAdoptedRoot("db", "  ")
		if err != nil || store != "" || adopted != "" {
			t.Fatalf("resolveAdoptedRoot = (%q, %q, %v), want nothing", store, adopted, err)
		}
	})
	t.Run("symlinked directory", func(t *testing.T) {
		target, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		store, adopted, err := resolveAdoptedRoot("db", link)
		if err != nil {
			t.Fatal(err)
		}
		if adopted != target {
			t.Fatalf("adopted = %q, want the link's target %q", adopted, target)
		}
		if filepath.Dir(store) != target || !strings.HasPrefix(filepath.Base(store), adoptedStorePrefix+"db-") {
			t.Fatalf("store = %q, want a %sdb-* directory inside %q", store, adoptedStorePrefix, target)
		}
		requireNoEntry(t, target, filepath.Base(store))
	})
	t.Run("dangling symlink", func(t *testing.T) {
		link := filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(filepath.Join(t.TempDir(), "gone"), link); err != nil {
			t.Fatal(err)
		}
		store, adopted, err := resolveAdoptedRoot("db", link)
		if err == nil || !strings.Contains(err.Error(), link) || store != "" || adopted != "" {
			t.Fatalf("resolveAdoptedRoot = (%q, %q, %v), want a refusal naming %s", store, adopted, err, link)
		}
	})
	t.Run("symlinked file", func(t *testing.T) {
		dir, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(dir, "file")
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(file, link); err != nil {
			t.Fatal(err)
		}
		store, adopted, err := resolveAdoptedRoot("db", link)
		if err != nil || store != file || adopted != "" {
			t.Fatalf("resolveAdoptedRoot = (%q, %q, %v), want (%q, \"\", nil)", store, adopted, err, file)
		}
	})
}

// noteStoreRoot marks only a directory the create recorded as made: no
// root, an absent root or one the create did not make is left unmarked, a
// root that is not a directory is refused, and unreadable records fail it.
func TestNoteStoreRoot_Refusals(t *testing.T) {
	dataDir := t.TempDir()
	m := &Manager{dataDir: dataDir}

	t.Run("no root", func(t *testing.T) {
		dbDir := t.TempDir()
		if err := m.noteStoreRoot(dbDir, " "); err != nil {
			t.Fatal(err)
		}
		requireNoEntry(t, dbDir, adoptedRootsFile)
	})
	t.Run("absent root", func(t *testing.T) {
		dbDir := t.TempDir()
		base := t.TempDir()
		root := filepath.Join(base, "gone")
		if err := m.noteStoreRoot(dbDir, root); err != nil {
			t.Fatal(err)
		}
		requireNoEntry(t, dbDir, adoptedRootsFile)
		requireNoEntry(t, base, "gone")
	})
	t.Run("not a directory", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(root, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		err := m.noteStoreRoot(t.TempDir(), root)
		var swapped *StoreRootSwappedError
		if !errors.As(err, &swapped) || swapped.Root != root {
			t.Fatalf("err = %v, want *StoreRootSwappedError for %s", err, root)
		}
	})
	t.Run("unreadable records", func(t *testing.T) {
		dbDir := corruptRootsDir(t)
		root := t.TempDir()
		requireRootsReadError(t, m.noteStoreRoot(dbDir, root), dbDir)
		requireNoEntry(t, root, storeRootMarker)
	})
	t.Run("root the create did not make", func(t *testing.T) {
		dbDir := t.TempDir()
		root := t.TempDir()
		if err := m.noteStoreRoot(dbDir, root); err != nil {
			t.Fatal(err)
		}
		requireNoEntry(t, root, storeRootMarker)
		requireNoEntry(t, dbDir, adoptedRootsFile)
	})
}

// makeStoreRoot records nothing for no root or a root that already exists
// (finding P0 of go-qrdb#923 round 4: only the create's own Mkdir is
// evidence), and a root it made carries Made with the directory's identity.
func TestMakeStoreRoot_RecordsOnlyARootItsMkdirMade(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	existing := t.TempDir()
	writeForeign(t, existing, "operator.txt")
	for name, root := range map[string]string{"no root": "", "existing root": existing} {
		t.Run(name, func(t *testing.T) {
			dbDir := t.TempDir()
			undo := &createUndo{m: m}
			if err := m.makeStoreRoot(undo, dbDir, root); err != nil {
				t.Fatal(err)
			}
			requireNoEntry(t, dbDir, adoptedRootsFile)
			if len(undo.dirs) != 0 {
				t.Fatalf("undo dirs = %v, want none", undo.dirs)
			}
		})
	}
	t.Run("made root", func(t *testing.T) {
		dbDir := t.TempDir()
		root := filepath.Join(t.TempDir(), "store")
		undo := &createUndo{m: m}
		if err := m.makeStoreRoot(undo, dbDir, root); err != nil {
			t.Fatal(err)
		}
		dev, ino, known, err := dirIdentity(root)
		if err != nil {
			t.Fatal(err)
		}
		if !known {
			t.Skip("the platform reports no directory identity")
		}
		records, err := readAdoptedRoots(dbDir)
		if err != nil {
			t.Fatal(err)
		}
		if got := records[root]; !got.Made || got.Dev != dev || got.Ino != ino || got.Token != "" {
			t.Fatalf("record = %+v, want Made with identity %d/%d and no token", got, dev, ino)
		}
	})
	t.Run("mkdir fails", func(t *testing.T) {
		dbDir := t.TempDir()
		file := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := m.makeStoreRoot(&createUndo{m: m}, dbDir, filepath.Join(file, "store")); err == nil {
			t.Fatal("makeStoreRoot under a file = nil, want the mkdir failure")
		}
		requireNoEntry(t, dbDir, adoptedRootsFile)
	})
}

// Unreadable records fail a relocation's and an update's rewrite of them,
// and leave the file as it was.
func TestStoreRootRecords_UnreadableFailsTheRewrite(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	for name, rewrite := range map[string]func(dbDir string) error{
		"relocate": func(dbDir string) error { return m.relocateStoreRoots(dbDir, "/from", "/to", false) },
		"update": func(dbDir string) error {
			return m.writeStoreRoot(dbDir, "/root", func(r *storeRootRecord) { r.Token = "tok" })
		},
	} {
		t.Run(name, func(t *testing.T) {
			dbDir := corruptRootsDir(t)
			requireRootsReadError(t, rewrite(dbDir), dbDir)
			data, err := os.ReadFile(filepath.Join(dbDir, adoptedRootsFile))
			if err != nil || string(data) != "{" {
				t.Fatalf("records = %q, %v; want them left as they were", data, err)
			}
		})
	}
}

// prepareStoreRoot checks only a root the create made and marked: an
// unrecorded root, a record without Made or without a token pass
// untouched, unreadable records fail it, and a root that is not a
// directory is refused.
func TestPrepareStoreRoot_ChecksEveryMadeRoot(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	recorded := func(t *testing.T, root string, rec storeRootRecord) string {
		t.Helper()
		dbDir := t.TempDir()
		if err := m.writeStoreRoot(dbDir, root, func(r *storeRootRecord) { *r = rec }); err != nil {
			t.Fatal(err)
		}
		return dbDir
	}
	t.Run("no root", func(t *testing.T) {
		if err := m.prepareStoreRoot(corruptRootsDir(t), " ", 0); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("unreadable records", func(t *testing.T) {
		dbDir := corruptRootsDir(t)
		root := t.TempDir()
		requireRootsReadError(t, m.prepareStoreRoot(dbDir, root, 0), dbDir)
		requireNoEntry(t, root, storeRootMarker)
	})
	for name, rec := range map[string]*storeRootRecord{
		"unrecorded root": nil,
		"record not made": {Token: "tok"},
	} {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			root := filepath.Join(base, "gone")
			dbDir := t.TempDir()
			if rec != nil {
				dbDir = recorded(t, root, *rec)
			}
			if err := m.prepareStoreRoot(dbDir, root, 0); err != nil {
				t.Fatal(err)
			}
			requireNoEntry(t, base, "gone")
		})
	}
	// A Made root with no token (a default store) is checked too (round 6
	// finding 4): once lost it is refused, never made again.
	t.Run("made, not marked, gone", func(t *testing.T) {
		rootBase := t.TempDir()
		root := filepath.Join(rootBase, "gone")
		dbDir := recorded(t, root, storeRootRecord{Made: true, Dev: 1, Ino: 1})
		var missing *StoreRootMissingError
		if err := m.prepareStoreRoot(dbDir, root, 0); !errors.As(err, &missing) {
			t.Fatalf("err = %v, want *StoreRootMissingError", err)
		}
		requireNoEntry(t, rootBase, "gone")
	})
	t.Run("made, not marked, another directory", func(t *testing.T) {
		root := t.TempDir()
		dbDir := recorded(t, root, storeRootRecord{Made: true, Dev: 1, Ino: 1})
		var swapped *StoreRootSwappedError
		if err := m.prepareStoreRoot(dbDir, root, 0); !errors.As(err, &swapped) || !swapped.Replaced {
			t.Fatalf("err = %v, want *StoreRootSwappedError (replaced)", err)
		}
		requireNoEntry(t, root, storeRootMarker)
	})
	t.Run("not a directory", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(root, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		dbDir := recorded(t, root, storeRootRecord{Made: true, Token: "tok", Dev: 1, Ino: 1})
		var swapped *StoreRootSwappedError
		if err := m.prepareStoreRoot(dbDir, root, 0); !errors.As(err, &swapped) || swapped.Replaced {
			t.Fatalf("err = %v, want *StoreRootSwappedError (not a directory)", err)
		}
	})
}

// A relocation gives a Made root's record the identity of the copy the
// move put at the new path when the copy holds the root's marker, so the
// relocated root opens; a copy not in place, or a root with no token to
// prove the copy by, fails the relocation before any record names the new
// path (round 8 finding 6); a directory at the new path without the root's
// marker is refused.
// requireNoRecordAt fails t when dbDir's root records name path.
func requireNoRecordAt(t *testing.T, dbDir, path string) {
	t.Helper()
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := records[path]; ok {
		t.Fatalf("record at %q = %+v, want none", path, got)
	}
}

func TestRelocateStoreRoots_RootTakesTheCopysIdentityOnItsMarker(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	from, to := t.TempDir(), t.TempDir()
	src := filepath.Join(from, "db")
	if err := os.Mkdir(src, 0o700); err != nil {
		t.Fatal(err)
	}
	dev, ino, known, err := dirIdentity(src)
	if err != nil || !known {
		t.Skipf("no directory identity on this platform (err %v)", err)
	}
	record := func(t *testing.T, rec storeRootRecord) string {
		t.Helper()
		dbDir := t.TempDir()
		if err := m.writeStoreRoot(dbDir, src, func(r *storeRootRecord) { *r = rec }); err != nil {
			t.Fatal(err)
		}
		return dbDir
	}
	moved := filepath.Join(to, "db")

	t.Run("copy not in place", func(t *testing.T) {
		dbDir := record(t, storeRootRecord{Made: true, Token: "tok", Dev: dev, Ino: ino})
		if err := m.relocateStoreRoots(dbDir, from, to, false); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("relocate with no copy in place = %v, want os.ErrNotExist", err)
		}
		requireNoRecordAt(t, dbDir, moved)
	})
	if err := os.Mkdir(moved, 0o700); err != nil {
		t.Fatal(err)
	}
	movedDev, movedIno, _, err := dirIdentity(moved)
	if err != nil {
		t.Fatal(err)
	}
	var swapped *StoreRootSwappedError
	t.Run("a root with no token fails the relocation", func(t *testing.T) {
		// No token to prove the copy by: a record for the new path would
		// be refused there by the next open, so none is written.
		dbDir := record(t, storeRootRecord{Made: true, Dev: dev, Ino: ino})
		var unproven *StoreRootUnprovenError
		if err := m.relocateStoreRoots(dbDir, from, to, false); !errors.As(err, &unproven) || unproven.Root != moved {
			t.Fatalf("relocate of a root with no token = %v, want *StoreRootUnprovenError at %q", err, moved)
		}
		requireNoRecordAt(t, dbDir, moved)
	})
	t.Run("marked takes the copy's identity", func(t *testing.T) {
		if err := writeStoreMarker(moved, "tok"); err != nil {
			t.Fatal(err)
		}
		dbDir := record(t, storeRootRecord{Made: true, Token: "tok", Dev: dev, Ino: ino})
		if err := m.relocateStoreRoots(dbDir, from, to, false); err != nil {
			t.Fatal(err)
		}
		records, err := readAdoptedRoots(dbDir)
		if err != nil {
			t.Fatal(err)
		}
		if got := records[moved]; got.Token != "tok" || !got.Made || got.Dev != movedDev || got.Ino != movedIno {
			t.Fatalf("relocated marked record = %+v, want the token and the copy's identity %d/%d", got, movedDev, movedIno)
		}
		if err := m.prepareStoreRoot(dbDir, moved, 0); err != nil {
			t.Fatalf("prepare of the relocated copy = %v, want nil", err)
		}
		if err := m.prepareStoreRoot(dbDir, src, 0); err != nil {
			t.Fatalf("prepare of the source, kept until forget = %v, want nil", err)
		}
	})
	// Round 7 finding 4 of go-qrdb#923 (D4): a directory that replaced the
	// verified copy before the relocation holds no marker with the root's
	// token. The relocation refuses it and records nothing at the new
	// path, so no later open accepts the replacement.
	t.Run("replaced copy is refused", func(t *testing.T) {
		for _, marker := range []string{"", "another"} {
			if err := os.Remove(filepath.Join(moved, storeRootMarker)); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			if marker != "" {
				if err := writeStoreMarker(moved, marker); err != nil {
					t.Fatal(err)
				}
			}
			dbDir := record(t, storeRootRecord{Made: true, Token: "tok", Dev: dev, Ino: ino})
			if err := m.relocateStoreRoots(dbDir, from, to, false); !errors.As(err, &swapped) {
				t.Fatalf("relocation onto a replacement with marker %q = %v, want *StoreRootSwappedError", marker, err)
			}
			records, err := readAdoptedRoots(dbDir)
			if err != nil {
				t.Fatal(err)
			}
			if got, ok := records[moved]; ok {
				t.Fatalf("relocation onto a replacement with marker %q recorded %+v at the new path, want nothing", marker, got)
			}
		}
	})
}

// An open marks a root the create made and left unmarked, once its
// identity proves it, so a move's copy carries the marker the relocation
// checks (round 7 finding 4 of go-qrdb#923, D4).
func TestPrepareStoreRoot_MarksAProvenUnmarkedRoot(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	root := filepath.Join(t.TempDir(), "db")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	dev, ino, known, err := dirIdentity(root)
	if err != nil || !known {
		t.Skipf("no directory identity on this platform (err %v)", err)
	}
	dbDir := t.TempDir()
	if err := m.writeStoreRoot(dbDir, root, func(r *storeRootRecord) { *r = storeRootRecord{Made: true, Dev: dev, Ino: ino} }); err != nil {
		t.Fatal(err)
	}
	if err := m.prepareStoreRoot(dbDir, root, 0); err != nil {
		t.Fatalf("prepare = %v, want nil", err)
	}
	rec := mustRootRecord(t, dbDir, root)
	token, err := markerToken(root)
	if err != nil || rec.Token == "" || token != rec.Token {
		t.Fatalf("after the open: record %+v, marker %q (%v); want a token in both", rec, token, err)
	}
}

// The removal helpers fail, naming the path, on a path that is not a
// directory, and syncAncestors fails when a parent cannot be synced.
func TestStoreRootRemovalHelpers_Failures(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := removeEmptyDir(file); err == nil || !strings.Contains(err.Error(), file) {
		t.Fatalf("removeEmptyDir(file) = %v, want a failure naming %s", err, file)
	}
	if _, err := clearDBDir(file); err == nil {
		t.Fatal("clearDBDir(file) = nil, want a failure")
	}
	if _, err := os.Stat(file); err != nil {
		t.Fatalf("the file was touched: %v", err)
	}
	gone := filepath.Join(t.TempDir(), "gone", "child")
	if err := syncAncestors(gone, filepath.Dir(filepath.Dir(gone))); err == nil {
		t.Fatal("syncAncestors with an absent parent = nil, want a failure")
	}
}

// syncAncestors syncs only the parent of a directory outside top.
func TestSyncAncestors_OutsideTop(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "a", "b")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := syncAncestors(dir, filepath.Join(base, "other")); err != nil {
		t.Fatal(err)
	}
}

// A relocation's retry, finding the new path already recorded by an earlier
// attempt, proves the directory there again before it publishes the path:
// a copy gone since, or another directory put there, fails the retry, and
// the record keeps the identity it had (round 9 finding 4).
func TestRelocateStoreRoots_RetryProvesTheCopyAgain(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	from, to := t.TempDir(), t.TempDir()
	src := filepath.Join(from, "db")
	rec := markedRoot(t, src, "tok")
	moved := filepath.Join(to, "db")
	if err := os.Mkdir(moved, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeStoreMarker(moved, "tok"); err != nil {
		t.Fatal(err)
	}
	dbDir := t.TempDir()
	writeRootRecords(t, dbDir, map[string]storeRootRecord{src: rec})
	if err := m.relocateStoreRoots(dbDir, from, to, false); err != nil {
		t.Fatalf("first attempt: %v", err)
	}
	first := mustRootRecord(t, dbDir, moved)

	if err := os.Rename(moved, moved+".gone"); err != nil {
		t.Fatal(err)
	}
	if err := m.relocateStoreRoots(dbDir, from, to, false); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retry with the copy gone = %v, want os.ErrNotExist", err)
	}
	if err := os.Mkdir(moved, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeStoreMarker(moved, "other"); err != nil {
		t.Fatal(err)
	}
	var swapped *StoreRootSwappedError
	if err := m.relocateStoreRoots(dbDir, from, to, false); !errors.As(err, &swapped) {
		t.Fatalf("retry onto another directory = %v, want *StoreRootSwappedError", err)
	}
	if got := mustRootRecord(t, dbDir, moved); got != first {
		t.Fatalf("record after the refused retries = %+v, want %+v", got, first)
	}
}

// lockDir sets name below root, or root itself for ".", to mode for the rest
// of the test. File permissions do not bind the superuser, so a test that
// needs them is skipped there.
func lockDir(t *testing.T, root, name string, mode os.FileMode) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("file permissions do not bind root")
	}
	testfs.HoldMode(t, root, name, mode)
}

// recordedRoot returns a manager, its catalog directory and a store root
// recorded there as made by this process, with token as its recorded token.
func recordedRoot(t *testing.T, token string) (m *Manager, dbDir, root string, rec storeRootRecord) {
	t.Helper()
	m = &Manager{dataDir: t.TempDir()}
	dbDir = filepath.Join(m.dataDir, "db")
	root = filepath.Join(t.TempDir(), "store")
	for _, dir := range []string{dbDir, root} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	dev, ino, known, err := dirIdentity(root)
	if err != nil || !known {
		t.Fatalf("dirIdentity = known %v, %v", known, err)
	}
	rec = storeRootRecord{Made: true, Token: token, Dev: dev, Ino: ino, Generation: 1}
	if err := m.writeStoreRoot(dbDir, root, func(r *storeRootRecord) { *r = rec }); err != nil {
		t.Fatal(err)
	}
	return m, dbDir, root, rec
}

// underFile returns a path below a regular file, which no lookup can reach.
func underFile(t *testing.T) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "file")
	writeRootEntry(t, file, "x")
	return filepath.Join(file, "x")
}

func writeRootEntry(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

// closedRoot returns a handle on a directory that is closed already.
func closedRoot(t *testing.T) *os.Root {
	t.Helper()
	dir, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

// lockedTree makes dir/sub/child, with sub read-only, so sub cannot be
// removed.
func lockedTree(t *testing.T, dir string) string {
	t.Helper()
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	writeRootEntry(t, filepath.Join(sub, "child"), "data")
	lockDir(t, dir, "sub", 0o500)
	return sub
}

// A root or a record file that cannot be inspected, read or written stops
// the operation with that error: no store root is taken for absent, owned
// or removed on a failed check.
func TestStoreRoots_FailedChecksAreReported(t *testing.T) {
	made := storeRootRecord{Made: true, Token: "mine", Ino: 1}
	tests := []struct {
		name string
		run  func(t *testing.T) error
		is   error
		text string
	}{
		{"adopt a path below a file", func(t *testing.T) error {
			_, _, err := resolveAdoptedRoot("db", underFile(t))
			return err
		}, syscall.ENOTDIR, "adopt data directory"},
		{"note a path below a file", func(t *testing.T) error {
			return (&Manager{}).noteStoreRoot(t.TempDir(), underFile(t))
		}, syscall.ENOTDIR, "record store root"},
		{"record an absent made root", func(t *testing.T) error {
			return (&Manager{}).recordMadeRoot(t.TempDir(), filepath.Join(t.TempDir(), "gone"), 1)
		}, os.ErrNotExist, "record store root"},
		{"claim a cleared root that cannot be retired", func(t *testing.T) error {
			parent := t.TempDir()
			root := filepath.Join(parent, "store")
			if err := os.Mkdir(root, 0o700); err != nil {
				t.Fatal(err)
			}
			lockDir(t, parent, ".", 0o500)
			return (&Manager{}).claimClearedRoot(t.TempDir(), root, 2, mkdirStoreRoot)
		}, os.ErrPermission, "remove directory"},
		{"claim a cleared root that cannot be made", func(t *testing.T) error {
			return (&Manager{}).claimClearedRoot(t.TempDir(), filepath.Join(t.TempDir(), "store"), 2,
				func(string) (bool, error) { return false, os.ErrPermission })
		}, os.ErrPermission, "make store root"},
		{"forget roots in a read-only catalog directory", func(t *testing.T) error {
			m, dbDir, _, _ := recordedRoot(t, "mine")
			lockDir(t, dbDir, ".", 0o500)
			return m.forgetEarlierRoots(dbDir, 2, true)
		}, os.ErrPermission, "forget earlier store roots"},
		{"legacy root below a file", func(t *testing.T) error {
			gone, err := legacyRootGone(underFile(t), made)
			if gone {
				t.Error("legacyRootGone = true for a root that could not be checked")
			}
			return err
		}, syscall.ENOTDIR, "check store root"},
		{"relocate in a read-only catalog directory", func(t *testing.T) error {
			m := &Manager{dataDir: t.TempDir()}
			dbDir := t.TempDir()
			from, to := t.TempDir(), t.TempDir()
			if err := m.writeStoreRoot(dbDir, filepath.Join(from, "db"), func(r *storeRootRecord) { r.Generation = 1 }); err != nil {
				t.Fatal(err)
			}
			lockDir(t, dbDir, ".", 0o500)
			return m.relocateStoreRoots(dbDir, from, to, false)
		}, os.ErrPermission, "relocate store roots"},
		{"copied root below a file", func(t *testing.T) error {
			rec := made
			return copiedRootIdentity(&rec, underFile(t))
		}, syscall.ENOTDIR, "check store root"},
		{"copied root that cannot be opened", func(t *testing.T) error {
			root := t.TempDir()
			lockDir(t, root, ".", 0)
			rec := made
			return copiedRootIdentity(&rec, root)
		}, os.ErrPermission, "check copied store root"},
		{"copied root with an unreadable marker", func(t *testing.T) error {
			root := t.TempDir()
			writeRootEntry(t, filepath.Join(root, storeRootMarker), "mine")
			lockDir(t, root, storeRootMarker, 0)
			rec := made
			return copiedRootIdentity(&rec, root)
		}, os.ErrPermission, "read store root marker"},
		{"cleared root that cannot be opened", func(t *testing.T) error {
			root := t.TempDir()
			lockDir(t, root, ".", 0)
			return refuseClearedRoot(root)
		}, os.ErrPermission, "open store root"},
		{"prepare a root with an unreadable marker", func(t *testing.T) error {
			m, dbDir, root, _ := recordedRoot(t, "mine")
			writeRootEntry(t, filepath.Join(root, storeRootMarker), "mine")
			lockDir(t, root, storeRootMarker, 0)
			return m.prepareStoreRoot(dbDir, root, 1)
		}, os.ErrPermission, "read store root marker"},
		{"own an absent root", func(t *testing.T) error {
			return requireOwnStoreRoot(filepath.Join(t.TempDir(), "gone"), made)
		}, os.ErrNotExist, "check store root"},
		{"open a root below a file", func(t *testing.T) error {
			_, err := openOwnStoreRoot(t.TempDir(), underFile(t))
			return err
		}, syscall.ENOTDIR, "check store root"},
		{"open a root without access", func(t *testing.T) error {
			_, dbDir, root, _ := recordedRoot(t, "mine")
			lockDir(t, root, ".", 0)
			_, err := openOwnStoreRoot(dbDir, root)
			return err
		}, os.ErrPermission, "open store root"},
		{"open a root with an unreadable marker", func(t *testing.T) error {
			_, dbDir, root, _ := recordedRoot(t, "mine")
			writeRootEntry(t, filepath.Join(root, storeRootMarker), "mine")
			lockDir(t, root, storeRootMarker, 0)
			_, err := openOwnStoreRoot(dbDir, root)
			return err
		}, os.ErrPermission, "read store root marker"},
		{"own a closed handle", func(t *testing.T) error {
			return ownOpenedRoot("root", made, true, closedRoot(t))
		}, os.ErrClosed, "check store root"},
		{"read the marker of a closed handle", func(t *testing.T) error {
			_, err := openedMarkerToken("root", closedRoot(t))
			return err
		}, os.ErrClosed, "read store root marker"},
		{"count the entries of a closed handle", func(t *testing.T) error {
			_, err := openedEntries(closedRoot(t))
			return err
		}, os.ErrClosed, ""},
		{"list the names of a closed handle", func(t *testing.T) error {
			_, err := openedNames(closedRoot(t))
			return err
		}, os.ErrClosed, ""},
		{"write a marker through a closed handle", func(t *testing.T) error {
			return writeOpenedMarker("root", closedRoot(t), "mine")
		}, os.ErrClosed, "mark store root"},
		{"write a marker in an absent root", func(t *testing.T) error {
			return writeStoreMarker(filepath.Join(t.TempDir(), "gone"), "mine")
		}, os.ErrNotExist, "mark store root"},
		{"mark an absent root", func(t *testing.T) error {
			return markOwnStoreRoot(filepath.Join(t.TempDir(), "gone"), made, "mine", nil)
		}, os.ErrNotExist, "mark store root"},
		{"mark a root whose record fails", func(t *testing.T) error {
			_, _, root, rec := recordedRoot(t, "")
			err := markOwnStoreRoot(root, rec, "mine", func() error { return errInjected })
			requireNoEntry(t, root, storeRootMarker)
			return err
		}, errInjected, ""},
		{"mark a root whose marker is a directory", func(t *testing.T) error {
			_, _, root, rec := recordedRoot(t, "")
			if err := os.MkdirAll(filepath.Join(root, storeRootMarker, "child"), 0o700); err != nil {
				t.Fatal(err)
			}
			return markOwnStoreRoot(root, rec, "mine", nil)
		}, nil, "mark store root"},
		{"mark a root removed meanwhile", func(t *testing.T) error {
			_, _, root, rec := recordedRoot(t, "")
			base := filepath.Dir(root)
			storeRootMarkHook = func(root string) {
				if err := renameIn(base, root, root+".moved"); err != nil {
					t.Error(err)
				}
			}
			defer func() { storeRootMarkHook = nil }()
			return markOwnStoreRoot(root, rec, "mine", nil)
		}, os.ErrNotExist, "mark store root"},
		{"record a root in an absent catalog directory", func(t *testing.T) error {
			return (&Manager{}).writeStoreRoot(filepath.Join(t.TempDir(), "gone"), "root", func(*storeRootRecord) {})
		}, os.ErrNotExist, "record store root"},
		{"read records from a directory", func(t *testing.T) error {
			dbDir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dbDir, adoptedRootsFile), 0o700); err != nil {
				t.Fatal(err)
			}
			_, err := readAdoptedRoots(dbDir)
			return err
		}, syscall.EISDIR, "read store roots"},
		{"read the marker below a file", func(t *testing.T) error {
			_, err := markerToken(filepath.Dir(underFile(t)))
			return err
		}, syscall.ENOTDIR, "read store root marker"},
		{"remove an unproven absent root", func(t *testing.T) error {
			return removeUnprovenRoot(t.TempDir(), filepath.Join(t.TempDir(), "gone"))
		}, os.ErrNotExist, "list store root"},
		{"remove an owned root with a locked entry", func(t *testing.T) error {
			_, dbDir, root, _ := recordedRoot(t, "")
			sub := lockedTree(t, root)
			err := removeStoreRoot(dbDir, root)
			if _, serr := os.Stat(filepath.Join(sub, "child")); serr != nil {
				t.Errorf("the locked entry is gone: %v", serr)
			}
			return err
		}, os.ErrPermission, "remove store entry"},
		{"remove an owned root whose marker is a directory", func(t *testing.T) error {
			_, dbDir, root, _ := recordedRoot(t, "")
			if err := os.MkdirAll(filepath.Join(root, storeRootMarker, "child"), 0o700); err != nil {
				t.Fatal(err)
			}
			return removeStoreRoot(dbDir, root)
		}, syscall.ENOTEMPTY, "remove store root marker"},
		{"remove an owned root in a read-only parent", func(t *testing.T) error {
			_, dbDir, root, _ := recordedRoot(t, "")
			lockDir(t, filepath.Dir(root), ".", 0o500)
			return removeStoreRoot(dbDir, root)
		}, os.ErrPermission, "remove store root"},
		{"remove an empty directory in a read-only parent", func(t *testing.T) error {
			_, _, root, _ := recordedRoot(t, "")
			lockDir(t, filepath.Dir(root), ".", 0o500)
			return removeEmptyDir(root)
		}, os.ErrPermission, "remove store root"},
		{"open a made directory below a file", func(t *testing.T) error {
			_, err := openMadeDir(madeDir{path: underFile(t)})
			return err
		}, syscall.ENOTDIR, "check store root"},
		{"open a made directory without access", func(t *testing.T) error {
			root := t.TempDir()
			lockDir(t, root, ".", 0)
			_, err := openMadeDir(madeDir{path: root})
			return err
		}, os.ErrPermission, "open directory"},
		{"remove a made directory with a locked entry", func(t *testing.T) error {
			root := t.TempDir()
			info, err := os.Lstat(root)
			if err != nil {
				t.Fatal(err)
			}
			lockedTree(t, root)
			return removeMadeDir(madeDir{path: root, info: info})
		}, os.ErrPermission, "remove "},
		{"clear a catalog directory with a locked entry", func(t *testing.T) error {
			dbDir := t.TempDir()
			lockedTree(t, dbDir)
			_, err := clearDBDir(dbDir)
			return err
		}, os.ErrPermission, ""},
		{"retire a catalog directory that is a file", func(t *testing.T) error {
			cleared, err := clearDBDir(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			return retireDBDir(filepath.Dir(underFile(t)), cleared)
		}, nil, "not a directory"},
		{"retire a read-only catalog directory", func(t *testing.T) error {
			_, dbDir, _, _ := recordedRoot(t, "")
			cleared, err := clearDBDir(dbDir)
			if err != nil {
				t.Fatal(err)
			}
			lockDir(t, dbDir, ".", 0o500)
			return retireDBDir(dbDir, cleared)
		}, os.ErrPermission, adoptedRootsFile},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.run(t)
			if err == nil || (tc.is != nil && !errors.Is(err, tc.is)) || !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("err = %v, want %v naming %q", err, tc.is, tc.text)
			}
		})
	}
}

// Every operation on a catalog directory whose record file cannot be
// decoded reports the read, and changes nothing.
func TestStoreRoots_CorruptRecordsAreReported(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	root := t.TempDir()
	tests := []struct {
		name string
		run  func(dbDir string) error
	}{
		{"make", func(dbDir string) error { return m.makeStoreRoot(&createUndo{m: m}, dbDir, root) }},
		{"forget", func(dbDir string) error { return m.forgetEarlierRoots(dbDir, 1, false) }},
		{"check", func(dbDir string) error { return checkStoreRoot(dbDir, root) }},
		{"open", func(dbDir string) error { _, err := openOwnStoreRoot(dbDir, root); return err }},
		{"remove", func(dbDir string) error { return removeStoreRoot(dbDir, root) }},
		{"clear", func(dbDir string) error { _, err := clearDBDir(dbDir); return err }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dbDir := corruptRootsDir(t)
			requireRootsReadError(t, tc.run(dbDir), dbDir)
			if _, err := os.Lstat(root); err != nil {
				t.Fatalf("the store root after a failed read: %v", err)
			}
		})
	}
}

// A path that no longer names the directory its record describes is refused
// as swapped.
func TestStoreRoots_SwappedRootsAreRefused(t *testing.T) {
	t.Run("made elsewhere while claimed", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "store")
		err := (&Manager{}).claimClearedRoot(t.TempDir(), root, 2, func(string) (bool, error) { return false, nil })
		requireReplaced(t, err)
	})
	t.Run("a link to the marked root", func(t *testing.T) {
		_, _, root, rec := recordedRoot(t, "")
		link := root + ".link"
		if err := os.Symlink(root, link); err != nil {
			t.Fatal(err)
		}
		requireReplaced(t, markOwnStoreRoot(link, rec, "mine", nil))
		requireNoEntry(t, root, storeRootMarker)
	})
	t.Run("a legacy root replaced by a file", func(t *testing.T) {
		gone, err := legacyRootGone(filepath.Dir(underFile(t)), storeRootRecord{Made: true})
		if err != nil || !gone {
			t.Fatalf("legacyRootGone = (%v, %v), want gone", gone, err)
		}
	})
	t.Run("a legacy root marked by another store", func(t *testing.T) {
		root := t.TempDir()
		writeRootEntry(t, filepath.Join(root, storeRootMarker), "theirs")
		gone, err := legacyRootGone(root, storeRootRecord{Made: true, Token: "mine"})
		if err != nil || !gone {
			t.Fatalf("legacyRootGone = (%v, %v), want gone", gone, err)
		}
	})
	t.Run("a record without an identity", func(t *testing.T) {
		root := t.TempDir()
		requireReplaced(t, requireOwnStoreRoot(root, storeRootRecord{Made: true}))
	})
}

// With nothing recorded or nothing in place there is nothing to do.
func TestStoreRoots_NothingToDo(t *testing.T) {
	if err := (&Manager{}).forgetEarlierRoots(corruptRootsDir(t), 0, true); err != nil {
		t.Errorf("forgetEarlierRoots without a generation = %v, want nil", err)
	}
	if err := checkStoreRoot(corruptRootsDir(t), " "); err != nil {
		t.Errorf("checkStoreRoot without a root = %v, want nil", err)
	}
	rec := storeRootRecord{Adopted: "/adopted"}
	if err := copiedRootIdentity(&rec, underFile(t)); err != nil || rec != (storeRootRecord{Adopted: "/adopted"}) {
		t.Errorf("copiedRootIdentity of a root not made = %v, record %+v; want both unchanged", err, rec)
	}
	if dir, err := openMadeDir(madeDir{path: filepath.Join(t.TempDir(), "gone")}); dir != nil || err != nil {
		t.Errorf("openMadeDir of an absent directory = (%v, %v), want nothing", dir, err)
	}
	dbDir := t.TempDir()
	cleared, err := clearDBDir(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dbDir); err != nil {
		t.Fatal(err)
	}
	if err := retireDBDir(dbDir, cleared); err != nil {
		t.Errorf("retireDBDir of an absent directory = %v, want nil", err)
	}
	marked := t.TempDir()
	if err := os.Mkdir(filepath.Join(marked, storeRootMarker), 0o700); err != nil {
		t.Fatal(err)
	}
	if token, err := markerToken(marked); token != "" || err != nil {
		t.Errorf("markerToken of a directory = (%q, %v), want no token", token, err)
	}
}
