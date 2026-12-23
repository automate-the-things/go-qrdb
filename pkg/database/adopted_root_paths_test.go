package database

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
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

// requireNoEntry fails the test when path exists.
func requireNoEntry(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s: Lstat err = %v, want it absent", path, err)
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
		requireNoEntry(t, store)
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
		requireNoEntry(t, filepath.Join(dbDir, adoptedRootsFile))
	})
	t.Run("absent root", func(t *testing.T) {
		dbDir := t.TempDir()
		root := filepath.Join(t.TempDir(), "gone")
		if err := m.noteStoreRoot(dbDir, root); err != nil {
			t.Fatal(err)
		}
		requireNoEntry(t, filepath.Join(dbDir, adoptedRootsFile))
		requireNoEntry(t, root)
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
		requireNoEntry(t, filepath.Join(root, storeRootMarker))
	})
	t.Run("root the create did not make", func(t *testing.T) {
		dbDir := t.TempDir()
		root := t.TempDir()
		if err := m.noteStoreRoot(dbDir, root); err != nil {
			t.Fatal(err)
		}
		requireNoEntry(t, filepath.Join(root, storeRootMarker))
		requireNoEntry(t, filepath.Join(dbDir, adoptedRootsFile))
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
			requireNoEntry(t, filepath.Join(dbDir, adoptedRootsFile))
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
		requireNoEntry(t, filepath.Join(dbDir, adoptedRootsFile))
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
		requireNoEntry(t, filepath.Join(root, storeRootMarker))
	})
	for name, rec := range map[string]*storeRootRecord{
		"unrecorded root": nil,
		"record not made": {Token: "tok"},
	} {
		t.Run(name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "gone")
			dbDir := t.TempDir()
			if rec != nil {
				dbDir = recorded(t, root, *rec)
			}
			if err := m.prepareStoreRoot(dbDir, root, 0); err != nil {
				t.Fatal(err)
			}
			requireNoEntry(t, root)
		})
	}
	// A Made root with no token (a default store) is checked too (round 6
	// finding 4): once lost it is refused, never made again.
	t.Run("made, not marked, gone", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "gone")
		dbDir := recorded(t, root, storeRootRecord{Made: true, Dev: 1, Ino: 1})
		var missing *StoreRootMissingError
		if err := m.prepareStoreRoot(dbDir, root, 0); !errors.As(err, &missing) {
			t.Fatalf("err = %v, want *StoreRootMissingError", err)
		}
		requireNoEntry(t, root)
	})
	t.Run("made, not marked, another directory", func(t *testing.T) {
		root := t.TempDir()
		dbDir := recorded(t, root, storeRootRecord{Made: true, Dev: 1, Ino: 1})
		var swapped *StoreRootSwappedError
		if err := m.prepareStoreRoot(dbDir, root, 0); !errors.As(err, &swapped) || !swapped.Replaced {
			t.Fatalf("err = %v, want *StoreRootSwappedError (replaced)", err)
		}
		requireNoEntry(t, filepath.Join(root, storeRootMarker))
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
