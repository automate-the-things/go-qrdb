package database

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// writeRootRecords writes records as dbDir's adoptedRootsFile.
func writeRootRecords(t *testing.T, dbDir string, records map[string]storeRootRecord) {
	t.Helper()
	data, err := json.Marshal(records)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dbDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(dbDir, adoptedRootsFile, data); err != nil {
		t.Fatal(err)
	}
}

// markedRoot makes root, marks it with token and returns the record a
// create that made it keeps: Made, its token and identity.
func markedRoot(t *testing.T, root, token string) storeRootRecord {
	t.Helper()
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := writeStoreMarker(root, token); err != nil {
		t.Fatal(err)
	}
	dev, ino, known, err := dirIdentity(root)
	if err != nil {
		t.Fatal(err)
	}
	if !known {
		t.Skip("no directory identity on this platform")
	}
	return storeRootRecord{Made: true, Token: token, Dev: dev, Ino: ino}
}

// requireUnproven fails the test unless err is *StoreRootUnprovenError for
// root.
func requireUnproven(t *testing.T, err error, root string) {
	t.Helper()
	var unproven *StoreRootUnprovenError
	if !errors.As(err, &unproven) || unproven.Root != root {
		t.Fatalf("err = %v, want *StoreRootUnprovenError for %s", err, root)
	}
}

// requireReplaced fails the test unless err is *StoreRootSwappedError with
// Replaced.
func requireReplaced(t *testing.T, err error) {
	t.Helper()
	var swapped *StoreRootSwappedError
	if !errors.As(err, &swapped) || !swapped.Replaced {
		t.Fatalf("err = %v, want *StoreRootSwappedError (Replaced)", err)
	}
}

// TestRemoveStoreRoot_WithoutProofRemovesOnlyAnEmptyRoot pins D1 (go-qrdb
// #923 review round 4, P0 and P1): a root no record proves the create's
// own Mkdir made -- one that existed before the create, one an earlier
// version opened, or one recorded (adopted) before the create made it --
// is never emptied. One that holds entries outside the database's own
// directory refuses the drop rather than report success over the files it
// keeps; inside it, clearDBDir removes it next; an empty one is removed.
func TestRemoveStoreRoot_WithoutProofRemovesOnlyAnEmptyRoot(t *testing.T) {
	files := []string{"operator.txt", filepath.Join("keep", "me")}
	t.Run("unrecorded", func(t *testing.T) {
		dbDir := filepath.Join(t.TempDir(), "db")
		root := filepath.Join(t.TempDir(), "store")
		writeForeign(t, root, files...)
		requireUnproven(t, removeStoreRoot(dbDir, root), root)
		requireForeign(t, "after the refused drop", root, files, []string{"keep", "operator.txt"})
	})
	t.Run("recorded before it was made", func(t *testing.T) {
		dbDir := filepath.Join(t.TempDir(), "db")
		parent := t.TempDir()
		root := filepath.Join(parent, "qrdb-db-00")
		writeForeign(t, root, files...)
		writeRootRecords(t, dbDir, map[string]storeRootRecord{root: {Adopted: parent}})
		requireUnproven(t, removeStoreRoot(dbDir, root), root)
		requireForeign(t, "after the refused drop", root, files, []string{"keep", "operator.txt"})
	})
	t.Run("inside the database's directory", func(t *testing.T) {
		dbDir := t.TempDir()
		root := filepath.Join(dbDir, dataSubDir)
		writeForeign(t, root, files...)
		if err := removeStoreRoot(dbDir, root); err != nil {
			t.Fatalf("removeStoreRoot of a legacy root inside dbDir: %v", err)
		}
		requireForeign(t, "left for clearDBDir", root, files, []string{"keep", "operator.txt"})
	})
	t.Run("empty", func(t *testing.T) {
		base := t.TempDir()
		empty := filepath.Join(base, "empty")
		if err := os.MkdirAll(empty, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := removeStoreRoot(filepath.Join(t.TempDir(), "db"), empty); err != nil {
			t.Fatalf("removeStoreRoot of an unrecorded empty root: %v", err)
		}
		requireNoEntry(t, base, "empty")
	})
}

// TestRemoveStoreRoot_MadeUnmarkedRootNeedsItsIdentity pins the round 4
// P0 of go-qrdb#923: a root the create made and never marked is removed
// only while it is still the directory the create's Mkdir made; one put at
// its path since, holding files, is refused and kept.
func TestRemoveStoreRoot_MadeUnmarkedRootNeedsItsIdentity(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	dbDir := t.TempDir()
	base := t.TempDir()
	root := filepath.Join(base, "store")
	if err := m.makeStoreRoot(&createUndo{m: m}, dbDir, root); err != nil {
		t.Fatal(err)
	}
	if rec := mustRootRecord(t, dbDir, root); !rec.Made || rec.Ino == 0 {
		t.Skip("no directory identity on this platform")
	}
	writeForeign(t, root, "store.sst")
	if err := os.Rename(root, root+".moved"); err != nil {
		t.Fatal(err)
	}
	writeForeign(t, root, "operator.txt")
	requireReplaced(t, removeStoreRoot(dbDir, root))
	requireForeign(t, "after the refused drop", root, []string{"operator.txt"}, []string{"operator.txt"})

	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(root+".moved", root); err != nil {
		t.Fatal(err)
	}
	if err := removeStoreRoot(dbDir, root); err != nil {
		t.Fatalf("removeStoreRoot of the made root: %v", err)
	}
	requireNoEntry(t, base, "store")
}

// mustRootRecord returns root's record in dbDir's adoptedRootsFile.
func mustRootRecord(t *testing.T, dbDir, root string) storeRootRecord {
	t.Helper()
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	return records[root]
}

// TestStoreRoot_EmptyReplacementIsNotTheStores pins D4 (go-qrdb #923
// review round 4, P1 earlier 4 and 5): an empty directory put at the root
// after the marked one moved away is neither marked nor opened by a reopen,
// dropping or not, and not removed by a drop; a record written by an
// earlier build with "removing" set does not change that.
func TestStoreRoot_EmptyReplacementIsNotTheStores(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	dbDir := filepath.Join(t.TempDir(), "db")
	root := filepath.Join(t.TempDir(), "store")
	rec := markedRoot(t, root, "tok")
	data, err := json.Marshal(map[string]any{root: map[string]any{
		"made": true, "token": rec.Token, "dev": rec.Dev, "ino": rec.Ino, "removing": true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dbDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(dbDir, adoptedRootsFile, data); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(root, root+".moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}

	requireReplaced(t, m.prepareStoreRoot(dbDir, root, 0))
	if token, err := markerToken(root); err != nil || token != "" {
		t.Fatalf("marker of the replacement after a reopen = %q, %v; want none", token, err)
	}
	requireReplaced(t, checkStoreRoot(dbDir, root))
	requireReplaced(t, removeStoreRoot(dbDir, root))
	if _, err := os.Lstat(root); err != nil {
		t.Fatalf("replacement after the refused drop: %v, want it kept", err)
	}
}

// TestStoreRoot_ForeignMarkerIsRefused pins that a root whose marker names
// another token is refused by a reopen and a drop, and keeps its files.
func TestStoreRoot_ForeignMarkerIsRefused(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	dbDir := filepath.Join(t.TempDir(), "db")
	root := filepath.Join(t.TempDir(), "store")
	rec := markedRoot(t, root, "tok")
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	if err := writeStoreMarker(root, "other"); err != nil {
		t.Fatal(err)
	}
	writeForeign(t, root, "theirs")
	requireReplaced(t, m.prepareStoreRoot(dbDir, root, 0))
	requireReplaced(t, checkStoreRoot(dbDir, root))
	requireReplaced(t, removeStoreRoot(dbDir, root))
	requireForeign(t, "after the refused drop", root, []string{"theirs"}, []string{storeRootMarker, "theirs"})
}

// TestStoreRoot_TheMarkedDirectoryWithoutItsMarkerIsStillTheStores pins
// that the directory the create made, its marker gone, is known by its
// identity: a reopen marks it again and a drop removes it with its entries.
func TestStoreRoot_TheMarkedDirectoryWithoutItsMarkerIsStillTheStores(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	dbDir := filepath.Join(t.TempDir(), "db")
	base := t.TempDir()
	root := filepath.Join(base, "store")
	rec := markedRoot(t, root, "tok")
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	writeForeign(t, root, "store.sst")
	if err := os.Remove(filepath.Join(root, storeRootMarker)); err != nil {
		t.Fatal(err)
	}
	if err := m.prepareStoreRoot(dbDir, root, 0); err != nil {
		t.Fatalf("prepareStoreRoot: %v", err)
	}
	if err := os.Remove(filepath.Join(root, storeRootMarker)); err != nil {
		t.Fatal(err)
	}
	if err := checkStoreRoot(dbDir, root); err != nil {
		t.Fatalf("checkStoreRoot of the unmarked made root: %v", err)
	}
	if err := m.prepareStoreRoot(dbDir, root, 0); err != nil {
		t.Fatalf("prepareStoreRoot: %v", err)
	}
	if token, err := markerToken(root); err != nil || token != "tok" {
		t.Fatalf("marker after a reopen = %q, %v; want tok", token, err)
	}
	if err := os.Remove(filepath.Join(root, storeRootMarker)); err != nil {
		t.Fatal(err)
	}
	if err := removeStoreRoot(dbDir, root); err != nil {
		t.Fatalf("removeStoreRoot of the unmarked made root: %v", err)
	}
	requireNoEntry(t, base, "store")
}

// TestPrepareStoreRoot_AbsentRoot pins the round 4 P1 (earlier 5) and the
// round 5 P1 (a second crash during drop recovery) of go-qrdb#923: a lost
// root is never made again, by an open of a database a drop fenced or of
// any other. Every open is refused, making nothing, so no recovery step
// leaves a directory whose identity differs from the record; the retried
// drop finds nothing to remove, and the check before its teardown passes.
func TestPrepareStoreRoot_AbsentRoot(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	dbDir := filepath.Join(t.TempDir(), "db")
	base := t.TempDir()
	root := filepath.Join(base, "store")
	rec := markedRoot(t, root, "tok")
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	if err := os.Rename(root, root+".moved"); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		var missing *StoreRootMissingError
		if err := m.prepareStoreRoot(dbDir, root, 0); !errors.As(err, &missing) || missing.Root != root {
			t.Fatalf("prepareStoreRoot of a lost root = %v, want *StoreRootMissingError", err)
		}
		requireNoEntry(t, base, "store")
	}
	if got := mustRootRecord(t, dbDir, root); got != rec {
		t.Fatalf("record after the refused opens = %+v, want it unchanged %+v", got, rec)
	}
	if err := checkStoreRoot(dbDir, root); err != nil {
		t.Fatalf("checkStoreRoot of a lost root: %v", err)
	}
	if err := removeStoreRoot(dbDir, root); err != nil {
		t.Fatalf("removeStoreRoot of a lost root: %v", err)
	}
	requireNoEntry(t, base, "store")
}

// TestNoteStoreRoot_RefusesADirectoryTheCreateDidNotMake pins that a store
// opened in a directory other than the one the create's Mkdir made is not
// marked: the create fails rather than claim it.
func TestNoteStoreRoot_RefusesADirectoryTheCreateDidNotMake(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	dbDir := t.TempDir()
	root := filepath.Join(t.TempDir(), "store")
	rec := markedRoot(t, root, "unused")
	rec.Token, rec.Ino = "", rec.Ino+1
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	if err := os.Remove(filepath.Join(root, storeRootMarker)); err != nil {
		t.Fatal(err)
	}
	requireReplaced(t, m.noteStoreRoot(dbDir, root))
	requireNoEntry(t, root, storeRootMarker)
	if got := mustRootRecord(t, dbDir, root); got.Token != "" {
		t.Fatalf("record after the refusal = %+v, want no token", got)
	}
}

// TestMarkOwnStoreRoot_SwapAfterTheProofGetsNoMarker pins round 8 finding 4
// of go-qrdb#923: a directory renamed into the root's place between the
// identity proof and the marker write receives no marker, on a first open's
// marking (noteStoreRoot, through prepareStoreRoot) and on a lost marker's
// rewrite. The proved directory holds the recorded token, and the
// replacement is refused at that open and the next.
func TestMarkOwnStoreRoot_SwapAfterTheProofGetsNoMarker(t *testing.T) {
	for name, token := range map[string]string{"first marking": "", "marker rewrite": "tok"} {
		t.Run(name, func(t *testing.T) {
			m := &Manager{dataDir: t.TempDir()}
			dbDir := t.TempDir()
			root := filepath.Join(t.TempDir(), "store")
			rec := markedRoot(t, root, "unused")
			rec.Token = token
			writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
			if err := os.Remove(filepath.Join(root, storeRootMarker)); err != nil {
				t.Fatal(err)
			}
			proved := root + ".proved"
			storeRootMarkHook = func(string) {
				if err := os.Rename(root, proved); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(root, 0o750); err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(func() { storeRootMarkHook = nil })
			// The path no longer names the proved directory once the marker
			// is written: the open that would follow by the path is refused
			// (round 9 finding 9).
			requireReplaced(t, m.prepareStoreRoot(dbDir, root, 0))
			storeRootMarkHook = nil
			requireNoEntry(t, root, storeRootMarker)
			got := mustRootRecord(t, dbDir, root)
			data, err := os.ReadFile(filepath.Join(proved, storeRootMarker))
			if err != nil || got.Token == "" || string(data) != got.Token {
				t.Fatalf("proved directory's marker = %q, %v; want the recorded token %q", data, err, got.Token)
			}
			requireReplaced(t, m.prepareStoreRoot(dbDir, root, 0))
		})
	}
}
