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
// create that made it keeps: its token and identity.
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
	return storeRootRecord{Token: token, Dev: dev, Ino: ino}
}

// TestRemoveStoreRoot_WithoutARecordRemovesOnlyAnEmptyRoot pins D1 (go-qrdb
// #923 review, P0): a root no create recorded making -- one that existed
// before the create -- is never emptied: its files stay, and only an empty
// one is removed.
func TestRemoveStoreRoot_WithoutARecordRemovesOnlyAnEmptyRoot(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	root := filepath.Join(t.TempDir(), "store")
	files := []string{"operator.txt", filepath.Join("keep", "me")}
	writeForeign(t, root, files...)
	if err := removeStoreRoot(dbDir, root); err != nil {
		t.Fatalf("removeStoreRoot of an unrecorded root: %v", err)
	}
	requireForeign(t, "after the drop", root, files, []string{"keep", "operator.txt"})

	empty := filepath.Join(t.TempDir(), "empty")
	if err := os.MkdirAll(empty, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := removeStoreRoot(dbDir, empty); err != nil {
		t.Fatalf("removeStoreRoot of an unrecorded empty root: %v", err)
	}
	if _, err := os.Lstat(empty); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unrecorded empty root after the drop: %v, want it removed", err)
	}
}

// TestStoreRoot_EmptyReplacementIsNotTheStores pins D4 (go-qrdb #923
// review): an empty directory an operator put at the root, after the
// marked one moved away, is neither marked by a reopen nor removed by a
// drop; only the record of a drop cut off part way (Removing) lets a drop
// take an emptied root without its marker.
func TestStoreRoot_EmptyReplacementIsNotTheStores(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	root := filepath.Join(t.TempDir(), "store")
	rec := markedRoot(t, root, "tok")
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	if err := os.Rename(root, root+".moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatal(err)
	}

	if err := restoreStoreMarker(dbDir, root, probeStoreRoot(root)); err != nil {
		t.Fatalf("restoreStoreMarker: %v", err)
	}
	if token, err := markerToken(root); err != nil || token != "" {
		t.Fatalf("marker of the replacement after a reopen = %q, %v; want none", token, err)
	}
	var swapped *StoreRootSwappedError
	if err := removeStoreRoot(dbDir, root); !errors.As(err, &swapped) || !swapped.Replaced {
		t.Fatalf("removeStoreRoot of the replacement = %v, want *StoreRootSwappedError (Replaced)", err)
	}
	if _, err := os.Lstat(root); err != nil {
		t.Fatalf("replacement after the refused drop: %v, want it kept", err)
	}

	rec.Removing = true
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	if err := removeStoreRoot(dbDir, root); err != nil {
		t.Fatalf("removeStoreRoot of an emptied root mid-removal: %v", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("emptied root after the resumed drop: %v, want it removed", err)
	}
}

// TestStoreRoot_TheMarkedDirectoryEmptiedIsStillTheStores pins that the
// directory the create marked, emptied of its marker, is known by its
// identity: a reopen marks it again and a drop removes it.
func TestStoreRoot_TheMarkedDirectoryEmptiedIsStillTheStores(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	root := filepath.Join(t.TempDir(), "store")
	rec := markedRoot(t, root, "tok")
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	if err := os.Remove(filepath.Join(root, storeRootMarker)); err != nil {
		t.Fatal(err)
	}
	if err := removeStoreRoot(dbDir, root); err != nil {
		t.Fatalf("removeStoreRoot of the emptied marked root: %v", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("emptied marked root after the drop: %v, want it removed", err)
	}

	rec = markedRoot(t, root, "tok")
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	if err := os.Remove(filepath.Join(root, storeRootMarker)); err != nil {
		t.Fatal(err)
	}
	if err := restoreStoreMarker(dbDir, root, probeStoreRoot(root)); err != nil {
		t.Fatalf("restoreStoreMarker: %v", err)
	}
	if token, err := markerToken(root); err != nil || token != "tok" {
		t.Fatalf("marker after a reopen = %q, %v; want tok", token, err)
	}
}

// TestStoreRoot_AnAbsentRootIsMadeAndRecordedByTheOpen pins that an open
// that makes a missing root marks it and records the new directory's
// identity, so a later drop knows it.
func TestStoreRoot_AnAbsentRootIsMadeAndRecordedByTheOpen(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	root := filepath.Join(t.TempDir(), "store")
	rec := markedRoot(t, root, "tok")
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	if err := os.Rename(root, root+".moved"); err != nil {
		t.Fatal(err)
	}
	before := probeStoreRoot(root)
	if before != storeRootAbsent {
		t.Fatalf("probe of a missing root = %v, want absent", before)
	}
	if err := os.MkdirAll(root, 0o750); err != nil { // the store's open makes it
		t.Fatal(err)
	}
	if err := restoreStoreMarker(dbDir, root, before); err != nil {
		t.Fatalf("restoreStoreMarker: %v", err)
	}
	if token, err := markerToken(root); err != nil || token != "tok" {
		t.Fatalf("marker of the made root = %q, %v; want tok", token, err)
	}
	dev, ino, _, err := dirIdentity(root)
	if err != nil {
		t.Fatal(err)
	}
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if got := records[root]; got.Dev != dev || got.Ino != ino || got.Token != "tok" {
		t.Fatalf("record after the open = %+v, want token tok and identity %d/%d", got, dev, ino)
	}
}
