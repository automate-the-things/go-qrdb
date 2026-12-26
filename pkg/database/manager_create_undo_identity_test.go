package database

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

// madeDirsForTest records paths, directories a test made, as a create's own
// Mkdir records them (createUndo.mkdirOwn): with the identity each has now.
func madeDirsForTest(t *testing.T, paths ...string) []madeDir {
	t.Helper()
	dirs := make([]madeDir, 0, len(paths))
	for _, p := range paths {
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatalf("made directory %s: %v", p, err)
		}
		dirs = append(dirs, madeDir{path: filepath.Clean(p), info: info})
	}
	return dirs
}

// replaceMadeDirForTest moves the directory at path aside and puts another directory,
// holding one file, in its place: what an ownership refusal at the create
// (noteStoreRoot) finds there. It returns the file.
func replaceMadeDirForTest(t *testing.T, path string) string {
	t.Helper()
	if err := os.Rename(path, path+".moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o750); err != nil {
		t.Fatal(err)
	}
	theirs := filepath.Join(path, "theirs")
	if err := os.WriteFile(theirs, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	return theirs
}

// TestCreateUndo_RunKeepsADirectorySwappedIntoAMadePath rolls back a create
// after another directory was put at the path of one its Mkdir made: the
// rollback removes nothing the replacement holds (review finding 2 of
// PR #2793, round 9).
func TestCreateUndo_RunKeepsADirectorySwappedIntoAMadePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	undo := &createUndo{}
	if made, err := undo.mkdirOwn(path); err != nil || !made {
		t.Fatalf("mkdirOwn = %v, %v", made, err)
	}
	theirs := replaceMadeDirForTest(t, path)
	if err := undo.run(context.Background(), nil); err != nil {
		t.Fatalf("undo: %v", err)
	}
	if _, err := os.Stat(theirs); err != nil {
		t.Fatalf("the rollback removed %s, in a directory put at the path it made: %v", theirs, err)
	}

	// The directory the Mkdir made, unswapped, is removed with what it holds.
	mine := filepath.Join(t.TempDir(), "data")
	undo = &createUndo{}
	if _, err := undo.mkdirOwn(mine); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mine, "own"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := undo.run(context.Background(), nil); err != nil {
		t.Fatalf("undo: %v", err)
	}
	if _, err := os.Stat(mine); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the rollback kept the directory it made: %v", err)
	}
}

// TestCreateUndo_ObjstoreDestroyedOnlyThroughTheMadeDirectory rolls back an
// object-storage create: the store is destroyed through its data directory
// opened and proved the one the create made, and not at all once another
// directory stands at the path (review finding 2 of PR #2793, round 9).
func TestCreateUndo_ObjstoreDestroyedOnlyThroughTheMadeDirectory(t *testing.T) {
	for _, swapped := range []bool{false, true} {
		m := newCatalogManager(slog.Default(), t.TempDir())
		t.Cleanup(func() { _ = m.Close() })
		opener := &fakeObjstoreOpener{}
		m.objstore = opener
		path := filepath.Join(t.TempDir(), "data")
		undo := &createUndo{m: m, name: "obj", objstore: &ObjstoreStore{Name: "obj", DataDir: path}}
		if _, err := undo.mkdirOwn(path); err != nil {
			t.Fatal(err)
		}
		var theirs string
		if swapped {
			theirs = replaceMadeDirForTest(t, path)
		}
		if err := undo.run(context.Background(), nil); err != nil {
			t.Fatalf("undo: %v", err)
		}
		if swapped {
			if len(opener.destroyed) != 0 {
				t.Fatalf("the rollback destroyed the store at %s through a directory put there since", path)
			}
			if _, err := os.Stat(theirs); err != nil {
				t.Fatalf("the rollback removed %s: %v", theirs, err)
			}
			continue
		}
		if len(opener.rooted) != 1 || !opener.rooted[0] {
			t.Fatalf("Destroy calls rooted = %v, want one through the proved directory", opener.rooted)
		}
	}
}
