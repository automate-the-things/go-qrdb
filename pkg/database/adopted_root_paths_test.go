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

// recordMadeRoot records nothing for no root or a root that already exists.
func TestRecordMadeRoot_RecordsOnlyAnAbsentRoot(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	for name, root := range map[string]string{"no root": "", "existing root": t.TempDir()} {
		t.Run(name, func(t *testing.T) {
			dbDir := t.TempDir()
			if err := m.recordMadeRoot(dbDir, root); err != nil {
				t.Fatal(err)
			}
			requireNoEntry(t, filepath.Join(dbDir, adoptedRootsFile))
		})
	}
}

// Unreadable records fail a relocation's and an update's rewrite of them,
// and leave the file as it was.
func TestStoreRootRecords_UnreadableFailsTheRewrite(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	for name, rewrite := range map[string]func(dbDir string) error{
		"relocate": func(dbDir string) error { return m.relocateStoreRoots(dbDir, "/from", "/to", false) },
		"update": func(dbDir string) error {
			return updateStoreRoot(dbDir, "/root", func(r *storeRootRecord) { r.Removing = true })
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

// restoreStoreMarker writes a marker back only into a root that is still
// the database's own: a root that held entries, a root with no marked
// record, an absent root and an empty directory that is not the one the
// create marked are all left unmarked, and unreadable records fail it.
func TestRestoreStoreMarker_LeavesOthersUnmarked(t *testing.T) {
	marked := func(t *testing.T, root string, rec storeRootRecord) string {
		t.Helper()
		dbDir := t.TempDir()
		if err := updateStoreRoot(dbDir, root, func(r *storeRootRecord) { *r = rec }); err != nil {
			t.Fatal(err)
		}
		return dbDir
	}

	t.Run("root that held entries", func(t *testing.T) {
		root := t.TempDir()
		dbDir := marked(t, root, storeRootRecord{Token: "tok"})
		if err := restoreStoreMarker(dbDir, root, storeRootOther); err != nil {
			t.Fatal(err)
		}
		requireNoEntry(t, filepath.Join(root, storeRootMarker))
	})
	t.Run("unreadable records", func(t *testing.T) {
		dbDir := corruptRootsDir(t)
		root := t.TempDir()
		requireRootsReadError(t, restoreStoreMarker(dbDir, root, storeRootEmpty), dbDir)
		requireNoEntry(t, filepath.Join(root, storeRootMarker))
	})
	t.Run("unrecorded root", func(t *testing.T) {
		root := t.TempDir()
		if err := restoreStoreMarker(t.TempDir(), root, storeRootEmpty); err != nil {
			t.Fatal(err)
		}
		requireNoEntry(t, filepath.Join(root, storeRootMarker))
	})
	t.Run("absent root", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "gone")
		dbDir := marked(t, root, storeRootRecord{Token: "tok"})
		if err := restoreStoreMarker(dbDir, root, storeRootAbsent); err != nil {
			t.Fatal(err)
		}
		requireNoEntry(t, root)
	})
	t.Run("empty directory put there since", func(t *testing.T) {
		root := t.TempDir()
		dev, ino, known, err := dirIdentity(root)
		if err != nil {
			t.Fatal(err)
		}
		if !known {
			t.Skip("the platform reports no directory identity")
		}
		dbDir := marked(t, root, storeRootRecord{Token: "tok", Dev: dev, Ino: ino + 1})
		if err := restoreStoreMarker(dbDir, root, storeRootEmpty); err != nil {
			t.Fatal(err)
		}
		requireNoEntry(t, filepath.Join(root, storeRootMarker))
	})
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
	if err := clearDBDir(file); err == nil {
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
