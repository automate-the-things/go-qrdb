package database

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// adoptedRootsFile, in a database's own catalog directory, names each store
// root its create adopted -- an explicit data directory that already existed
// -- with the entries the database made in it. Only those entries are the
// database's: whatever else the root holds, before the create or put there
// while the database is live, is someone else's, and Drop leaves it and the
// root alone (go-qrdb#923 r7 P0, invariant D1 in docs/plans/923.md).
//
// An entry is recorded, durably, before it is made: a crash between the
// two leaves a recorded name with nothing under it, never an entry of the
// database's that no record names. Drop removes the record last, after the
// catalog record (invariant D2): a drop retried after a crash at any step
// still finds it while the catalog still holds the database.
const adoptedRootsFile = "adopted-roots.json"

// adoptedStorePrefix starts the name of the store directory a database
// makes inside an adopted root.
const adoptedStorePrefix = "qrdb-store-"

// claimAdoptedRoot returns the directory the database name stores its data
// in when its explicit data directory root already exists: a new entry of
// root, named for the database and recorded in dbDir's adoptedRootsFile
// before this returns. The record, and dbDir's entry in each directory up to
// the manager's data directory, are fsynced, so a power loss after the store
// writes its first file cannot bring back the entry with no record of it.
//
// A root that does not exist yet is the create's own: it is returned as it
// is, not recorded, and Drop removes it whole.
//
// A record a drop that crashed after deleting its catalog record left
// behind keeps the entries it names: they are this database name's own, so
// a later drop removing them, if they are still there, removes nothing of
// anyone else's.
func (m *Manager) claimAdoptedRoot(dbDir, root, name string) (string, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return root, nil
	}
	root = filepath.Clean(root)
	fi, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return root, nil
	}
	if err != nil {
		return "", err
	}
	if !fi.IsDir() {
		return "", &StoreRootSwappedError{Root: root, Mode: fi.Mode()}
	}
	adopted, err := readAdoptedRoots(dbDir)
	if err != nil {
		return "", err
	}
	entry, err := freeStoreEntry(root, name)
	if err != nil {
		return "", err
	}
	if !containsName(adopted[root], entry) {
		adopted[root] = append(adopted[root], entry)
		sort.Strings(adopted[root])
	}
	data, err := json.Marshal(adopted)
	if err != nil {
		return "", err
	}
	if err := writeFileAtomic(dbDir, adoptedRootsFile, data); err != nil {
		return "", err
	}
	if err := syncAncestors(dbDir, m.dataDir); err != nil {
		return "", err
	}
	return filepath.Join(root, entry), nil
}

// freeStoreEntry names an entry of root that does not exist yet for the
// store of the database name.
func freeStoreEntry(root, name string) (string, error) {
	base := adoptedStorePrefix + name
	if name == "" || filepath.Base(base) != base || strings.ContainsAny(name, `/\`) {
		return "", fmt.Errorf("database name %q cannot name a store entry", name)
	}
	for i := 1; i <= 1000; i++ {
		entry := base
		if i > 1 {
			entry = base + "-" + strconv.Itoa(i)
		}
		_, err := os.Lstat(filepath.Join(root, entry))
		if errors.Is(err, os.ErrNotExist) {
			return entry, nil
		}
		if err != nil {
			return "", err
		}
	}
	return "", fmt.Errorf("no free store entry %q in %s", base, root)
}

func containsName(names []string, name string) bool {
	for _, n := range names {
		if n == name {
			return true
		}
	}
	return false
}

// readAdoptedRoots reads dbDir's adoptedRootsFile: an empty map when there is
// none.
func readAdoptedRoots(dbDir string) (map[string][]string, error) {
	root, err := os.OpenRoot(dbDir)
	if errors.Is(err, os.ErrNotExist) {
		return map[string][]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	data, err := root.ReadFile(adoptedRootsFile)
	if cerr := root.Close(); err == nil {
		err = cerr
	}
	if errors.Is(err, os.ErrNotExist) {
		return map[string][]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	adopted := map[string][]string{}
	if err := json.Unmarshal(data, &adopted); err != nil {
		return nil, err
	}
	return adopted, nil
}

// removeStoreRoot removes a dropped database's store root. A root its create
// made is the store's alone and is removed whole. A root that is an entry
// its create made in an adopted root (adoptedRootsFile in dbDir) is removed,
// with every other entry the record names in that adopted root; the adopted
// root, and everything else in it, stays. Each removal is fsynced into its
// parent directory before this returns.
func removeStoreRoot(dbDir, root string) error {
	root = filepath.Clean(root)
	adopted, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	// A root the record names as adopted is never removed, nor anything in
	// it the record does not name: the store lives in an entry of it.
	if _, isAdopted := adopted[root]; isAdopted {
		return &AdoptedRootError{Root: root}
	}
	parent := filepath.Dir(root)
	if owned := adopted[parent]; containsName(owned, filepath.Base(root)) {
		// Invariant D4 for the adopted root too: one swapped for a
		// symlink is never followed into the link's target.
		fi, err := os.Lstat(parent)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if !fi.IsDir() {
			return &StoreRootSwappedError{Root: parent, Mode: fi.Mode()}
		}
		for _, entry := range owned {
			if err := removeOwnedEntry(filepath.Join(parent, entry)); err != nil {
				return err
			}
			dropStep(dropStepStoreEntry)
		}
		return fsync.Dir(parent)
	}
	return removeOwnedEntry(root)
}

// AdoptedRootError refuses to remove a store root that is itself a root a
// create adopted: the database's data is in an entry of it, and the rest of
// it is not the database's.
type AdoptedRootError struct {
	Root string
}

func (e *AdoptedRootError) Error() string {
	return "database: store root " + strconv.Quote(e.Root) +
		" is a directory the database adopted, not its own; it is not removed"
}

// removeOwnedEntry removes path, a directory the database made, and fsyncs
// its parent. Invariant D4 (docs/plans/923.md): it is acted on only while it
// is still a directory of its own. One swapped for a symlink or a file is
// never followed or removed. A path already gone is not an error.
func removeOwnedEntry(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !fi.IsDir() {
		return &StoreRootSwappedError{Root: path, Mode: fi.Mode()}
	}
	return removeDurably(path)
}

// removeDurably removes path and everything under it, then fsyncs its parent
// directory so the removal survives a power loss. A path, or a parent, that
// is already gone is not an error.
func removeDurably(path string) error {
	return fsync.RemoveAll(filepath.Clean(path))
}

// clearDBDir removes every entry of a dropped database's catalog directory
// but its adoptedRootsFile, and fsyncs the directory. A directory that is
// already gone is not an error.
func clearDBDir(dbDir string) error {
	entries, err := os.ReadDir(dbDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Name() == adoptedRootsFile {
			continue
		}
		if err := fsync.RemoveAll(filepath.Join(dbDir, e.Name())); err != nil {
			return err
		}
	}
	return fsync.Dir(dbDir)
}

// syncAncestors fsyncs the parent of dir and each directory above it up to
// and including top, so a dir that MkdirAll just made, with any parent it
// made, survives a power loss. A dir outside top has only its parent synced.
func syncAncestors(dir, top string) error {
	dir, top = filepath.Clean(dir), filepath.Clean(top)
	for {
		parent := filepath.Dir(dir)
		if err := fsync.Dir(parent); err != nil {
			return err
		}
		if parent == top || parent == dir {
			return nil
		}
		if rel, err := filepath.Rel(top, parent); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return nil
		}
		dir = parent
	}
}

// dropStepName names a point in Drop between two of its removal steps.
type dropStepName string

// The points at which dropStepHook runs, in the order a drop reaches them.
const (
	dropStepFenced         dropStepName = "fenced"
	dropStepStoreEntry     dropStepName = "store-entry"
	dropStepStoreRoot      dropStepName = "store-root"
	dropStepExternalDirs   dropStepName = "external-dirs"
	dropStepDBDirCleared   dropStepName = "dbdir-cleared"
	dropStepCatalogDeleted dropStepName = "catalog-deleted"
)

// dropStepHook, when set, runs at each dropStepName point of a drop. It is
// nil outside tests; the crash tests set it to kill the process there.
var dropStepHook func(dropStepName)

func dropStep(step dropStepName) {
	if hook := dropStepHook; hook != nil {
		hook(step)
	}
}
