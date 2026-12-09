package database

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// adoptedRootsFile, in a database's own catalog directory, names each store
// root its create adopted -- an explicit data directory that already existed
// -- with the entries the directory held then. Those entries are not the
// database's: Drop removes from an adopted root only what the store put there,
// and the root itself only when that leaves it empty (go-qrdb#923 r7 P0).
//
// The record is durable before the create puts anything under the root, and
// Drop removes it last, after the catalog record (invariant D2 in
// docs/plans/923.md): a drop retried after a crash at any step still finds
// it while the catalog still holds the database.
const adoptedRootsFile = "adopted-roots.json"

// noteAdoptedRoot records root as adopted, with the entries it holds now, in
// dbDir's adoptedRootsFile when root already exists. A root that does not
// exist yet is the create's own and is not noted.
//
// A root already noted keeps what was noted and gains what it holds now. The
// record a drop that crashed after deleting its catalog record left behind
// names the foreign entries of then; whatever was added to the root since is
// foreign too, and a merge can only make a later drop keep more, never remove
// more.
//
// The record, and dbDir's entry in each directory up to the manager's data
// directory, are fsynced before this returns: a power loss after the store
// writes its first file cannot bring back a root with no record of it.
func (m *Manager) noteAdoptedRoot(dbDir, root string) error {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil
	}
	root = filepath.Clean(root)
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	adopted, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	known, noted := adopted[root]
	have := make(map[string]struct{}, len(known)+len(entries))
	for _, name := range known {
		have[name] = struct{}{}
	}
	changed := !noted
	for _, e := range entries {
		if _, ok := have[e.Name()]; ok {
			continue
		}
		have[e.Name()] = struct{}{}
		known = append(known, e.Name())
		changed = true
	}
	if !changed {
		return nil
	}
	sort.Strings(known)
	if known == nil {
		known = []string{}
	}
	adopted[root] = known
	data, err := json.Marshal(adopted)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(dbDir, adoptedRootsFile, data); err != nil {
		return err
	}
	return syncAncestors(dbDir, m.dataDir)
}

// readAdoptedRoots reads dbDir's adoptedRootsFile: an empty map when there is
// none.
func readAdoptedRoots(dbDir string) (map[string][]string, error) {
	data, err := readUnder(dbDir, adoptedRootsFile)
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

// readUnder reads the file name inside dir through an os.Root opened on dir,
// so the read cannot leave the directory the caller owns. A missing dir or
// file reports fs.ErrNotExist.
func readUnder(dir, name string) ([]byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	data, err := root.ReadFile(name)
	if cerr := root.Close(); err == nil && cerr != nil {
		return nil, cerr
	}
	return data, err
}

// removeStoreRoot removes a dropped database's store root. A root its create
// made is the store's alone and is removed whole. A root its create adopted
// (adoptedRootsFile in dbDir) keeps every entry it held before the create:
// only the other entries -- the store's -- are removed, and the root itself
// only when nothing is left in it. Each removal is fsynced into its parent
// directory before this returns.
func removeStoreRoot(dbDir, root string) error {
	// Invariant D4 (docs/plans/923.md): the root is acted on only while it
	// is still a directory of its own. A root swapped for a symlink is never
	// followed: listing it would remove entries of the link's target.
	fi, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !fi.IsDir() {
		return &StoreRootSwappedError{Root: root, Mode: fi.Mode()}
	}
	adopted, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	foreign, ok := adopted[filepath.Clean(root)]
	if !ok {
		return removeDurably(root)
	}
	keep := make(map[string]struct{}, len(foreign))
	for _, name := range foreign {
		keep[name] = struct{}{}
	}
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	left := 0
	for _, e := range entries {
		if _, theirs := keep[e.Name()]; theirs {
			left++
			continue
		}
		if err := fsync.RemoveAll(filepath.Join(root, e.Name())); err != nil {
			return err
		}
		dropStep(dropStepStoreEntry)
	}
	if err := fsync.Dir(root); err != nil {
		return err
	}
	if left > 0 {
		return nil
	}
	return removeDurably(root)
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
