package database

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// adoptedStoreEntryPrefix names the one entry a create makes inside an
// explicit data directory that already existed (an adopted root). The store
// lives in that entry, not beside what the directory holds: everything else
// in the adopted directory -- what it held at the create and whatever an
// operator puts there later (a backup, notes) -- is not the database's, and
// Drop removes the store's entry only, keeping the adopted directory itself
// (go-qrdb#923 r8 P0).
const adoptedStoreEntryPrefix = "qrdb-store"

// adoptedStoreRoot returns the store root for an explicit data directory
// root. A root that does not exist yet is the create's own and is the store
// root itself. A root that exists is adopted: the store root is a new entry
// inside it, named for the create's incarnation, and an entry of that name
// that already exists is refused rather than taken over.
func adoptedStoreRoot(root, incarnation string) (string, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return root, nil
	}
	root = filepath.Clean(root)
	info, err := os.Stat(root)
	if errors.Is(err, os.ErrNotExist) {
		return root, nil
	}
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("data directory %s is not a directory", root)
	}
	name := adoptedStoreEntryPrefix
	if incarnation != "" {
		name += "-" + incarnation
	}
	storeRoot := filepath.Join(root, name)
	if _, err := os.Lstat(storeRoot); err == nil {
		return "", fmt.Errorf("data directory %s already holds %s; remove it or choose another data directory", root, name)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return storeRoot, nil
}

// removeStoreRoot removes a store's root, durably. The root is always the
// store's alone: a create that adopted an existing directory put its store in
// an entry of its own (adoptedStoreRoot), and that entry is the root removed
// here, leaving the adopted directory and everything else in it.
func removeStoreRoot(root string) error {
	return removeDurably(root)
}

// removeDurably removes path and everything under it, then fsyncs its parent
// directory so the removal survives a power loss. A path, or a parent, that
// is already gone is not an error.
func removeDurably(path string) error {
	if err := os.RemoveAll(path); err != nil {
		return err
	}
	if err := fsync.Dir(filepath.Dir(filepath.Clean(path))); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// clearDBDir removes every entry of a dropped database's catalog directory
// and fsyncs the directory. A directory that is already gone is not an error.
func clearDBDir(dbDir string) error {
	entries, err := os.ReadDir(dbDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dbDir, e.Name())); err != nil {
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
