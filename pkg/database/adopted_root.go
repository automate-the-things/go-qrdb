package database

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// adoptedRootsFile, in a database's own catalog directory, records each
// store root of the database's create (storeRootRecord): the device and inode
// the root had when the create made it, and, for a root the create made inside
// an explicit data directory that already existed (adopted), that directory
// and its identity. An adopted directory is the operator's: the store lives in
// a directory of its own the create made inside it, and Drop removes that
// directory alone, never the adopted one or anything else in it, whenever it
// was put there (invariant D1 in docs/plans/923.md, go-qrdb#923 r7 P0).
//
// The record is durable before the create puts anything under the root, and
// Drop removes it last, after the catalog record (invariant D2 in
// docs/plans/923.md): a drop retried after a crash at any step still finds
// it while the catalog still holds the database.
const adoptedRootsFile = "adopted-roots.json"

// adoptedStorePrefix begins the name of the store directory a create makes
// inside an adopted data directory: qrdb-<database>-<random hex>.
const adoptedStorePrefix = "qrdb-"

// storeRootMarker is the file, at the top of a store root, that names the
// root's token (storeRootRecord.Token): the identity a drop checks before it
// removes the root. Neither store engine reads a root-level file it did not
// write. The marker is the first entry the create records and the last one
// a drop removes.
const storeRootMarker = ".qrdb-store-root"

// storeRootRecord is a store root's entry in adoptedRootsFile.
type storeRootRecord struct {
	// Adopted is the existing directory the root was made inside; empty for
	// a root the create made where nothing was.
	Adopted string `json:"adopted,omitempty"`
	// Token is the random identity the root's storeRootMarker holds; empty
	// while the root is not recorded yet.
	Token string `json:"token,omitempty"`
}

// adoptRoot returns the store root a create opens for the explicit data
// directory root. A root that does not exist yet is the create's own and is
// returned as is. A root that exists is adopted: the store root is a new
// directory inside it, named for the database and a random suffix so it is
// never an entry the directory already held, and it is recorded with the
// adopted directory in dbDir's adoptedRootsFile before this returns. The
// record, and dbDir's entry in each directory up to the manager's data
// directory, are fsynced: a power loss after the store writes its first file
// cannot bring back a root with no record of it.
func (m *Manager) adoptRoot(dbDir, name, root string) (string, error) {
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
		return "", fmt.Errorf("adopt data directory %q: %w", root, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		// An operator's symlinked data directory is adopted where it
		// points: the record names a directory, which a later swap of the
		// link cannot redirect.
		resolved, rerr := filepath.EvalSymlinks(root)
		if rerr != nil {
			return "", fmt.Errorf("adopt data directory %q: %w", root, rerr)
		}
		root = filepath.Clean(resolved)
		if fi, err = os.Lstat(root); err != nil {
			return "", fmt.Errorf("adopt data directory %q: %w", root, err)
		}
	}
	if !fi.IsDir() {
		// Not a directory: the store's open refuses it, as before.
		return root, nil
	}
	suffix, err := randomHex(8)
	if err != nil {
		return "", fmt.Errorf("adopt data directory %q: name its store directory: %w", root, err)
	}
	store := filepath.Join(root, adoptedStorePrefix+name+"-"+suffix)
	if err := m.writeStoreRoot(dbDir, store, func(r *storeRootRecord) { *r = storeRootRecord{Adopted: root} }); err != nil {
		return "", err
	}
	return store, nil
}

// noteStoreRoot gives the store root a create opened its identity: a random
// token, recorded in dbDir's adoptedRootsFile and then written durably into
// the root's storeRootMarker, so a drop removes the root only while it is
// still this directory (invariant D4). A root that does not exist (a memory
// store) records nothing.
func (m *Manager) noteStoreRoot(dbDir, root string) error {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil
	}
	root = filepath.Clean(root)
	fi, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("record store root %q: %w", root, err)
	}
	if !fi.IsDir() {
		return &StoreRootSwappedError{Root: root, Mode: fi.Mode()}
	}
	token, err := randomHex(16)
	if err != nil {
		return fmt.Errorf("record store root %q: %w", root, err)
	}
	if err := m.writeStoreRoot(dbDir, root, func(r *storeRootRecord) { r.Token = token }); err != nil {
		return err
	}
	return writeStoreMarker(root, token)
}

// restoreStoreMarker writes the recorded token back into a store root this
// open made again (made is true only when the root was absent or empty
// before the open, storeRootFresh): a restart that reopens a database whose drop removed its root
// before a crash recreates the root, which is still the database's own. A
// root that existed before the open is never marked here.
func restoreStoreMarker(dbDir, root string, made bool) error {
	if !made || strings.TrimSpace(root) == "" {
		return nil
	}
	root = filepath.Clean(root)
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	rec, ok := records[root]
	if !ok || rec.Token == "" {
		return nil
	}
	if _, err := os.Lstat(root); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return writeStoreMarker(root, rec.Token)
}

// storeRootFresh reports whether root is absent or an empty directory: what
// an open then finds in it is all its own.
func storeRootFresh(root string) bool {
	if strings.TrimSpace(root) == "" {
		return false
	}
	fi, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	if err != nil || !fi.IsDir() {
		return false
	}
	entries, err := os.ReadDir(root)
	return err == nil && len(entries) == 0
}

// writeStoreMarker writes token into root's storeRootMarker, durably.
func writeStoreMarker(root, token string) error {
	if err := writeFileAtomic(root, storeRootMarker, []byte(token)); err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	return nil
}

// randomHex returns n random bytes, hex-encoded.
func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// writeStoreRoot applies set to root's entry in dbDir's adoptedRootsFile and
// writes the file durably.
func (m *Manager) writeStoreRoot(dbDir, root string, set func(*storeRootRecord)) error {
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	rec := records[root]
	set(&rec)
	records[root] = rec
	data, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("record store root %q: %w", root, err)
	}
	if err := writeFileAtomic(dbDir, adoptedRootsFile, data); err != nil {
		return fmt.Errorf("record store root %q: %w", root, err)
	}
	return syncAncestors(dbDir, m.dataDir)
}

// readAdoptedRoots reads dbDir's adoptedRootsFile: an empty map when there is
// none.
func readAdoptedRoots(dbDir string) (map[string]storeRootRecord, error) {
	path := filepath.Join(dbDir, adoptedRootsFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]storeRootRecord{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read store roots %q: %w", path, err)
	}
	records := map[string]storeRootRecord{}
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, fmt.Errorf("read store roots %q: %w", path, err)
	}
	return records, nil
}

// lstatDir reports whether path exists, refusing it when it is no longer a
// directory: a symlink is never followed.
func lstatDir(path string) (bool, error) {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check store root %q: %w", path, err)
	}
	if !fi.IsDir() {
		return true, &StoreRootSwappedError{Root: path, Mode: fi.Mode()}
	}
	return true, nil
}

// markerToken reads root's storeRootMarker: "" when it has none. A marker
// that is not a regular file is no marker.
func markerToken(root string) (string, error) {
	path := filepath.Join(root, storeRootMarker)
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read store root marker %q: %w", path, err)
	}
	if !fi.Mode().IsRegular() {
		return "", nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read store root marker %q: %w", path, err)
	}
	return string(data), nil
}

// removeStoreRoot removes a dropped database's store root, whole: every root
// a create opens is a directory the create made (adoptRoot), never an
// operator's. An adopted directory the root was made inside is kept with
// everything else in it. Invariant D4 (docs/plans/923.md): the root, and the
// adopted directory, are acted on only while each is still a directory, a
// symlink never followed, and the root only while it still holds the token
// the create recorded (storeRootMarker): a directory re-created by someone
// else is not removed (*StoreRootSwappedError with Replaced). The marker is
// removed last, so a drop cut off part way finds it still there, or the root
// empty; an empty root with no marker holds nothing to lose and is removed.
// Each removal is fsynced into its parent directory before this returns.
func removeStoreRoot(dbDir, root string) error {
	root = filepath.Clean(root)
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	rec := records[root]
	if rec.Adopted != "" {
		exists, err := lstatDir(rec.Adopted)
		if err != nil || !exists {
			return err
		}
	}
	exists, err := lstatDir(root)
	if err != nil || !exists {
		return err
	}
	if rec.Token == "" {
		// A root recorded by no create of this version: its type is all
		// there is to check.
		return removeDurably(root)
	}
	token, err := markerToken(root)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return fmt.Errorf("list store root %q: %w", root, err)
	}
	if token != rec.Token {
		if len(entries) != 0 {
			return &StoreRootSwappedError{Root: root, Mode: os.ModeDir, Replaced: true}
		}
		return removeDurably(root)
	}
	for _, e := range entries {
		if e.Name() == storeRootMarker {
			continue
		}
		if err := fsync.RemoveAll(filepath.Join(root, e.Name())); err != nil {
			return fmt.Errorf("remove store entry %q: %w", filepath.Join(root, e.Name()), err)
		}
		dropStep(dropStepStoreEntry)
	}
	if err := fsync.Dir(root); err != nil {
		return fmt.Errorf("sync store root %q: %w", root, err)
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
