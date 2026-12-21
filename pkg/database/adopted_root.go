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
	"syscall"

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
	// while the root is not marked yet.
	Token string `json:"token,omitempty"`
	// Dev and Ino are the root directory's device and inode when it was
	// marked: they tell the root, once a drop cut off part way has removed
	// its marker, from a directory put at its path since.
	Dev uint64 `json:"dev,omitempty"`
	Ino uint64 `json:"ino,omitempty"`
	// Removing is set, durably, by a drop that has removed every other
	// entry of the root, before it removes the marker: an empty root with
	// no marker is then known to be that drop's, cut off part way.
	Removing bool `json:"removing,omitempty"`
}

// resolveAdoptedRoot returns the store root a create opens for the explicit
// data directory root, and the directory it adopts for it. A root that does
// not exist yet is the create's own and is returned as is, adopting
// nothing. A root that exists is adopted: the store root is a new directory
// inside it, named for the database and a random suffix so it is never an
// entry the directory already held. Nothing is written: the create resolves
// the root before its collision checks, so two databases adopting one
// directory are checked by their own roots inside it, and records the
// adoption (recordAdoptedRoot) once it has passed them.
func resolveAdoptedRoot(name, root string) (store, adopted string, err error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return root, "", nil
	}
	root = filepath.Clean(root)
	fi, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		// The create's own: recorded before it is made (recordMadeRoot).
		return root, "", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("adopt data directory %q: %w", root, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		// An operator's symlinked data directory is adopted where it
		// points: the record names a directory, which a later swap of the
		// link cannot redirect.
		resolved, rerr := filepath.EvalSymlinks(root)
		if rerr != nil {
			return "", "", fmt.Errorf("adopt data directory %q: %w", root, rerr)
		}
		root = filepath.Clean(resolved)
		if fi, err = os.Lstat(root); err != nil {
			return "", "", fmt.Errorf("adopt data directory %q: %w", root, err)
		}
	}
	if !fi.IsDir() {
		// Not a directory: the store's open refuses it, as before.
		return root, "", nil
	}
	suffix, err := randomHex(8)
	if err != nil {
		return "", "", fmt.Errorf("adopt data directory %q: name its store directory: %w", root, err)
	}
	return filepath.Join(root, adoptedStorePrefix+name+"-"+suffix), root, nil
}

// recordAdoptedRoot records store, the root resolveAdoptedRoot made inside
// the adopted directory, in dbDir's adoptedRootsFile. The record, and
// dbDir's entry in each directory up to the manager's data directory, are
// fsynced: a power loss after the store writes its first file cannot bring
// back a root with no record of it. A root that adopts nothing records
// nothing here (recordMadeRoot records it when the create makes it).
func (m *Manager) recordAdoptedRoot(dbDir, store, adopted string) error {
	if adopted == "" {
		return nil
	}
	return m.writeStoreRoot(dbDir, store, func(r *storeRootRecord) { *r = storeRootRecord{Adopted: adopted} })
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
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	if _, made := records[root]; !made {
		// A root that existed before the create (a binding root an
		// operator made) is not the create's to mark or remove.
		return nil
	}
	token, err := randomHex(16)
	if err != nil {
		return fmt.Errorf("record store root %q: %w", root, err)
	}
	dev, ino, _, err := dirIdentity(root)
	if err != nil {
		return err
	}
	if err := m.writeStoreRoot(dbDir, root, func(r *storeRootRecord) { r.Token, r.Dev, r.Ino = token, dev, ino }); err != nil {
		return err
	}
	return writeStoreMarker(root, token)
}

// recordMadeRoot records root, before the create makes it, as one the
// create made: the positive evidence a drop needs before it removes the
// root whole (removeStoreRoot). A root that already exists is not
// recorded: what it holds is not the create's.
func (m *Manager) recordMadeRoot(dbDir, root string) error {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil
	}
	root = filepath.Clean(root)
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return fmt.Errorf("record store root %q: %w", root, err)
		}
		return nil
	}
	// An adopted record (adoptRoot) keeps its directory; what an earlier
	// create of the path left is reset.
	return m.writeStoreRoot(dbDir, root, func(r *storeRootRecord) { *r = storeRootRecord{Adopted: r.Adopted} })
}

// relocateStoreRoots records, under its path below toRoot, each store root
// dbDir's adoptedRootsFile records below fromRoot, keeping the record under
// the old path too: a relocation whose catalog update has an unknown
// outcome leaves the record whichever path the catalog names. forget
// removes the old paths once the catalog names the new ones.
func (m *Manager) relocateStoreRoots(dbDir, fromRoot, toRoot string, forget bool) error {
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	paths := make([]string, 0, len(records))
	for path := range records {
		paths = append(paths, path)
	}
	changed := false
	for _, path := range paths {
		rec := records[path]
		moved, under := relocatedPath(path, fromRoot, toRoot)
		if !under {
			continue
		}
		if forget {
			// Only a path whose relocated record is in place: with toRoot
			// inside fromRoot, the new paths are below fromRoot too.
			if _, kept := records[moved]; kept {
				delete(records, path)
				changed = true
			}
			continue
		}
		if adopted, inside := relocatedPath(rec.Adopted, fromRoot, toRoot); inside {
			rec.Adopted = adopted
		}
		if _, ok := records[moved]; !ok {
			records[moved] = rec
			changed = true
		}
	}
	if !changed {
		return nil
	}
	data, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("relocate store roots of %q: %w", dbDir, err)
	}
	if err := writeFileAtomic(dbDir, adoptedRootsFile, data); err != nil {
		return fmt.Errorf("relocate store roots of %q: %w", dbDir, err)
	}
	return nil
}

// restoreStoreMarker writes the recorded token back into a store root an
// open found absent or empty (before, probeStoreRoot): a restart that
// reopens a database whose drop removed the root, or its entries, before a
// crash brings back a root that is still the database's own, which the
// retried drop then removes (removeStoreRoot). An absent root is the
// open's own, made by it, and takes the token and its new identity; an
// empty one takes the token only while it is the directory the create
// marked (its recorded device and inode, invariant D4): an empty directory
// someone else put at the path stays theirs. A root that held entries
// before the open is never marked here.
func restoreStoreMarker(dbDir, root string, before storeRootState) error {
	if before == storeRootOther || strings.TrimSpace(root) == "" {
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
	dev, ino, known, err := dirIdentity(root)
	if err != nil {
		return err
	}
	if before == storeRootEmpty && !rec.Removing && (!known || dev != rec.Dev || ino != rec.Ino) {
		// An empty directory that is not the one the create marked was
		// put there by someone else: it stays theirs, unmarked, and a
		// drop refuses it.
		return nil
	}
	if err := writeStoreMarker(root, rec.Token); err != nil {
		return err
	}
	if before == storeRootAbsent && known && (dev != rec.Dev || ino != rec.Ino) {
		// This open made the root: its identity is the new directory's.
		return updateStoreRoot(dbDir, root, func(r *storeRootRecord) { r.Dev, r.Ino = dev, ino })
	}
	return nil
}

// updateStoreRoot applies set to root's entry in dbDir's adoptedRootsFile,
// an entry dbDir already holds, and writes the file durably.
func updateStoreRoot(dbDir, root string, set func(*storeRootRecord)) error {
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
	return nil
}

// storeRootState is what an open found at a store root before it opened
// the store there (probeStoreRoot).
type storeRootState int

const (
	// storeRootOther: a directory with entries, or anything else.
	storeRootOther storeRootState = iota
	// storeRootAbsent: nothing; the open makes the root.
	storeRootAbsent
	// storeRootEmpty: an empty directory.
	storeRootEmpty
)

// probeStoreRoot reports whether root is absent, an empty directory, or
// anything else.
func probeStoreRoot(root string) storeRootState {
	if strings.TrimSpace(root) == "" {
		return storeRootOther
	}
	fi, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return storeRootAbsent
	}
	if err != nil || !fi.IsDir() {
		return storeRootOther
	}
	entries, err := os.ReadDir(root)
	if err == nil && len(entries) == 0 {
		return storeRootEmpty
	}
	return storeRootOther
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

// removeStoreRoot removes a dropped database's store root, whole, only on
// positive evidence the create made it (invariant D1, docs/plans/923.md):
// dbDir's adoptedRootsFile records it, which a create writes before it
// makes a root (recordMadeRoot) or a store directory inside an adopted one
// (adoptRoot). A root with no record -- an operator's directory, or one a
// create of an earlier version opened -- is removed only while empty, and
// otherwise left with everything in it. An adopted directory the root was
// made inside is kept with everything else in it. Invariant D4: the root,
// and the adopted directory, are acted on only while each is still a
// directory, a symlink never followed, and a marked root only while it
// still holds the token the create recorded (storeRootMarker), or, with
// its marker gone, while it is empty and still the directory the create
// marked (its recorded device and inode): a directory re-created by
// someone else is not removed (*StoreRootSwappedError with Replaced). The
// marker is removed last, so a drop cut off part way finds it still there,
// or the root empty. Each removal is fsynced into its parent directory
// before this returns.
func removeStoreRoot(dbDir, root string) error {
	root = filepath.Clean(root)
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	rec, made := records[root]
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
	if !made {
		// No create recorded making this root: a directory that existed
		// before the create (an operator's), or one a create of an
		// earlier version opened. Nothing proves what it holds is the
		// store's, so only an empty one is removed (invariant D1).
		return removeEmptyDir(root)
	}
	if rec.Token == "" {
		// Recorded before the create made it, and never marked: the
		// create stopped before its store opened, so all the root holds
		// is what that create put there.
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
		// Without its marker the root is the create's only while it is
		// empty and a drop cut off part way emptied it (Removing), or it
		// is the directory the create marked (its recorded device and
		// inode). Anything else at the
		// path was put there by someone else and is not touched.
		if len(entries) == 0 && token == "" {
			if rec.Removing {
				return removeDurably(root)
			}
			dev, ino, known, err := dirIdentity(root)
			if err != nil {
				return err
			}
			if known && dev == rec.Dev && ino == rec.Ino {
				return removeDurably(root)
			}
		}
		return &StoreRootSwappedError{Root: root, Mode: os.ModeDir, Replaced: true}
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
	if !rec.Removing {
		if err := updateStoreRoot(dbDir, root, func(r *storeRootRecord) { r.Removing = true }); err != nil {
			return err
		}
	}
	return removeDurably(root)
}

// removeEmptyDir removes dir only while it is empty, and fsyncs its parent
// so the removal survives a power loss. A directory that holds anything is
// left as it is, and is not an error: it is not the caller's to empty.
func removeEmptyDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("list store root %q: %w", dir, err)
	}
	if len(entries) != 0 {
		return nil
	}
	if err := os.Remove(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST) {
			return nil
		}
		return fmt.Errorf("remove store root %q: %w", dir, err)
	}
	if err := fsync.Dir(filepath.Dir(dir)); err != nil {
		return fmt.Errorf("sync the parent of store root %q: %w", dir, err)
	}
	return nil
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
