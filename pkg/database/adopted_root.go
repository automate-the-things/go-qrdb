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
	// Made is set only once the create's own Mkdir has made the root
	// (makeStoreRoot), with Dev and Ino the identity the directory had
	// then: the positive evidence a drop needs before it removes anything
	// in the root (invariant D1). A record without it -- an adoption the
	// create recorded before it made the root -- proves nothing.
	Made bool `json:"made,omitempty"`
	// Token is the random identity the root's storeRootMarker holds; empty
	// while the root is not marked yet.
	Token string `json:"token,omitempty"`
	// Dev and Ino are the root directory's device and inode when the
	// create made it: they tell the root, once its marker is gone, from a
	// directory put at its path since (invariant D4).
	Dev uint64 `json:"dev,omitempty"`
	Ino uint64 `json:"ino,omitempty"`
	// Generation is the number the catalog gave the create that made the
	// root (DatabaseMeta.Generation); 0 when it was not known. A record of
	// an earlier generation is what a drop left when it stopped after
	// deleting the catalog record (dropStepCatalogDeleted): it is not a
	// later create's, and forgetEarlierRoots removes it before that
	// create's roots are made or opened.
	Generation uint64 `json:"generation,omitempty"`
	// Cleared marks a tombstone forgetEarlierRoots left in place of an
	// earlier generation's record: whatever the directory at the path
	// holds is not proven any generation's, and an open refuses it while
	// it holds entries (prepareStoreRoot). Generation is then the one
	// that cleared it.
	Cleared bool `json:"cleared,omitempty"`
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

// adoptedSibling reports whether root, a resolved store root, is a store
// root resolveAdoptedRoot made inside the resolved adopted directory: a
// direct entry of it named as adopted store roots are.
func adoptedSibling(adopted, root string) bool {
	return adopted != "" && filepath.Dir(root) == adopted && strings.HasPrefix(filepath.Base(root), adoptedStorePrefix)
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
	rec, ok := records[root]
	if !ok || !rec.Made {
		// A root the create's own Mkdir did not make (a binding root an
		// operator made) is not the create's to mark or remove.
		return nil
	}
	token, err := randomHex(16)
	if err != nil {
		return fmt.Errorf("record store root %q: %w", root, err)
	}
	// The directory the store opened must be the one the create made; the
	// token is recorded, then written through the handle that proof was
	// made on, so a directory put at the path meanwhile never receives it
	// (markOwnStoreRoot).
	return markOwnStoreRoot(root, rec, token, func() error {
		return m.writeStoreRoot(dbDir, root, func(r *storeRootRecord) { r.Token = token })
	})
}

// makeStoreRoot makes root through undo and, only when this call's own
// Mkdir made it, records it in dbDir's adoptedRootsFile as the create's,
// with the device and inode it has now: the positive evidence a drop needs
// before it removes anything in the root (removeStoreRoot). The record is
// durable before the create puts anything in the root. A crash between
// the Mkdir and the record leaves an empty root with no record, which a
// drop removes only while it is empty.
func (m *Manager) makeStoreRoot(undo *createUndo, dbDir, root string) error {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil
	}
	root = filepath.Clean(root)
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	if records[root].Cleared {
		// A root an earlier generation left (forgetEarlierRoots) is never
		// opened as this create's, whether or not this Mkdir finds it.
		return m.claimClearedRoot(dbDir, root, undo.generation, undo.mkdirOwn)
	}
	made, err := undo.mkdirOwn(root)
	if err != nil || !made {
		// A root that already existed is not recorded: what it holds is
		// not the create's.
		return err
	}
	return m.recordMadeRoot(dbDir, root, undo.generation)
}

// recordMadeRoot records root, which this call's caller's own Mkdir has
// just made, in dbDir's adoptedRootsFile as generation's, with the device
// and inode it has now (makeStoreRoot).
func (m *Manager) recordMadeRoot(dbDir, root string, generation uint64) error {
	dev, ino, known, err := dirIdentity(root)
	if err != nil {
		return fmt.Errorf("record store root %q: %w", root, err)
	}
	if !known {
		// No identity to verify it by later: nothing proves the root is
		// the create's, so a drop treats it as unproven. The Mkdir still
		// proves the path holds nothing an earlier generation left, so a
		// tombstone there (forgetEarlierRoots) is lifted.
		return m.writeStoreRoot(dbDir, root, func(r *storeRootRecord) {
			*r = storeRootRecord{Adopted: r.Adopted, Generation: generation}
		})
	}
	// An adopted record (recordAdoptedRoot) keeps its directory; what an
	// earlier create of the path left is reset.
	return m.writeStoreRoot(dbDir, root, func(r *storeRootRecord) {
		*r = storeRootRecord{Adopted: r.Adopted, Made: true, Dev: dev, Ino: ino, Generation: generation}
	})
}

// claimClearedRoot answers, before anything opens it, a store root whose
// record is a tombstone (storeRootRecord.Cleared): one that holds entries
// is refused (refuseClearedRoot), whatever an earlier generation left
// never taken as generation's; an absent or empty one is made generation's
// first -- the empty directory removed, made again by mkdir and recorded
// with its identity under generation (recordMadeRoot), replacing the
// tombstone -- so the store initialized in it is generation's at its next
// open and its drop (review findings 3 and 10 of PR #2793, round 9). A
// directory put at the path between the removal and the Mkdir is refused.
// With generation not known (0), nothing is recorded and an absent or
// empty root opens as it is.
func (m *Manager) claimClearedRoot(dbDir, root string, generation uint64, mkdir func(string) (bool, error)) error {
	if err := refuseClearedRoot(root); err != nil {
		return err
	}
	if generation == 0 {
		return nil
	}
	if err := rmdirDurably(root); err != nil {
		return err
	}
	made, err := mkdir(root)
	if err != nil {
		return fmt.Errorf("make store root %q: %w", root, err)
	}
	if !made {
		return &StoreRootSwappedError{Root: root, Mode: os.ModeDir, Replaced: true}
	}
	return m.recordMadeRoot(dbDir, root, generation)
}

// mkdirStoreRoot is createUndo.mkdirOwn for an open, which has no create
// to undo: it reports whether this call's own Mkdir made root.
func mkdirStoreRoot(root string) (bool, error) {
	return (&createUndo{}).mkdirOwn(root)
}

// forgetEarlierRoots clears from dbDir's adoptedRootsFile every record an
// earlier create of the database's name wrote: one whose generation is
// below generation, the number the catalog gave the database opened or
// created now (invariant D3, docs/plans/923.md). Such a record outlives
// its database only when a drop stopped after deleting the catalog
// record (dropStepCatalogDeleted) and before removing the file, and it
// proves nothing about the roots of a later create of the name, wherever
// that create ran: left in place it would refuse the later database's
// open as missing or swapped (prepareStoreRoot).
//
// A cleared record is not deleted but replaced by a tombstone (Cleared):
// the directory at its path may still hold what the earlier generation
// left, and with no record at all an open would take those files as the
// later generation's own (round 8 finding 5 of go-qrdb#923).
// prepareStoreRoot refuses a tombstoned root that holds entries; the
// later create's own Mkdir of the path (makeStoreRoot) replaces it.
//
// A Made record with no generation (0) was written before records were
// numbered. At a create (creating) it cannot be the create's -- the
// create makes its roots only after this -- so it is cleared. At an open
// it is this generation's only while its root is still the directory
// it records (requireOwnStoreRoot): then it is numbered with generation,
// and cleared otherwise (round 8 finding 7). Every record is kept when
// generation is not known.
func (m *Manager) forgetEarlierRoots(dbDir string, generation uint64, creating bool) error {
	if generation == 0 {
		return nil
	}
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	changed := false
	for path, rec := range records {
		switch {
		case rec.Cleared, rec.Generation >= generation:
			continue
		case rec.Generation == 0 && !rec.Made:
			// An adoption the create recorded before the catalog numbered
			// it (recordAdoptedRoot): it proves nothing and refuses
			// nothing, and makeStoreRoot keeps its directory.
			continue
		case rec.Generation == 0 && !creating && rec.Made:
			// A record written before records were numbered: it does not
			// say which catalog lifetime made its root, so it is never
			// numbered as this one's. While its root is still the one it
			// records it stays as it is, and the open goes by its marker
			// or identity; only a root proven gone or replaced is cleared.
			// A failed inspection proves neither and fails the open.
			gone, err := legacyRootGone(path, rec)
			if err != nil {
				return fmt.Errorf("forget earlier store roots of %q: %w", dbDir, err)
			}
			if !gone {
				continue
			}
			records[path] = storeRootRecord{Cleared: true, Generation: generation}
		default:
			records[path] = storeRootRecord{Cleared: true, Generation: generation}
		}
		changed = true
	}
	if !changed {
		return nil
	}
	data, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("forget earlier store roots of %q: %w", dbDir, err)
	}
	if err := writeFileAtomic(dbDir, adoptedRootsFile, data); err != nil {
		return fmt.Errorf("forget earlier store roots of %q: %w", dbDir, err)
	}
	return nil
}

// legacyRootGone reports whether the root an unnumbered Made record names
// is absent or no longer the directory the record proves: a refusal by its
// marker or identity (*StoreRootSwappedError). Any other failure to inspect
// it is returned, never taken as proof either way.
func legacyRootGone(root string, rec storeRootRecord) (bool, error) {
	exists, err := lstatDir(root)
	var swapped *StoreRootSwappedError
	if errors.As(err, &swapped) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !exists {
		return true, nil
	}
	err = requireOwnStoreRoot(root, rec)
	switch {
	case err == nil:
		return false, nil
	case errors.As(err, &swapped):
		return true, nil
	default:
		return false, err
	}
}

// relocateStoreRoots records, under its path below toRoot, each store root
// dbDir's adoptedRootsFile records below fromRoot, keeping the record under
// the old path too: a relocation whose catalog update has an unknown
// outcome leaves the record whichever path the catalog names. forget
// removes the old paths once the catalog names the new ones. A relocation
// runs once the move has copied the tenant's tree to toRoot: a root's
// record takes the copy's identity only when the copy holds the root's
// marker, and a directory at the new path that does not is refused
// (copiedRootIdentity).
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
		if published, ok := records[moved]; ok {
			// An earlier attempt recorded the copy: this attempt publishes
			// the new path again, so the directory there is proved again,
			// as the first attempt proved it, and the record takes the
			// identity it has now.
			rec = published
		}
		if err := copiedRootIdentity(&rec, moved); err != nil {
			return fmt.Errorf("relocate store roots of %q: %w", dbDir, err)
		}
		records[moved] = rec
		changed = true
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

// copiedRootIdentity gives rec, the record of a Made root, the device and
// inode of the copy the move put at moved, on the evidence the copy
// carried: the opened directory at moved holds the root's marker with the
// recorded token. The copy is a new directory, so without its identity the
// relocated root, its marker once lost, would be refused as swapped
// (prepareStoreRoot). A directory at moved whose marker names no token or
// another one is not the copy -- it replaced it after the copy step
// verified it -- and is refused (*StoreRootSwappedError) before the record
// vouches for it. A copy not in place (wrapping os.ErrNotExist), or a root
// with no token to prove the copy by (*StoreRootUnprovenError), is refused
// too: a record published for it would be refused at moved by the next
// open, so the relocation fails before the catalog names the new path
// (round 8 finding 6 of go-qrdb#923). Every root the create made is marked
// at the create or its first open (noteStoreRoot, prepareStoreRoot), so a
// root a move copies carries its marker.
func copiedRootIdentity(rec *storeRootRecord, moved string) error {
	if !rec.Made {
		return nil
	}
	exists, err := lstatDir(moved)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("copied store root %q is not in place: %w", moved, os.ErrNotExist)
	}
	dir, err := os.OpenRoot(moved)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("copied store root %q is not in place: %w", moved, err)
	}
	if err != nil {
		return fmt.Errorf("check copied store root %q: %w", moved, err)
	}
	defer func() { _ = dir.Close() }()
	opened, err := dir.Stat(".")
	if err != nil {
		return fmt.Errorf("check copied store root %q: %w", moved, err)
	}
	atPath, err := os.Lstat(moved)
	if err != nil {
		return fmt.Errorf("check copied store root %q: %w", moved, err)
	}
	if !atPath.IsDir() || !os.SameFile(opened, atPath) {
		return &StoreRootSwappedError{Root: moved, Mode: atPath.Mode(), Replaced: true}
	}
	if rec.Token == "" {
		entries, err := openedEntries(dir)
		if err != nil {
			return fmt.Errorf("check copied store root %q: %w", moved, err)
		}
		return &StoreRootUnprovenError{Root: moved, Entries: entries}
	}
	token, err := openedMarkerToken(moved, dir)
	if err != nil {
		return err
	}
	if token != rec.Token {
		return &StoreRootSwappedError{Root: moved, Mode: os.ModeDir, Replaced: true}
	}
	if dev, ino, known := fileIdentity(opened); known {
		rec.Dev, rec.Ino = dev, ino
	}
	return nil
}

// refuseClearedRoot is the check for a root whose record is a tombstone
// (storeRootRecord.Cleared): an absent or empty directory holds nothing of
// an earlier generation; one that holds entries is refused
// (*StoreRootUnprovenError), never taken as the later generation's (round 8
// finding 5 of go-qrdb#923). claimClearedRoot then makes the root this
// generation's own.
func refuseClearedRoot(root string) error {
	exists, err := lstatDir(root)
	if err != nil || !exists {
		return err
	}
	dir, err := os.OpenRoot(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open store root %q: %w", root, err)
	}
	defer func() { _ = dir.Close() }()
	entries, err := openedEntries(dir)
	if err != nil {
		return fmt.Errorf("list store root %q: %w", root, err)
	}
	if entries == 0 {
		return nil
	}
	return &StoreRootUnprovenError{Root: root, Entries: entries}
}

// prepareStoreRoot checks, before an open of a recorded database opens its
// store, that the store root the create marked is still the database's own
// (invariant D4): a root whose marker holds the recorded token, or that is
// still the directory the create made (its recorded device and inode) with
// its marker gone, which gets the token back. Anything else at the path is
// refused (*StoreRootSwappedError), so an open never serves, marks or later
// lets a drop remove a directory someone else put there. A root that is
// gone is never made again: the open is refused (*StoreRootMissingError).
// Opening would serve an empty store under its name, and for a database a
// drop fenced, which removed the root before a crash, the open registers
// the store unopened, so the retried drop finds nothing left to remove and
// no step of the recovery writes a root whose identity is not recorded
// (invariant D2). A root the create did not mark records nothing to check.
// A tombstoned root is refused while it holds entries and otherwise made
// and recorded as generation's own (claimClearedRoot).
func (m *Manager) prepareStoreRoot(dbDir, root string, generation uint64) error {
	if strings.TrimSpace(root) == "" {
		return nil
	}
	root = filepath.Clean(root)
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	rec, ok := records[root]
	if ok && rec.Cleared {
		return m.claimClearedRoot(dbDir, root, generation, mkdirStoreRoot)
	}
	if !ok || !rec.Made {
		return nil
	}
	// Every root the create made is checked, marked or not: a root with no
	// token (a default store, whose backend reports no DataRootOwner) is
	// still never made again once lost, and is refused when another
	// directory stands at its path (round 6 finding 4).
	exists, err := lstatDir(root)
	if err != nil {
		return err
	}
	if !exists {
		return &StoreRootMissingError{Root: root}
	}
	if rec.Token == "" {
		// Proven by its identity, the root is marked now, so a move's copy
		// carries the evidence the relocation checks (copiedRootIdentity).
		if err := requireOwnStoreRoot(root, rec); err != nil {
			return err
		}
		return m.noteStoreRoot(dbDir, root)
	}
	token, err := markerToken(root)
	if err != nil {
		return err
	}
	if token == rec.Token {
		return nil
	}
	if err := requireOwnStoreRoot(root, rec); err != nil {
		return err
	}
	return markOwnStoreRoot(root, rec, rec.Token, nil)
}

// requireOwnStoreRoot refuses (*StoreRootSwappedError) a store root that
// is no longer the one the create made (rec): it is the create's while
// its marker holds the recorded token, or, its marker gone, while it is
// still the directory the create made (its recorded device and inode).
// Anything else at the path was put there by someone else.
func requireOwnStoreRoot(root string, rec storeRootRecord) error {
	token, err := markerToken(root)
	if err != nil {
		return err
	}
	if token != "" && token == rec.Token {
		return nil
	}
	if token == "" {
		same, err := sameStoreDir(root, rec)
		if err != nil {
			return err
		}
		if same {
			return nil
		}
	}
	return &StoreRootSwappedError{Root: root, Mode: os.ModeDir, Replaced: true}
}

// checkStoreRoot refuses, before a drop destroys anything a store root
// holds, a root the create made that is no longer its own
// (requireOwnStoreRoot, invariants D1 and D4): the drop's teardown, an
// object-storage database's local state included, never runs against a
// directory someone else put at the path. A root that is gone, or one the
// create did not make, records nothing to check.
func checkStoreRoot(dbDir, root string) error {
	if strings.TrimSpace(root) == "" {
		return nil
	}
	root = filepath.Clean(root)
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	rec, ok := records[root]
	if !ok || !rec.Made {
		return nil
	}
	exists, err := lstatDir(root)
	if err != nil || !exists {
		return err
	}
	return requireOwnStoreRoot(root, rec)
}

// openOwnStoreRoot opens root, the data directory of a database a drop
// destroys through its ObjstoreOpener, and returns it only on positive
// evidence that the open directory is the database's own (invariants D1
// and D4, docs/plans/923.md): dbDir's adoptedRootsFile records that the
// create made it, and the open directory -- not whatever stands at the
// path by then -- holds the recorded token or, its marker gone, is the
// directory the create made (its recorded device and inode). A root no
// record proves (a database a create of an earlier version made) is
// accepted only while it is empty, and is otherwise refused
// (*StoreRootUnprovenError) wherever it lies, inside dbDir too: its marker
// could name another store's objects. The returned directory is the one checked, so a directory
// renamed into root's place afterwards is never acted on. A root that is
// gone returns nil: nothing of it is left to destroy. The caller closes
// the directory.
func openOwnStoreRoot(dbDir, root string) (*os.Root, error) {
	root = filepath.Clean(root)
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return nil, err
	}
	rec, recorded := records[root]
	exists, err := lstatDir(root)
	if err != nil || !exists {
		return nil, err
	}
	dir, err := os.OpenRoot(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open store root %q: %w", root, err)
	}
	if err := ownOpenedRoot(root, rec, recorded, dir); err != nil {
		_ = dir.Close()
		return nil, err
	}
	return dir, nil
}

// ownOpenedRoot is openOwnStoreRoot's check of dir, root opened.
func ownOpenedRoot(root string, rec storeRootRecord, recorded bool, dir *os.Root) error {
	opened, err := dir.Stat(".")
	if err != nil {
		return fmt.Errorf("check store root %q: %w", root, err)
	}
	// The open directory is the one at the path, not a symlink's target
	// or a directory renamed into place between the Lstat and the open.
	atPath, err := os.Lstat(root)
	if err != nil {
		return fmt.Errorf("check store root %q: %w", root, err)
	}
	if !atPath.IsDir() || !os.SameFile(opened, atPath) {
		return &StoreRootSwappedError{Root: root, Mode: atPath.Mode(), Replaced: true}
	}
	if !recorded || !rec.Made {
		// No record of the create's Mkdir: nothing proves the directory
		// the database's, wherever it lies. A directory at the database's
		// default path may be another store's, put there since; its marker
		// would name that store's objects. Only an empty one, which holds
		// no marker and no state, is acted on (invariants D1 and D4).
		entries, err := openedEntries(dir)
		if err != nil {
			return fmt.Errorf("list store root %q: %w", root, err)
		}
		if entries == 0 {
			return nil
		}
		return &StoreRootUnprovenError{Root: root, Entries: entries}
	}
	token, err := openedMarkerToken(root, dir)
	if err != nil {
		return err
	}
	if token != "" && token == rec.Token {
		return nil
	}
	if token == "" && rec.Ino != 0 {
		if dev, ino, known := fileIdentity(opened); known && dev == rec.Dev && ino == rec.Ino {
			return nil
		}
	}
	return &StoreRootSwappedError{Root: root, Mode: os.ModeDir, Replaced: true}
}

// openedMarkerToken is markerToken read through dir, root opened.
func openedMarkerToken(root string, dir *os.Root) (string, error) {
	path := filepath.Join(root, storeRootMarker)
	fi, err := dir.Lstat(storeRootMarker)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read store root marker %q: %w", path, err)
	}
	if !fi.Mode().IsRegular() {
		return "", nil
	}
	data, err := dir.ReadFile(storeRootMarker)
	if err != nil {
		return "", fmt.Errorf("read store root marker %q: %w", path, err)
	}
	return string(data), nil
}

// openedEntries counts the entries of dir, an open directory.
func openedEntries(dir *os.Root) (int, error) {
	f, err := dir.Open(".")
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	entries, err := f.ReadDir(-1)
	return len(entries), err
}

// sameStoreDir reports whether root is still the directory rec records the
// create made: its device and inode. A record without them, or a platform
// that has none, proves nothing.
func sameStoreDir(root string, rec storeRootRecord) (bool, error) {
	if !rec.Made || rec.Ino == 0 {
		return false, nil
	}
	dev, ino, known, err := dirIdentity(root)
	if err != nil {
		return false, fmt.Errorf("check store root %q: %w", root, err)
	}
	return known && dev == rec.Dev && ino == rec.Ino, nil
}

// writeStoreMarker writes token into root's storeRootMarker, durably.
func writeStoreMarker(root, token string) error {
	if err := writeFileAtomic(root, storeRootMarker, []byte(token)); err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	return nil
}

// storeRootMarkHook, when set, runs in markOwnStoreRoot once the root's
// identity is proved and before its marker is written. It is nil outside
// tests, which set it to swap the directory at the root's path there.
var storeRootMarkHook func(root string)

// markOwnStoreRoot opens root, proves the open directory the one rec
// records -- the directory at the path, with the identity the create's
// Mkdir gave it -- and writes token as its marker through that handle
// (invariant D4, docs/plans/923.md). record, when set, runs between the
// proof and the marker: the roots record that names the token is durable
// before any directory holds it. A directory renamed into root's place
// after the proof never receives the marker: the write goes to the
// directory that was proved, wherever it now is.
func markOwnStoreRoot(root string, rec storeRootRecord, token string, record func() error) error {
	dir, err := os.OpenRoot(root)
	if err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	defer func() { _ = dir.Close() }()
	opened, err := dir.Stat(".")
	if err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	atPath, err := os.Lstat(root)
	if err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	if !atPath.IsDir() || !os.SameFile(opened, atPath) {
		return &StoreRootSwappedError{Root: root, Mode: atPath.Mode(), Replaced: true}
	}
	dev, ino, known := fileIdentity(opened)
	if !rec.Made || rec.Ino == 0 || !known || dev != rec.Dev || ino != rec.Ino {
		// The directory the store opened is not the one the create made.
		return &StoreRootSwappedError{Root: root, Mode: os.ModeDir, Replaced: true}
	}
	if record != nil {
		if err := record(); err != nil {
			return err
		}
	}
	if hook := storeRootMarkHook; hook != nil {
		hook(root)
	}
	if err := writeOpenedMarker(root, dir, token); err != nil {
		return err
	}
	// The marker is in the proved directory whatever the path names now;
	// the open that follows goes by the path, so the path must still name
	// that directory once the marker is written (invariant D4).
	again, err := os.Lstat(root)
	if err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	if !again.IsDir() || !os.SameFile(opened, again) {
		return &StoreRootSwappedError{Root: root, Mode: again.Mode(), Replaced: true}
	}
	return nil
}

// writeOpenedMarker writes token as the marker of the open directory dir,
// whose path was root when it was opened: a temporary file synced, then
// renamed onto the marker, then the directory synced.
func writeOpenedMarker(root string, dir *os.Root, token string) error {
	suffix, err := randomHex(8)
	if err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	tmp := "." + storeRootMarker + "-" + suffix + ".tmp"
	f, err := dir.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	defer func() { _ = dir.Remove(tmp) }()
	if _, err := f.WriteString(token); err != nil {
		_ = f.Close()
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	if err := fsync.File(f); err != nil {
		_ = f.Close()
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	if err := dir.Rename(tmp, storeRootMarker); err != nil {
		return fmt.Errorf("mark store root %q: %w", root, err)
	}
	// The rename is synced through the proved directory's handle, not
	// its path, which may name another directory by now.
	if err := fsync.SyncRoot(dir, root); err != nil {
		return fmt.Errorf("sync store root %q: %w", root, err)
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
// dbDir's adoptedRootsFile records that the create's own Mkdir made it
// (makeStoreRoot, storeRootRecord.Made), with the directory's device and
// inode. A root with no such record -- an operator's directory, one a
// create of an earlier version opened, or one whose create stopped before
// it proved it made the root -- is removed only while empty. One that
// holds entries is left as it is when it lies inside dbDir (clearDBDir
// removes the database's own directory next), and otherwise refused
// (*StoreRootUnprovenError): nothing proves its entries are the store's,
// and a drop that reported success over them would keep the database's
// files. An adopted directory the root was made inside is kept with
// everything else in it. Invariant D4: the root, and the adopted
// directory, are acted on only while each is still a directory, a symlink
// never followed, and only while the root still holds the token the create
// recorded (storeRootMarker) or, with its marker gone, is still the
// directory the create made (its recorded device and inode), whatever
// state a drop cut off part way left: a directory re-created by someone
// else is not removed (*StoreRootSwappedError with Replaced). Each removal
// is fsynced into its parent directory before this returns.
func removeStoreRoot(dbDir, root string) error {
	root = filepath.Clean(root)
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	rec, recorded := records[root]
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
	if !recorded || !rec.Made {
		return removeUnprovenRoot(dbDir, root)
	}
	// Without the recorded token the root is the create's only while it
	// is still the directory the create made. Anything else at the path
	// was put there by someone else and is not touched: the check is made
	// on the directory opened, and every removal goes through it
	// (removeOwnedRoot).
	return removeOwnedRoot(dbDir, root)
}

// removeOwnedRoot removes root, a store root dbDir records, through the
// directory openOwnStoreRoot opened and proved: its entries, then its
// marker, then the directory itself, which the last step removes only
// while it is empty -- a directory renamed into root's place after the
// proof keeps everything it holds (round 8 finding 2 of go-qrdb#923). A
// root that is gone is not an error.
func removeOwnedRoot(dbDir, root string) error {
	dir, err := openOwnStoreRoot(dbDir, root)
	if err != nil || dir == nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	names, err := openedNames(dir)
	if err != nil {
		return fmt.Errorf("list store root %q: %w", root, err)
	}
	for _, name := range names {
		if name == storeRootMarker {
			continue
		}
		if err := fsync.RemoveAllIn(dir, root, name); err != nil {
			return fmt.Errorf("remove store entry %q: %w", filepath.Join(root, name), err)
		}
		dropStep(dropStepStoreEntry)
	}
	if err := fsync.Dir(root); err != nil {
		return fmt.Errorf("sync store root %q: %w", root, err)
	}
	// The marker and the root go between the same two syncs: no durable
	// image holds the root without its marker, which a copy of the tree
	// (a restore, which gives it a new inode) could no longer prove.
	if err := dir.Remove(storeRootMarker); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove store root marker in %q: %w", root, err)
	}
	if err := os.Remove(root); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove store root %q: %w", root, err)
	}
	if err := fsync.Dir(filepath.Dir(root)); err != nil {
		return fmt.Errorf("sync the parent of store root %q: %w", root, err)
	}
	return nil
}

// openedNames lists the names in dir, an opened directory.
func openedNames(dir *os.Root) ([]string, error) {
	f, err := dir.Open(".")
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return f.Readdirnames(-1)
}

// removeUnprovenRoot removes root, a store root no record proves the
// create made, only while it is empty. One that holds entries is left for
// clearDBDir when it lies inside dbDir, the database's own directory, and
// otherwise refused (*StoreRootUnprovenError): the drop stays fenced until
// an operator has moved or removed what it holds.
func removeUnprovenRoot(dbDir, root string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return fmt.Errorf("list store root %q: %w", root, err)
	}
	if len(entries) == 0 {
		return removeEmptyDir(root)
	}
	if rel, rerr := filepath.Rel(filepath.Clean(dbDir), root); rerr == nil && rel != "." && rel != ".." &&
		!strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil
	}
	return &StoreRootUnprovenError{Root: root, Entries: len(entries)}
}

// removeEmptyDir removes dir only while it is empty, and fsyncs its parent
// so the removal survives a power loss. A directory that holds anything is
// left as it is, and is not an error: removeUnprovenRoot decides on one
// found holding entries.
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

// madeDir is a directory a create's own Mkdir made (createUndo.mkdirOwn),
// with the identity it had then; info is nil when it could not be read.
type madeDir struct {
	path string
	info os.FileInfo
}

// openMadeDir opens d.path and returns it only while the open directory is
// the one d's Mkdir made: the directory at the path, not a symlink's target,
// with the identity d recorded. A directory that is gone returns nil.
// Anything else at the path, or a directory d has no identity for, is
// refused (*StoreRootSwappedError). The caller closes the directory.
func openMadeDir(d madeDir) (*os.Root, error) {
	exists, err := lstatDir(d.path)
	if err != nil || !exists {
		return nil, err
	}
	dir, err := os.OpenRoot(d.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open directory %q: %w", d.path, err)
	}
	opened, err := dir.Stat(".")
	var atPath os.FileInfo
	if err == nil {
		atPath, err = os.Lstat(d.path)
	}
	if err == nil && (d.info == nil || !atPath.IsDir() || !os.SameFile(opened, atPath) || !os.SameFile(opened, d.info)) {
		err = &StoreRootSwappedError{Root: d.path, Mode: atPath.Mode(), Replaced: true}
	}
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	return dir, nil
}

// removeMadeDir removes d, a directory a create's own Mkdir made, through
// the directory openMadeDir proved: its entries, then the directory itself
// only while it is empty (rmdirDurably). A directory put at the path since
// keeps everything it holds, and is refused; one that is gone is not an
// error.
func removeMadeDir(d madeDir) error {
	dir, err := openMadeDir(d)
	if err != nil || dir == nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	names, err := openedNames(dir)
	if err != nil {
		return fmt.Errorf("list directory %q: %w", d.path, err)
	}
	for _, name := range names {
		if err := fsync.RemoveAllIn(dir, d.path, name); err != nil {
			return fmt.Errorf("remove %q: %w", filepath.Join(d.path, name), err)
		}
	}
	return rmdirDurably(d.path)
}

// rmdirDurably removes path only while it is an empty directory -- an
// rmdir, never an unlink or a recursive removal by name -- and fsyncs its
// parent. A path that is gone, not a directory or not empty (something put
// there since the caller emptied the directory it proved) is kept, and is
// not an error.
func rmdirDurably(path string) error {
	if err := syscall.Rmdir(path); err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTEMPTY) ||
			errors.Is(err, syscall.EEXIST) || errors.Is(err, syscall.ENOTDIR) {
			return nil
		}
		return fmt.Errorf("remove directory %q: %w", path, err)
	}
	if err := fsync.Dir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("sync the parent of %q: %w", path, err)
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
// but its adoptedRootsFile, and fsyncs the directory. A store root the
// directory records goes through removeOwnedRoot. A directory that is
// already gone is not an error.
// clearDBDir removes every entry of a dropped database's catalog directory
// but its adoptedRootsFile, through the directory opened once, and fsyncs
// it. A store root the directory records goes through removeOwnedRoot. It
// returns what it cleared: the directory and the roots file, by identity,
// for retireDBDir. A directory that is already gone is not an error.
func clearDBDir(dbDir string) (clearedDBDir, error) {
	dir, err := os.OpenRoot(dbDir)
	if errors.Is(err, os.ErrNotExist) {
		return clearedDBDir{}, nil
	}
	if err != nil {
		return clearedDBDir{}, err
	}
	defer func() { _ = dir.Close() }()
	opened, err := dir.Stat(".")
	if err != nil {
		return clearedDBDir{}, err
	}
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		return clearedDBDir{}, err
	}
	names, err := openedNames(dir)
	if err != nil {
		return clearedDBDir{}, err
	}
	for _, name := range names {
		if name == adoptedRootsFile {
			continue
		}
		path := filepath.Join(dbDir, name)
		if _, recorded := records[path]; recorded {
			// A store root in the catalog directory (an object-storage
			// database's default data directory) is removed only through
			// the directory proved its own, never by name: another store
			// may stand at its path now (round 8 finding 2).
			if err := removeOwnedRoot(dbDir, path); err != nil {
				return clearedDBDir{}, err
			}
			continue
		}
		if err := fsync.RemoveAllIn(dir, dbDir, name); err != nil {
			return clearedDBDir{}, err
		}
	}
	if err := fsync.Dir(dbDir); err != nil {
		return clearedDBDir{}, err
	}
	cleared := clearedDBDir{dir: opened}
	if fi, err := dir.Lstat(adoptedRootsFile); err == nil && fi.Mode().IsRegular() {
		cleared.roots = fi
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return clearedDBDir{}, err
	}
	return cleared, nil
}

// clearedDBDir is what clearDBDir cleared: the catalog directory and its
// adoptedRootsFile as they were then, by identity; nil when absent.
type clearedDBDir struct {
	dir, roots os.FileInfo
}

// retireDBDir removes a dropped database's catalog directory once the
// catalog record is gone (invariant D2): only the adoptedRootsFile
// clearDBDir left, and only while the directory and the file are still the
// ones it cleared, then the directory itself while it is empty, by rmdir
// (rmdirDurably) -- never a recursive removal by name. A directory put at
// the path since, or anything put in the cleared one, is kept with what it
// holds (invariants D1 and D4, review finding 1 of PR #2793, round 9): it
// is a successor's, and the drop is complete without it.
func retireDBDir(dbDir string, cleared clearedDBDir) error {
	if cleared.dir == nil {
		return nil
	}
	dir, err := os.OpenRoot(dbDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open catalog directory %q: %w", dbDir, err)
	}
	defer func() { _ = dir.Close() }()
	opened, err := dir.Stat(".")
	if err != nil {
		return fmt.Errorf("check catalog directory %q: %w", dbDir, err)
	}
	atPath, err := os.Lstat(dbDir)
	if err != nil {
		return fmt.Errorf("check catalog directory %q: %w", dbDir, err)
	}
	if !atPath.IsDir() || !os.SameFile(opened, atPath) || !os.SameFile(opened, cleared.dir) {
		return nil
	}
	if cleared.roots != nil {
		fi, err := dir.Lstat(adoptedRootsFile)
		switch {
		case err == nil && os.SameFile(fi, cleared.roots):
			if err := dir.Remove(adoptedRootsFile); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("remove %q: %w", filepath.Join(dbDir, adoptedRootsFile), err)
			}
			if err := fsync.Dir(dbDir); err != nil {
				return fmt.Errorf("sync catalog directory %q: %w", dbDir, err)
			}
		case err != nil && !errors.Is(err, os.ErrNotExist):
			return fmt.Errorf("check %q: %w", filepath.Join(dbDir, adoptedRootsFile), err)
		}
	}
	return rmdirDurably(dbDir)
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
