// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package database

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// keyedSuffix / backupSuffix name the transient staging directories created
// during a swap migration. A re-encrypted copy is built at <dir><keyedSuffix>,
// then on commit the original is moved to <dir><backupSuffix> and the keyed
// copy renamed into place; the backup is removed only after the commit fully
// succeeds.
const (
	keyedSuffix  = ".keyed"
	backupSuffix = ".premigrate"
)

// MigrateStoreDirError wraps a per-store-directory failure during a node
// encryption migration, naming the directory at fault.
type MigrateStoreDirError struct {
	Dir string
	Err error
}

func (e *MigrateStoreDirError) Error() string {
	return "database: migrate node encryption: store " + e.Dir + ": " + e.Err.Error()
}

func (e *MigrateStoreDirError) Unwrap() error { return e.Err }

// storeRecodeFunc re-encrypts the store at srcDir, readable under srcEnc, into
// dstDir under dstEnc, returning the units it processed.
type storeRecodeFunc func(ctx context.Context, srcDir string, srcEnc *atrest.Encryptor, dstDir string, dstEnc *atrest.Encryptor) (int64, error)

// storeVerifyFunc proves the store at dstDir, readable under dstEnc, holds
// exactly the records of the one at srcDir, readable under srcEnc.
type storeVerifyFunc func(ctx context.Context, srcDir string, srcEnc *atrest.Encryptor, dstDir string, dstEnc *atrest.Encryptor) error

// migratedStore is one store directory a migration moves, with how it is
// recoded and verified.
type migratedStore struct {
	dir    string
	recode storeRecodeFunc
	verify storeVerifyFunc
}

// NodeStoreMigration drives an at-rest encryption migration for a single node's
// data stores, using the swap mechanism: each store is logically copied into a
// freshly-keyed sibling, verified, and atomically swapped into place; the
// barrier's root key is then transitioned to the keyed strategy.
//
// The caller is responsible for QUIESCING the node first: every store directory
// in StoreDirs must be CLOSED before Run is invoked (this is the quiesced
// availability mode — a maintenance window). The caller reopens the stores
// under the keyed barrier afterwards (typically by restarting the node).
//
// Source is the live none-strategy barrier (owner of the journal and the
// canonical root-key path). Target is a freshly-minted keyed barrier
// (initialized + unsealed over a staging root-key path in the same seal store);
// its Encryptor encrypts the migrated data and its sealed root key is adopted
// at commit.
//
// StoreDirs are Pebble stores, recoded by the migration's mechanism.
// FileStoreDirs are file-backend stores (pkg/storage/file), which are not
// Pebble stores: each is copied and verified record by record through the
// file engine (ReencryptFileStore) whatever the mechanism, and is swapped and
// journaled alongside StoreDirs.
type NodeStoreMigration struct {
	Source        *seal.StorageBarrier
	Target        *seal.StorageBarrier
	StoreDirs     []string
	FileStoreDirs []string
	Logger        *slog.Logger

	// Records are keyspaces kept in the barrier's own backend (the seal
	// store's secrets) that the migration re-encrypts with the stores: staged
	// under the keyed root key, verified, and committed past the point of no
	// return, all journaled so recovery rolls them back or forward.
	Records []seal.StagedRecords
	// RetireRecords runs after the records commit to retire the plaintext
	// history they leave behind; nil means nothing to retire.
	RetireRecords func(context.Context) error

	// journal optionally overrides where the crash-safe migration journal calls
	// (Begin/Checkpoint/Finish/AdoptMigratedRootKey) are routed. When nil — the
	// production default — they go to Source. It exists purely as a test seam for
	// fault injection of the journal's defensive error branches; it never changes
	// behaviour in production callers, which leave it unset.
	journal migrationJournalStore
}

// migrationJournalStore captures exactly the crash-safe journal operations Run
// drives during a migration. *seal.StorageBarrier satisfies it, so the live
// barrier is the default implementation.
type migrationJournalStore interface {
	BeginMigration(context.Context, seal.MigrationOptions) (*seal.MigrationJournal, error)
	CheckpointMigration(context.Context, *seal.MigrationJournal) error
	FinishMigration(context.Context) error
	AdoptMigratedRootKey(context.Context, *seal.StorageBarrier) error
	LoadMigrationJournal(context.Context) (*seal.MigrationJournal, error)
}

// Compile-time assertion that the live barrier satisfies the journal seam.
var _ migrationJournalStore = (*seal.StorageBarrier)(nil)

// journalStore returns the journal sink: the test override when set, otherwise
// the live Source barrier.
func (m *NodeStoreMigration) journalStore() migrationJournalStore {
	if m.journal != nil {
		return m.journal
	}
	return m.Source
}

// stores returns every store the migration moves: each Pebble store recoded by
// the mechanism's recode, then each file store through the file engine.
func (m *NodeStoreMigration) stores(recode storeRecodeFunc) []migratedStore {
	out := make([]migratedStore, 0, len(m.StoreDirs)+len(m.FileStoreDirs))
	for _, dir := range m.StoreDirs {
		out = append(out, migratedStore{dir: dir, recode: recode, verify: VerifyReencryptedStore})
	}
	for _, dir := range m.FileStoreDirs {
		out = append(out, migratedStore{dir: dir, recode: ReencryptFileStore, verify: VerifyReencryptedFileStore})
	}
	return out
}

// dirs returns every store directory the migration stages, swaps and
// journals.
func (m *NodeStoreMigration) dirs() []string {
	return append(append([]string(nil), m.StoreDirs...), m.FileStoreDirs...)
}

// Run executes the migration end to end with crash-safe journalling. On
// success every store directory holds keyed (encrypted) data and the barrier's
// persisted root key is the keyed one. Each store's staging copy is built in
// a per-attempt staging directory (<dir>.keyed-<id>) whose identity the
// journal records before it is created. On failure before the commit point
// the staging copies it created are durably removed and the originals are
// untouched; a store whose keyed sibling (<dir>.keyed) already exists is
// refused with ErrMigrationForeignStaging and that sibling is left in place.
// A staging copy that cannot be removed is reported joined with the failure
// and stays recorded in the failed journal; the next Run removes it before it
// begins, and refuses with seal.ErrMigrationStagingOutstanding while it
// cannot.
func (m *NodeStoreMigration) Run(ctx context.Context, opts seal.MigrationOptions) (err error) {
	// Select the per-store recodec by mechanism. Swap performs a logical
	// key/value copy (Pebble rebuilds its layout); in-place performs a raw,
	// structure-preserving file-by-file recodec. Both write to a keyed sibling
	// directory and share the crash-safe verify + atomic-swap commit below.
	var recode storeRecodeFunc
	switch opts.Mechanism {
	case seal.MechanismSwap:
		recode = ReencryptPebbleStore
	case seal.MechanismInPlace:
		recode = ReencryptStoreFiles
	default:
		return seal.ErrMigrationInvalidMechanism
	}
	stores := m.stores(recode)
	src := atrest.New(m.Source)
	dst := atrest.New(m.Target)

	// A failed attempt whose rollback could not remove every staging copy
	// left them recorded in its journal: remove them first, so BeginMigration
	// never overwrites the only record of a copy still on disk.
	if perr := m.removeOutstandingStaging(ctx); perr != nil {
		return perr
	}
	j, err := m.journalStore().BeginMigration(ctx, opts)
	if err != nil {
		return err
	}
	// Roll back staging copies if we fail before reaching the commit point.
	// Registered BEFORE the StagingRootKeyPath checkpoint below so a failure of
	// THAT checkpoint also rolls the journal to a terminal phase — otherwise a
	// leftover non-terminal journal makes the next BeginMigration return
	// ErrMigrationInProgress and wedge every retry.
	defer func() {
		if err != nil && !j.Committed() {
			if rerr := m.rollback(ctx, j); rerr != nil {
				err = errors.Join(err, fmt.Errorf("roll back: %w", rerr))
			}
		}
	}()
	// Record the keyed target's root-key path so crash recovery can adopt its
	// sealed blob if the process dies mid-commit (after the data dirs are
	// swapped but before the canonical root key is updated), and the store
	// directories so recovery can roll their swaps forward or back from the
	// journal alone.
	j.StoreDirs = m.dirs()
	j.StagingOwned = true
	if m.Target != nil {
		j.StagingRootKeyPath = m.Target.RootKeyPath()
	}
	if cerr := m.journalStore().CheckpointMigration(ctx, j); cerr != nil {
		err = cerr
		return err
	}

	// --- Copy phase: re-encrypt each store into a keyed sibling. ----------
	j.Phase = seal.PhaseCopying
	if err := m.journalStore().CheckpointMigration(ctx, j); err != nil {
		return err
	}
	for _, s := range stores {
		if j.Stores[s.dir] {
			continue // already copied (resume)
		}
		// A pre-existing <dir>.keyed sibling (another migration's, an
		// operator's, or a stale copy) is refused and left untouched, never
		// deleted. The migration's own copy is built in a per-attempt staging
		// directory whose identity the journal records (Stores[dir] = false:
		// copy begun, not done) BEFORE claimStaging creates it exclusively,
		// so a crash at any point leaves recovery a record it can verify:
		// it removes only a directory whose owner file names that identity,
		// or one a claim was cut short in.
		keyedDir := s.dir + keyedSuffix
		if _, lerr := os.Lstat(keyedDir); lerr == nil {
			err = &MigrateStoreDirError{Dir: s.dir, Err: fmt.Errorf("%w: %s", ErrMigrationForeignStaging, keyedDir)}
			return err
		} else if !errors.Is(lerr, fs.ErrNotExist) {
			err = &MigrateStoreDirError{Dir: s.dir, Err: fmt.Errorf("inspect %s: %w", keyedDir, lerr)}
			return err
		}
		id, ierr := newStagingID()
		if ierr != nil {
			err = &MigrateStoreDirError{Dir: s.dir, Err: ierr}
			return err
		}
		if j.Stores == nil {
			j.Stores = map[string]bool{}
		}
		if j.Staging == nil {
			j.Staging = map[string]string{}
		}
		j.Stores[s.dir] = false
		j.Staging[s.dir] = id
		if cerr := m.journalStore().CheckpointMigration(ctx, j); cerr != nil {
			err = cerr
			return err
		}
		copyIdent, serr := claimStaging(s.dir, id)
		if serr != nil {
			if errors.Is(serr, ErrMigrationForeignStaging) {
				// Not this migration's: the rollback leaves it.
				retireStaging(j, s.dir)
			}
			err = &MigrateStoreDirError{Dir: s.dir, Err: serr}
			return err
		}
		// The copy directory's identity, read by the claim through the
		// directory it created (never by a fresh lookup of the path), is
		// what the swap later requires at the staging or live path: a
		// replacement is never installed.
		if j.StoreIdentity == nil {
			j.StoreIdentity = map[string]seal.DirIdentity{}
		}
		j.StoreIdentity[s.dir] = copyIdent
		// Persisted BEFORE anything is written into the copy: a rollback
		// deletes the copy's contents only while the directory at the
		// staging path is this one, so a replacement put there is left. A
		// crash before this checkpoint leaves the copy empty, and recovery
		// then removes it only without recursion.
		if cerr := m.journalStore().CheckpointMigration(ctx, j); cerr != nil {
			err = cerr
			return err
		}
		if _, cerr := s.recode(ctx, s.dir, src, stagingDir(j, s.dir), dst); cerr != nil {
			err = &MigrateStoreDirError{Dir: s.dir, Err: cerr}
			return err
		}
		// The keyed copy is durable before the journal records it: the
		// commit swaps it in on the journal's word alone.
		if serr := SyncStoreTree(stagingDir(j, s.dir)); serr != nil {
			err = &MigrateStoreDirError{Dir: s.dir, Err: serr}
			return err
		}
		j.Stores[s.dir] = true
		if err := m.journalStore().CheckpointMigration(ctx, j); err != nil {
			return err
		}
	}
	// Records kept in the barrier's own backend (the seal store's secrets)
	// are staged under the keyed root key beside their live records, which
	// stay readable until the commit. The journal names each keyspace BEFORE
	// the first record is staged, so every later checkpoint carries it: a
	// crash before the commit point rolls the staged set back at boot, a
	// crash past it rolls the set forward (RecoverInterruptedMigration).
	if len(m.Records) > 0 {
		j.StagedRecords = append(j.StagedRecords, m.Records...)
		if cerr := m.journalStore().CheckpointMigration(ctx, j); cerr != nil {
			err = cerr
			return err
		}
		for _, rec := range m.Records {
			if _, serr := m.Source.StageMigratedRecords(ctx, m.Target, rec); serr != nil {
				err = fmt.Errorf("re-encrypt records %q: %w", rec.Prefix, serr)
				return err
			}
		}
	}

	// --- Verify phase: prove no data loss before the point of no return. --
	j.Phase = seal.PhaseVerifying
	if err := m.journalStore().CheckpointMigration(ctx, j); err != nil {
		return err
	}
	for _, s := range stores {
		if verr := s.verify(ctx, s.dir, src, stagingDir(j, s.dir), dst); verr != nil {
			err = &MigrateStoreDirError{Dir: s.dir, Err: verr}
			return err
		}
		if verr := requireStoreIdentity(j, s.dir); verr != nil {
			err = &MigrateStoreDirError{Dir: s.dir, Err: verr}
			return err
		}
	}
	for _, rec := range m.Records {
		if verr := m.Source.VerifyMigratedRecords(ctx, m.Target, rec); verr != nil {
			err = fmt.Errorf("verify re-encrypted records %q: %w", rec.Prefix, verr)
			return err
		}
	}

	// --- Commit phase: point of no return; recovery rolls FORWARD. --------
	j.Phase = seal.PhaseCommitting
	if err := m.journalStore().CheckpointMigration(ctx, j); err != nil {
		return err
	}
	// 1. Swap each keyed copy into place, keeping a backup of the original.
	for _, dir := range j.StoreDirs {
		if serr := swapStaged(j, dir, func() error { return m.journalStore().CheckpointMigration(ctx, j) }); serr != nil {
			err = &MigrateStoreDirError{Dir: dir, Err: serr}
			return err
		}
	}
	// 2. Adopt the keyed root key as the canonical root key.
	if err := m.journalStore().AdoptMigratedRootKey(ctx, m.Target); err != nil {
		return err
	}
	// 3. Copy each staged record over its live record, then retire the
	// plaintext history the replaced records leave behind. A failure (or a
	// crash) returns with the committed journal still in place, so the next
	// boot's RecoverInterruptedMigration rolls the records forward. A record
	// commit failure is ErrMigrationRecordsPending: the caller must complete
	// it (FinishCommittedMigration) before it serves on the adopted root. A
	// retirement failure after the records commit is ErrMigrationRetirePending.
	if len(j.StagedRecords) > 0 {
		if cerr := m.Source.CommitStagedRecords(ctx, j.StagedRecords); cerr != nil {
			return fmt.Errorf("%w: commit re-encrypted records: %w", ErrMigrationRecordsPending, cerr)
		}
	}
	if m.RetireRecords != nil {
		if rerr := m.RetireRecords(ctx); rerr != nil {
			return fmt.Errorf("%w: retire the replaced records' plaintext history: %w", ErrMigrationRetirePending, rerr)
		}
	}
	// 4. Remove the pre-migration backups, durably, now that the adopted root
	// key and the records are committed: a backup a power loss brings back
	// would leave a copy under the retired key beside the live store.
	if derr := discardStoreBackups(j.StoreDirs); derr != nil {
		return fmt.Errorf("%w: %w", ErrMigrationRetirePending, derr)
	}

	// --- Done. -----------------------------------------------------------
	j.Phase = seal.PhaseComplete
	if err := m.journalStore().CheckpointMigration(ctx, j); err != nil {
		return err
	}
	if err := m.journalStore().FinishMigration(ctx); err != nil {
		return err
	}
	if m.Logger != nil {
		m.Logger.Info("node encryption migration complete",
			slog.Int("stores", len(stores)),
			slog.String("strategy", string(opts.TargetStrategy)))
	}
	return nil
}

// swapDir atomically replaces dir with dir+keyedSuffix, moving the original to
// dir+backupSuffix. If a prior partial commit already moved the original away,
// the backup is preserved and only the rename-in is performed (idempotent for
// roll-forward recovery).
func swapDir(dir string) error {
	_, err := swapInto(dir, dir+keyedSuffix)
	return err
}

// swapInto is swapDir with the keyed copy at keyedDir. It reports whether
// this call renamed the keyed copy into dir: false when the copy was absent
// (the guard below), so the caller never takes dir for a store it installed.
func swapInto(dir, keyedDir string) (bool, error) {
	backupDir := dir + backupSuffix
	// Idempotent for recovery: if the keyed copy is absent the swap already
	// completed for this dir (dir holds the keyed data), so there is nothing to
	// do. Without this guard a second call would move the keyed dir aside with
	// no replacement, destroying it.
	if _, err := os.Stat(keyedDir); os.IsNotExist(err) {
		return false, nil
	}
	// Move original aside (if still present and not already backed up).
	if _, err := os.Stat(dir); err == nil {
		if _, berr := os.Stat(backupDir); berr == nil {
			// A backup already exists from a prior attempt; discard the stale
			// original so the rename target is free.
			if rerr := os.RemoveAll(dir); rerr != nil {
				return false, rerr
			}
		} else if rerr := fsync.Rename(dir, backupDir); rerr != nil {
			return false, rerr
		}
	}
	// Move the keyed copy into place. Both renames are durable: the pair is a
	// two-step commit whose intermediate state (original moved aside, keyed
	// copy not yet in place) has NO directory at dir. A crash there is
	// recoverable only because the guard above reads it as "swap already
	// completed" or the backup restores it -- and both readings depend on the
	// directory entries surviving the crash in the order they were written
	// (go-qrdb#268).
	if _, err := os.Stat(keyedDir); err != nil {
		return false, nil
	}
	if rerr := fsync.Rename(keyedDir, dir); rerr != nil {
		return false, rerr
	}
	return true, nil
}

// ErrMigrationForeignStaging reports that a store directory's keyed staging
// sibling (<dir>.keyed) already exists before the migration created it. The
// migration refuses rather than delete a directory it never recorded as its
// own; the operator removes or moves it and retries.
var ErrMigrationForeignStaging = errors.New("qrdb/database: migration staging directory already exists and is not this migration's; refused, left untouched")

// ErrMigrationStagingUnverified is returned when a committed migration's
// swap finds a staging directory that is absent or not this migration's and
// its journal records no completed swap of that store: nothing proves the
// verified copy reached the live directory, so the roll-forward stops with
// the journal kept and the target root key not adopted.
var ErrMigrationStagingUnverified = errors.New("qrdb/database: migration staging copy cannot be shown to have reached its live directory; roll-forward refused, journal kept")

// Each staging copy of a migration that records staging ownership is built
// in its own per-attempt staging directory, <dir>.keyed-<id>, whose id the
// journal records (MigrationJournal.Staging) BEFORE the directory is
// created. The directory holds an owner file naming the id and the copy
// itself (stagingStoreName), so recovery tells this migration's staging
// copy from a directory placed at its path by anyone else.
const (
	stagingOwnerFile = "owner"
	stagingOwnerTemp = "owner.tmp"
	stagingStoreName = "store"
)

// stagingRoot names the per-attempt staging directory of dir for id.
func stagingRoot(dir, id string) string { return dir + keyedSuffix + "-" + id }

// stagingDir returns where j builds dir's staging copy: inside the attempt's
// staging directory, or the fixed <dir>.keyed sibling of a journal that
// records no staging identity for dir.
func stagingDir(j *seal.MigrationJournal, dir string) string {
	if id := j.Staging[dir]; id != "" {
		return filepath.Join(stagingRoot(dir, id), stagingStoreName)
	}
	return dir + keyedSuffix
}

// newStagingID returns a fresh random staging identity.
func newStagingID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate a staging identity: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// claimStaging creates dir's per-attempt staging directory for id
// exclusively, writes its owner file atomically (a temporary file renamed
// into place, each step durable), and creates the empty directory the copy
// is built in. It returns the identity of that copy directory, read through
// a handle opened inside the staging directory it claimed: the directory it
// identifies is the one the claim created there, and it is empty, so a
// directory moved into the copy's path before its identity is read is
// refused, never recorded as the migration's copy. It returns
// ErrMigrationForeignStaging when anything already exists at the staging
// directory's path, or when the staging directory or its copy directory is
// replaced during the claim, and the creation error otherwise.
func claimStaging(dir, id string) (seal.DirIdentity, error) {
	root := stagingRoot(dir, id)
	if err := claimStagingRoot(dir, id); err != nil {
		return seal.DirIdentity{}, err
	}
	r, _, err := openStagingRoot(root)
	if err != nil {
		return seal.DirIdentity{}, fmt.Errorf("%w: reopen claimed staging directory %s: %w", ErrMigrationForeignStaging, root, err)
	}
	if r == nil {
		return seal.DirIdentity{}, fmt.Errorf("%w: %s was replaced during its claim", ErrMigrationForeignStaging, root)
	}
	defer func() { _ = r.Close() }()
	if state, _, err := inspectStagingIn(r, root, id); err != nil {
		return seal.DirIdentity{}, err
	} else if state != stagingOurs {
		return seal.DirIdentity{}, fmt.Errorf("%w: %s was replaced during its claim", ErrMigrationForeignStaging, root)
	}
	store := filepath.Join(root, stagingStoreName)
	if err := r.Mkdir(stagingStoreName, 0o700); err != nil {
		return seal.DirIdentity{}, fmt.Errorf("create staging copy directory %s: %w", store, err)
	}
	claimStoreHook(store)
	ident, err := createdCopyIdentity(r, store)
	if err != nil {
		return seal.DirIdentity{}, err
	}
	if err := fsync.Dir(root); err != nil {
		return seal.DirIdentity{}, fmt.Errorf("sync staging directory %s: %w", root, err)
	}
	return ident, nil
}

// claimStoreHook runs after claimStaging creates the copy directory and
// before it reads its identity. Tests use it to replace the directory there.
var claimStoreHook = func(string) {}

// createdCopyIdentity returns the identity of the copy directory claimStaging
// just created in the staging directory r holds (reached at store), read
// through a handle opened inside r and checked to be an empty directory: a
// directory holding anything is not the one the claim created, and is
// refused with ErrMigrationForeignStaging.
func createdCopyIdentity(r *os.Root, store string) (seal.DirIdentity, error) {
	fi, err := r.Lstat(stagingStoreName)
	if err != nil {
		return seal.DirIdentity{}, fmt.Errorf("%w: inspect staging copy directory %s: %w", ErrMigrationForeignStaging, store, err)
	}
	if !fi.IsDir() {
		return seal.DirIdentity{}, fmt.Errorf("%w: %s is not the copy directory the claim created", ErrMigrationForeignStaging, store)
	}
	d, err := r.Open(stagingStoreName)
	if err != nil {
		return seal.DirIdentity{}, fmt.Errorf("open staging copy directory %s: %w", store, err)
	}
	defer func() { _ = d.Close() }()
	ident, err := openDirIdentity(d, fi, store)
	if err != nil {
		return seal.DirIdentity{}, fmt.Errorf("%w: %w", ErrMigrationForeignStaging, err)
	}
	if names, err := d.Readdirnames(1); err == nil || !errors.Is(err, io.EOF) {
		if err != nil {
			return seal.DirIdentity{}, fmt.Errorf("list staging copy directory %s: %w", store, err)
		}
		return seal.DirIdentity{}, fmt.Errorf("%w: %s holds %q, so it is not the empty copy directory the claim created", ErrMigrationForeignStaging, store, names[0])
	}
	return ident, nil
}

// claimStagingRoot creates the staging directory of identity id for dir
// exclusively and commits its owner file, which names id: from then on the
// directory is provably this migration's. It creates no copy directory.
func claimStagingRoot(dir, id string) error {
	root := stagingRoot(dir, id)
	if err := os.Mkdir(root, 0o700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("%w: %s", ErrMigrationForeignStaging, root)
		}
		return fmt.Errorf("create staging directory %s: %w", root, err)
	}
	if err := fsync.Dir(filepath.Dir(root)); err != nil {
		return fmt.Errorf("sync the parent of staging directory %s: %w", root, err)
	}
	tmp := filepath.Join(root, stagingOwnerTemp)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create staging owner file %s: %w", tmp, err)
	}
	_, werr := f.WriteString(id)
	if werr == nil {
		werr = fsync.File(f)
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		return fmt.Errorf("write staging owner file %s: %w", tmp, werr)
	}
	if err := fsync.Rename(tmp, filepath.Join(root, stagingOwnerFile)); err != nil {
		return fmt.Errorf("commit staging owner file in %s: %w", root, err)
	}
	return nil
}

// SyncStoreTree makes a recoded keyed copy durable before the journal names
// it or the commit swaps it into place: every regular file and directory
// under dir is fsynced, then dir's parent, so a power loss past the commit
// can never serve a target whose files or directory entries were still only
// in the page cache (plan 923, M4). A missing dir syncs nothing.
func SyncStoreTree(dir string) error {
	if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, werr error) error {
		switch {
		case werr != nil:
			return werr
		case d.IsDir():
			return fsync.Dir(path)
		case d.Type().IsRegular():
			return syncFile(path)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return fsync.Dir(filepath.Dir(dir))
}

// syncFile fsyncs the regular file at path.
func syncFile(path string) error {
	f, err := os.Open(path) // #nosec G304 -- a file under a store directory the migration owns
	if err != nil {
		return err
	}
	// fsync.File, not f.Sync: the power-loss harness keeps only the bytes it
	// sees synced, and a raw Sync would leave the swapped-in copy empty there.
	err = fsync.File(f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// DiscardStoreBackup durably removes the pre-migration backup a committed
// swap of dir left behind. It runs only once the adopted root key is
// durable, and before the journal is cleared: a backup a power loss brings
// back after that is a copy under the retired key beside the live store,
// which no recovery would remove, and which a later rollback would read as
// a swap it began.
func DiscardStoreBackup(dir string) error {
	if err := removeDurably(dir + backupSuffix); err != nil {
		return &MigrateStoreDirError{Dir: dir, Err: err}
	}
	return nil
}

// discardStoreBackups is DiscardStoreBackup over dirs, stopping at the first
// error.
func discardStoreBackups(dirs []string) error {
	for _, dir := range dirs {
		if err := DiscardStoreBackup(dir); err != nil {
			return err
		}
	}
	return nil
}

// stagingOwnership classifies what sits at a recorded staging directory.
type stagingOwnership int

const (
	// stagingAbsent: nothing is at the path (never created, or removed or
	// consumed by a swap).
	stagingAbsent stagingOwnership = iota
	// stagingOurs: a directory whose owner file names the recorded id.
	stagingOurs
	// stagingClaimInterrupted: a directory holding nothing but, at most,
	// the claim's temporary owner file: a claim a crash cut short.
	stagingClaimInterrupted
	// stagingForeign: anything else (another owner, no owner with other
	// content, or not a directory): not this migration's.
	stagingForeign
)

// inspectStaging reports what is at dir's staging directory for id. An
// unreadable state is returned as an error, never read as this migration's.
func inspectStaging(dir, id string) (stagingOwnership, error) {
	return inspectStagingAt(stagingRoot(dir, id), id)
}

// inspectStagingAt classifies the entry at root against identity id without
// following a symbolic link or reading anything but a bounded regular file.
// It is stagingOurs only when root is a directory whose owner entry is a
// regular file holding exactly id, and stagingClaimInterrupted only when root
// is a directory that is empty or holds nothing but a regular owner temp file
// whose bytes begin id (the state a claim, or a removal, cut short leaves).
// Anything else is stagingForeign.
func inspectStagingAt(root, id string) (stagingOwnership, error) {
	r, _, err := openStagingRoot(root)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return stagingAbsent, nil
	case err != nil:
		return stagingForeign, err
	case r == nil:
		return stagingForeign, nil
	}
	defer func() { _ = r.Close() }()
	state, _, err := inspectStagingIn(r, root, id)
	return state, err
}

// openStagingRoot opens the directory at root as an *os.Root, so every later
// lookup resolves inside that one directory even if root is renamed or
// replaced. It returns fs.ErrNotExist when root is absent, and a nil Root
// (with no error) when root is not a directory or the directory opened is not
// the one its Lstat found.
func openStagingRoot(root string) (*os.Root, fs.FileInfo, error) {
	fi, err := os.Lstat(root)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, nil, fs.ErrNotExist
	case err != nil:
		return nil, nil, fmt.Errorf("inspect staging directory %s: %w", root, err)
	case !fi.IsDir():
		return nil, fi, nil
	}
	r, err := os.OpenRoot(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, fs.ErrNotExist
	}
	if err != nil {
		return nil, nil, fmt.Errorf("open staging directory %s: %w", root, err)
	}
	rfi, err := r.Stat(".")
	if err != nil {
		_ = r.Close()
		return nil, nil, fmt.Errorf("inspect staging directory %s: %w", root, err)
	}
	if !os.SameFile(fi, rfi) {
		_ = r.Close()
		return nil, fi, nil
	}
	return r, fi, nil
}

// inspectStagingIn classifies the staging directory r holds (reached at
// root) against id, as inspectStagingAt does, and reports how many entries
// it holds.
func inspectStagingIn(r *os.Root, root, id string) (stagingOwnership, int, error) {
	owner, kind, err := readOwnerEntry(r, root, stagingOwnerFile, len(id))
	if err != nil {
		return stagingForeign, 0, err
	}
	switch kind {
	case ownerEntryFile:
		if string(owner) == id {
			return stagingOurs, 0, nil
		}
		return stagingForeign, 0, nil
	case ownerEntryOther:
		return stagingForeign, 0, nil
	}
	d, err := r.Open(".")
	if err != nil {
		return stagingForeign, 0, fmt.Errorf("open staging directory %s: %w", root, err)
	}
	entries, err := d.ReadDir(-1)
	_ = d.Close()
	if err != nil {
		return stagingForeign, 0, fmt.Errorf("list staging directory %s: %w", root, err)
	}
	for _, e := range entries {
		if e.Name() != stagingOwnerTemp {
			return stagingForeign, len(entries), nil
		}
	}
	if len(entries) == 1 {
		tmp, kind, err := readOwnerEntry(r, root, stagingOwnerTemp, len(id))
		if err != nil {
			return stagingForeign, 1, err
		}
		if kind != ownerEntryFile || !strings.HasPrefix(id, string(tmp)) {
			return stagingForeign, 1, nil
		}
	}
	return stagingClaimInterrupted, len(entries), nil
}

// ownerEntry classifies a staging owner (or owner temp) entry.
type ownerEntry int

const (
	// ownerEntryMissing: nothing exists at the path.
	ownerEntryMissing ownerEntry = iota
	// ownerEntryFile: a regular file no larger than the identity it may name.
	ownerEntryFile
	// ownerEntryOther: a symbolic link, directory, FIFO, device or socket, or
	// a regular file too large to name an identity.
	ownerEntryOther
)

// readOwnerEntry reads the owner entry name in the directory r holds (reached
// at dir, used only in messages) when, and only when, it is a regular file of
// at most limit bytes. It never follows a symbolic link and
// never blocks on a FIFO or device: the entry is inspected with Lstat, opened
// without following a link and without blocking, checked to be the same
// regular file, and read through a bound of limit+1 bytes.
func readOwnerEntry(r *os.Root, dir, name string, limit int) ([]byte, ownerEntry, error) {
	path := filepath.Join(dir, name)
	fi, err := r.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, ownerEntryMissing, nil
	case err != nil:
		return nil, ownerEntryOther, fmt.Errorf("inspect staging owner entry %s: %w", path, err)
	case !fi.Mode().IsRegular() || fi.Size() > int64(limit):
		return nil, ownerEntryOther, nil
	}
	f, err := r.OpenFile(name, os.O_RDONLY|ownerOpenFlags, 0)
	if err != nil {
		return nil, ownerEntryOther, fmt.Errorf("open staging owner entry %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	ofi, err := f.Stat()
	if err != nil {
		return nil, ownerEntryOther, fmt.Errorf("inspect staging owner entry %s: %w", path, err)
	}
	if !ofi.Mode().IsRegular() || !os.SameFile(fi, ofi) {
		return nil, ownerEntryOther, nil
	}
	b, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return nil, ownerEntryOther, fmt.Errorf("read staging owner entry %s: %w", path, err)
	}
	if len(b) > limit {
		return nil, ownerEntryOther, nil
	}
	return b, ownerEntryFile, nil
}

// removeStaging durably removes dir's staging copy recorded in j when it is
// this migration's, and returns nil once nothing of this migration's remains
// there: absent, removed, or a foreign directory left in place. A journal
// without a staging identity for dir names the fixed <dir>.keyed sibling.
func removeStaging(j *seal.MigrationJournal, dir string) error {
	id := j.Staging[dir]
	if id == "" {
		// A record without an identity names no directory this migration
		// can prove is its own: whatever is at the fixed sibling is left.
		return nil
	}
	if j.LegacyMove[dir] {
		// A converted legacy copy whose move under its staging identity a
		// crash or failure cut short: finish the move first, so the copy
		// is removed from where it is and never stranded at <dir>.keyed.
		if err := moveLegacyStaging(j, dir); err != nil {
			return err
		}
	}
	// A completed copy, a recorded swap, or a recorded copy identity proves
	// the claim finished: Run records the copy's identity only once
	// claimStaging has returned it, and a converted legacy record's copy is
	// moved only into a staging directory it has claimed. An ownerless
	// directory at the staging path is then a replacement, not a claim a
	// crash cut short.
	ident := recordedIdentity(j, dir)
	return removeOwnedStaging(dir, id, j.Stores[dir] || j.Swapped[dir] || ident != nil, ident)
}

// recordedIdentity returns the identity j records for dir's staging copy, or
// nil when it records none (the copy was created but a crash came before its
// identity was persisted, so nothing was written into it).
func recordedIdentity(j *seal.MigrationJournal, dir string) *seal.DirIdentity {
	if ident, ok := j.StoreIdentity[dir]; ok {
		return &ident
	}
	return nil
}

// stagingIsolated names the path removeOwnedStaging moves the staging
// directory of identity id to before it deletes anything in it.
func stagingIsolated(dir, id string) string { return stagingRoot(dir, id) + ".removing" }

// stagingIsolateHook runs between the inspection of a staging directory and
// its isolation. It does nothing outside tests, which use it to replace the
// directory in that window.
var stagingIsolateHook = func(string) {}

// stagingPurgeHook runs after purgeIsolated has verified the isolated
// directory's owner file and before it removes the copy; tests use it to
// replace the directory at that point.
var stagingPurgeHook = func(string) {}

// removeOwnedStaging removes the staging directory of identity id for dir,
// durably, and only when it is provably this migration's. The directory is
// first renamed to stagingIsolated, a path only this removal uses, and its
// identity verified again THERE: an entry that replaced it after the
// inspection is moved back and nothing in it is deleted. A staging directory
// that is already absent has its parent synced, so a removal whose unlink
// succeeded but whose parent sync failed is durable before the caller
// retires its record. One that is not this migration's is left in place.
// claimed reports that the journal proves the claim finished (a completed
// copy, a recorded swap or a recorded copy identity): an ownerless
// directory is then a replacement, left in place, not a claim a crash cut
// short.
func removeOwnedStaging(dir, id string, claimed bool, copyIdent *seal.DirIdentity) error {
	root := stagingRoot(dir, id)
	isolated := stagingIsolated(dir, id)
	// A removal a crash cut short left its isolated directory: finish it.
	if err := purgeIsolated(isolated, root, id, claimed, copyIdent); err != nil {
		return err
	}
	state, err := inspectStagingAt(root, id)
	if err != nil {
		return err
	}
	if state == stagingClaimInterrupted && claimed {
		state = stagingForeign
	}
	switch state {
	case stagingAbsent:
		if err := fsync.Dir(filepath.Dir(root)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("sync the parent of removed staging directory %s: %w", root, err)
		}
		return nil
	case stagingForeign:
		return nil
	}
	stagingIsolateHook(root)
	if err := fsync.Rename(root, isolated); err != nil {
		return fmt.Errorf("isolate staging directory %s: %w", root, err)
	}
	return purgeIsolated(isolated, root, id, claimed, copyIdent)
}

// purgeIsolated removes the staging directory removeOwnedStaging isolated at
// isolated once its identity is verified there. The owner check and every
// removal resolve inside the one directory opened at isolated, so a
// directory renamed into that path after the check is never reached. The
// copy goes first and the owner file last, so a removal that fails part way keeps the identity that
// lets a retry remove the rest; the emptied directory is removed without
// recursion, so an entry that is not the migration's is never deleted. An
// isolated entry that is not this migration's is returned to root when root
// is free and refused with ErrMigrationForeignStaging.
func purgeIsolated(isolated, root, id string, claimed bool, copyIdent *seal.DirIdentity) error {
	r, fi, err := openStagingRoot(isolated)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	state := stagingForeign
	entries := 0
	if r != nil {
		defer func() { _ = r.Close() }()
		state, entries, err = inspectStagingIn(r, isolated, id)
		if err != nil {
			return err
		}
	}
	// Once the claim is known to have finished, the only ownerless
	// directory a removal leaves at the isolated name is an empty one (its
	// owner file removed before a crash): one holding an owner temp file is
	// a replacement.
	if state == stagingClaimInterrupted && claimed && entries > 0 {
		state = stagingForeign
	}
	switch state {
	case stagingForeign:
		if _, lerr := os.Lstat(root); errors.Is(lerr, fs.ErrNotExist) {
			if rerr := fsync.Rename(isolated, root); rerr != nil {
				return fmt.Errorf("%w: return %s to %s: %w", ErrMigrationForeignStaging, isolated, root, rerr)
			}
			return fmt.Errorf("%w: %s replaced the staging directory before its removal and is left in place", ErrMigrationForeignStaging, root)
		}
		return fmt.Errorf("%w: %s", ErrMigrationForeignStaging, isolated)
	case stagingOurs:
		// The owner check above and every removal below resolve inside the
		// one directory r holds: a directory renamed into the isolated
		// path after the check is never reached.
		stagingPurgeHook(isolated)
		if err := removeStagingCopy(r, isolated, copyIdent); err != nil {
			return err
		}
		if err := r.Remove(stagingOwnerFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove staging owner file in %s: %w", isolated, err)
		}
		if err := fsync.SyncRoot(r, isolated); err != nil {
			return fmt.Errorf("sync staging directory %s: %w", isolated, err)
		}
	case stagingClaimInterrupted:
		if err := r.Remove(stagingOwnerTemp); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove staging owner temp file in %s: %w", isolated, err)
		}
	}
	// Remove the emptied directory only while the isolated path still names
	// it; the removal of a directory, not a tree, can never take contents.
	if cur, lerr := os.Lstat(isolated); lerr == nil && !os.SameFile(fi, cur) {
		return fmt.Errorf("%w: %s replaced the staging directory during its removal and is left in place", ErrMigrationForeignStaging, isolated)
	}
	if err := removeEntry(isolated); err != nil {
		return fmt.Errorf("remove staging directory %s: %w", isolated, err)
	}
	if err := fsync.Dir(filepath.Dir(isolated)); err != nil {
		return fmt.Errorf("sync the parent of removed staging directory %s: %w", isolated, err)
	}
	return nil
}

// removeStagingCopy removes the copy directory (stagingStoreName) from the
// staging directory r holds (opened at isolated) only when it is the copy
// the journal records. With an identity recorded (copyIdent), the copy is
// opened inside r, checked to be that very directory, and emptied through
// that open handle, so a directory renamed into its place afterwards is
// never reached; the emptied copy is then removed without recursion. With no
// identity recorded, nothing was written into the copy, so it is removed
// only while empty. Anything else (not a directory, a different directory,
// or a nonempty one with no recorded identity) is a replacement: it is left
// in place and refused with ErrMigrationForeignStaging.
func removeStagingCopy(r *os.Root, isolated string, copyIdent *seal.DirIdentity) error {
	path := filepath.Join(isolated, stagingStoreName)
	fi, err := r.Lstat(stagingStoreName)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("inspect staging copy %s: %w", path, err)
	case !fi.IsDir():
		return fmt.Errorf("%w: %s is not the copy the migration created and is left in place", ErrMigrationForeignStaging, path)
	}
	if copyIdent == nil {
		if err := fsync.RemoveEntryIn(r, isolated, stagingStoreName); err != nil {
			return fmt.Errorf("%w: %s holds entries the migration never recorded writing and is left in place: %w", ErrMigrationForeignStaging, path, err)
		}
		return nil
	}
	c, err := r.OpenRoot(stagingStoreName)
	if err != nil {
		return fmt.Errorf("open staging copy %s: %w", path, err)
	}
	defer func() { _ = c.Close() }()
	d, err := c.Open(".")
	if err != nil {
		return fmt.Errorf("open staging copy %s: %w", path, err)
	}
	got, ierr := openDirIdentity(d, fi, path)
	var names []string
	if ierr == nil {
		var entries []fs.DirEntry
		entries, ierr = d.ReadDir(-1)
		for _, e := range entries {
			names = append(names, e.Name())
		}
	}
	_ = d.Close()
	if ierr != nil {
		return fmt.Errorf("%w: inspect staging copy %s: %w", ErrMigrationForeignStaging, path, ierr)
	}
	if got != *copyIdent {
		return fmt.Errorf("%w: %s is not the copy the migration created and is left in place", ErrMigrationForeignStaging, path)
	}
	for _, name := range names {
		if err := fsync.RemoveAllIn(c, path, name); err != nil {
			return fmt.Errorf("remove staging copy %s: %w", path, err)
		}
	}
	if err := fsync.RemoveEntryIn(r, isolated, stagingStoreName); err != nil {
		return fmt.Errorf("remove staging copy %s: %w", path, err)
	}
	return nil
}

// syncRoot makes the entries removed from the directory r holds durable.
// removeEntry removes one file or empty directory, never recursively; an
// entry already gone is no error.
func removeEntry(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// retireStaging drops dir's staging records from j.
func retireStaging(j *seal.MigrationJournal, dir string) {
	delete(j.Stores, dir)
	delete(j.Staging, dir)
	delete(j.StoreIdentity, dir)
	delete(j.LegacyMove, dir)
}

// removeRecordedStaging removes every staging copy j records (each store in
// j.Stores) and retires the record of each only after its removal is
// durable; a copy that cannot be removed keeps its record. It returns one
// error per such copy, naming its store directory.
func removeRecordedStaging(j *seal.MigrationJournal) []error {
	dirs := make([]string, 0, len(j.Stores))
	for dir := range j.Stores {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	var errs []error
	for _, dir := range dirs {
		if rerr := removeStaging(j, dir); rerr != nil {
			errs = append(errs, &MigrateStoreDirError{Dir: dir, Err: rerr})
			continue
		}
		retireStaging(j, dir)
	}
	return errs
}

// swapStaged swaps dir's staging copy recorded in j into place. A copy with
// a staging identity is swapped only when its staging directory is proven
// this migration's and the store in it (or, once swapped, the live
// directory) is the very directory j.StoreIdentity records; the swap is then
// recorded in j.Swapped and persisted
// before the emptied staging directory is removed, so a later pass accepts
// an absent or replaced staging directory as a completed swap only on that
// record. Without it, a staging directory that is absent, cut short or not
// this migration's is refused with ErrMigrationStagingUnverified and nothing
// is swapped: the caller keeps the journal and adopts no key. An older
// journal (not StagingOwned) without a staging identity for dir swaps the
// fixed <dir>.keyed; an ownership-aware one without it is refused.
func swapStaged(j *seal.MigrationJournal, dir string, persist func() error) error {
	id := j.Staging[dir]
	if id == "" {
		if j.StagingOwned {
			// A completed-copy record alone cannot identify a copy: the
			// fixed sibling of an ownership-aware journal is not its own.
			return fmt.Errorf("%w: the journal records the copy of %s without its staging identity", ErrMigrationStagingUnverified, dir)
		}
		return swapDir(dir)
	}
	root := stagingRoot(dir, id)
	want, ok := j.StoreIdentity[dir]
	if !ok {
		return fmt.Errorf("%w: the journal records no identity for the copy in %s", ErrMigrationStagingUnverified, root)
	}
	if j.Swapped[dir] {
		// A recorded swap names the verified copy, not whatever dir holds
		// now: accept it only while dir is still that copy.
		if err := verifyLive(dir, want); err != nil {
			return err
		}
		return removeOwnedStaging(dir, id, true, &want)
	}
	state, err := inspectStaging(dir, id)
	if err != nil {
		return err
	}
	if state != stagingOurs {
		// Absent, interrupted or replaced, with no record of a swap:
		// nothing proves the verified copy reached dir.
		return fmt.Errorf("%w: %s", ErrMigrationStagingUnverified, root)
	}
	if err := installCandidate(dir, root, want); err != nil {
		return err
	}
	// Swapped now, or before a crash cut the record short: either way
	// the live directory must be the verified copy itself, never a
	// replacement and never the source still in place.
	if err := verifyLive(dir, want); err != nil {
		return err
	}
	// The record claims the renames happened; it must not outlive them.
	// A recovered swap may follow a crash that left both renames in the
	// page cache only, so both parents are synced before it is recorded.
	if err := fsync.Dir(filepath.Dir(dir)); err != nil {
		return fmt.Errorf("sync the parent of %s: %w", dir, err)
	}
	if err := fsync.Dir(root); err != nil {
		return fmt.Errorf("sync staging %s: %w", root, err)
	}
	if j.Swapped == nil {
		j.Swapped = map[string]bool{}
	}
	j.Swapped[dir] = true
	if err := persist(); err != nil {
		return fmt.Errorf("record the swap of %s: %w", dir, err)
	}
	return removeOwnedStaging(dir, id, true, &want)
}

// swapCandidateSuffix names the private sibling a verified copy is moved to
// before the live store is touched: the copy is checked again there, so a
// replacement of the staging store after its first check is caught while
// the live store is still in place.
const swapCandidateSuffix = ".candidate"

// swapCheckedHook runs after the staging store passed its identity check
// and before it is isolated. Tests use it to replace the store there.
var swapCheckedHook = func(string) {}

// candidateCheckedHook runs after the swap candidate passed its identity
// check and before it is renamed into the live directory. Tests use it to
// remove or replace the candidate there.
var candidateCheckedHook = func(string) {}

// installCandidate moves the verified copy in root into dir. The copy is
// first renamed to a private candidate path and verified there; only a
// candidate that is the verified copy displaces the live store. A crash
// after isolation leaves the candidate, which the next attempt verifies
// and installs; with neither store nor candidate present the swap already
// happened and the caller checks dir.
func installCandidate(dir, root string, want seal.DirIdentity) error {
	store := filepath.Join(root, stagingStoreName)
	candidate := root + swapCandidateSuffix
	got, serr := pathIdentity(store)
	switch {
	case serr == nil:
		if got != want {
			return fmt.Errorf("%w: %s is not the copy the migration verified", ErrMigrationStagingUnverified, store)
		}
		swapCheckedHook(store)
		if _, cerr := os.Lstat(candidate); !errors.Is(cerr, fs.ErrNotExist) {
			return fmt.Errorf("%w: %s is occupied", ErrMigrationForeignStaging, candidate)
		}
		if err := fsync.Rename(store, candidate); err != nil {
			return fmt.Errorf("isolate staging copy %s: %w", store, err)
		}
	case !errors.Is(serr, fs.ErrNotExist):
		return fmt.Errorf("%w: inspect staging copy %s: %w", ErrMigrationStagingUnverified, store, serr)
	}
	got, cerr := pathIdentity(candidate)
	switch {
	case errors.Is(cerr, fs.ErrNotExist):
		return nil
	case cerr != nil:
		return fmt.Errorf("%w: inspect swap candidate %s: %w", ErrMigrationStagingUnverified, candidate, cerr)
	case got != want:
		return fmt.Errorf("%w: %s is not the copy the migration verified", ErrMigrationStagingUnverified, candidate)
	}
	candidateCheckedHook(candidate)
	installed, err := swapInto(dir, candidate)
	if err != nil {
		return err
	}
	if !installed {
		// The candidate vanished after its check and nothing was renamed
		// into dir: whatever dir holds (the source still in place) is not
		// this call's to move. The caller's check of dir refuses the swap.
		return nil
	}
	if lerr := verifyLive(dir, want); lerr != nil {
		// Replaced between the candidate check and its rename: put the
		// occupant this call installed back where it came from and
		// restore the live store.
		if err := fsync.Rename(dir, candidate); err != nil {
			return errors.Join(lerr, fmt.Errorf("move the replacement out of %s: %w", dir, err))
		}
		if err := fsync.Rename(dir+backupSuffix, dir); err != nil {
			return errors.Join(lerr, fmt.Errorf("restore %s: %w", dir, err))
		}
		return lerr
	}
	return nil
}

// verifyLive reports whether dir is the verified copy want.
func verifyLive(dir string, want seal.DirIdentity) error {
	live, err := pathIdentity(dir)
	if err != nil {
		return fmt.Errorf("%w: inspect %s: %w", ErrMigrationStagingUnverified, dir, err)
	}
	if live != want {
		return fmt.Errorf("%w: %s does not hold the copy the migration verified", ErrMigrationStagingUnverified, dir)
	}
	return nil
}

// errDirIdentityUnsupported is returned where the platform reports no
// device and inode for a directory.
var errDirIdentityUnsupported = errors.New("the platform reports no directory identity")

// errNotDirectory is returned by pathIdentity for a path that holds
// something other than a directory: an inspection that succeeded and found
// no directory at all there.
var errNotDirectory = errors.New("not a directory")

// pathIdentity returns the identity of the directory at path, without
// following a symbolic link. An absent path returns an error wrapping
// fs.ErrNotExist; anything other than a directory, or a directory replaced
// between its inspection and its opening, is refused.
func pathIdentity(path string) (seal.DirIdentity, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return seal.DirIdentity{}, err
	}
	if !fi.IsDir() {
		return seal.DirIdentity{}, fmt.Errorf("%s is %w", path, errNotDirectory)
	}
	f, err := os.Open(path)
	if err != nil {
		return seal.DirIdentity{}, fmt.Errorf("open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	return openDirIdentity(f, fi, path)
}

// openDirIdentity returns the identity of the directory f holds, which must
// be the one fi (its Lstat at path) describes.
func openDirIdentity(f *os.File, fi fs.FileInfo, path string) (seal.DirIdentity, error) {
	ofi, err := f.Stat()
	if err != nil {
		return seal.DirIdentity{}, fmt.Errorf("inspect %s: %w", path, err)
	}
	if !ofi.IsDir() || !os.SameFile(fi, ofi) {
		return seal.DirIdentity{}, fmt.Errorf("%s was replaced while its identity was read", path)
	}
	ident, err := handleIdentity(f)
	if err != nil {
		return seal.DirIdentity{}, fmt.Errorf("identify %s: %w", path, err)
	}
	return ident, nil
}

// recordStoreIdentity records in j the identity of the staging copy
// directory now at stagingDir(j, dir).
func recordStoreIdentity(j *seal.MigrationJournal, dir string) error {
	store := stagingDir(j, dir)
	ident, err := pathIdentity(store)
	if err != nil {
		return fmt.Errorf("record the identity of staging copy %s: %w", store, err)
	}
	if j.StoreIdentity == nil {
		j.StoreIdentity = map[string]seal.DirIdentity{}
	}
	j.StoreIdentity[dir] = ident
	return nil
}

// requireStoreIdentity refuses unless stagingDir(j, dir) is still the copy
// directory j records.
func requireStoreIdentity(j *seal.MigrationJournal, dir string) error {
	store := stagingDir(j, dir)
	want, ok := j.StoreIdentity[dir]
	if !ok {
		return fmt.Errorf("%w: the journal records no identity for %s", ErrMigrationStagingUnverified, store)
	}
	got, err := pathIdentity(store)
	if err != nil {
		return fmt.Errorf("%w: inspect %s: %w", ErrMigrationStagingUnverified, store, err)
	}
	if got != want {
		return fmt.Errorf("%w: %s is not the copy the migration created", ErrMigrationStagingUnverified, store)
	}
	return nil
}

// rollback durably removes the staging copies this migration recorded as its
// own in the journal (a store present in j.Stores, verified by its staging
// identity) and marks the journal failed. A directory the journal does not
// record, or whose owner file does not name the recorded identity, is never
// touched. Each record is retired only after its copy's removal is durable,
// so the failed journal claims only the copies still on disk, and the next
// Run removes those before it begins (removeOutstandingStaging). Every copy
// is attempted; the removal errors (and a failure to persist the failed
// journal) are returned joined, each removal naming its store directory.
func (m *NodeStoreMigration) rollback(ctx context.Context, j *MigrationJournalRef) error {
	errs := removeRecordedStaging(j)
	if len(m.Records) > 0 && m.Source != nil {
		_ = m.Source.RollbackStagedRecords(ctx, m.Records)
	}
	j.Phase = seal.PhaseFailed
	if cerr := m.journalStore().CheckpointMigration(ctx, j); cerr != nil {
		errs = append(errs, fmt.Errorf("checkpoint the failed journal: %w", cerr))
	}
	return errors.Join(errs...)
}

// removeOutstandingStaging removes the staging copies a failed attempt's
// journal still records (seal.MigrationJournal.StagingOutstanding), retiring
// each record once its removal is durable, and persists what remains. A copy
// still on disk returns seal.ErrMigrationStagingOutstanding joined with its
// removal error, with the journal and its record kept.
func (m *NodeStoreMigration) removeOutstandingStaging(ctx context.Context) error {
	prior, err := m.journalStore().LoadMigrationJournal(ctx)
	if err != nil {
		return fmt.Errorf("load the prior migration journal: %w", err)
	}
	if !prior.StagingOutstanding() {
		return nil
	}
	errs := removeRecordedStaging(prior)
	if cerr := m.journalStore().CheckpointMigration(ctx, prior); cerr != nil {
		errs = append(errs, fmt.Errorf("checkpoint the failed journal: %w", cerr))
	}
	if len(errs) > 0 {
		return fmt.Errorf("%w: %w", seal.ErrMigrationStagingOutstanding, errors.Join(errs...))
	}
	return nil
}

// MigrationJournalRef is a local alias so the rollback signature reads clearly;
// the journal type itself is owned by pkg/seal.
type MigrationJournalRef = seal.MigrationJournal

// ErrMigrationStagingRootUnreadable reports that a committed migration's
// keyed staging root key (or its Shamir wrapped key) could not be read on
// roll-forward. RecoverInterruptedMigration returns it before touching any
// directory, record, staging key or the journal, so a later boot retries.
var ErrMigrationStagingRootUnreadable = errors.New("qrdb/database: migration staging root key unreadable; roll-forward refused, nothing changed")

// ErrMigrationRecordsPending reports a migration past its commit point whose
// staged barrier records (the seal store's secrets) are not all copied over
// their live keys and deleted: the canonical root key is already the keyed
// one, so a live record not yet replaced is unreadable, and a staged copy not
// yet deleted would overwrite a newer write at the next roll-forward. The
// journal is kept; the data plane must not serve until FinishCommittedMigration
// or the boot's RecoverInterruptedMigration completes the commit.
var ErrMigrationRecordsPending = errors.New("qrdb/database: committed migration's re-encrypted records not yet committed; the node must not serve until recovery completes them")

// ErrMigrationRetirePending reports a migration whose staged records are
// proven committed (copied over their live keys and the staged copies
// deleted) but whose plaintext retirement or journal completion failed. The
// data plane may serve on the adopted root; the kept journal makes the next
// boot retry the retirement. It is the only Run or FinishCommittedMigration
// failure after the commit point that permits serving.
var ErrMigrationRetirePending = errors.New("qrdb/database: committed migration's records are committed; plaintext retirement or journal completion is not finished and the next boot retries it")

// FinishCommittedMigration completes, over b's own backend, a migration that
// passed its commit point but returned before its journal was finished (Run's
// staged-record commit or plaintext retirement failed). It copies every
// staged record over its live key and deletes the staged copy, runs retire
// (when set), and only then marks the journal complete and removes it. A
// failure to read the journal or to commit the records is
// ErrMigrationRecordsPending (the commit is not proven, so the caller must
// not serve), with the journal kept for the next attempt or the boot's
// RecoverInterruptedMigration. A failure after the records are committed
// (retire, or the journal's completion) is ErrMigrationRetirePending. No
// journal, or one before the commit point, is left untouched.
func FinishCommittedMigration(ctx context.Context, b *seal.StorageBarrier, retire func(context.Context) error) error {
	j, err := b.LoadMigrationJournal(ctx)
	if err != nil {
		// The journal cannot be read, so nothing proves the staged records
		// were committed: fail closed.
		return fmt.Errorf("%w: load the migration journal: %w", ErrMigrationRecordsPending, err)
	}
	if j == nil || !j.Committed() {
		return nil
	}
	if len(j.StagedRecords) > 0 {
		if cerr := b.CommitStagedRecords(ctx, j.StagedRecords); cerr != nil {
			return fmt.Errorf("%w: %w", ErrMigrationRecordsPending, cerr)
		}
	}
	if retire != nil {
		if rerr := retire(ctx); rerr != nil {
			return fmt.Errorf("%w: retire the replaced records' plaintext history: %w", ErrMigrationRetirePending, rerr)
		}
	}
	if derr := discardStoreBackups(j.StoreDirs); derr != nil {
		return fmt.Errorf("%w: %w", ErrMigrationRetirePending, derr)
	}
	j.Phase = seal.PhaseComplete
	if err := b.CheckpointMigration(ctx, j); err != nil {
		return fmt.Errorf("%w: checkpoint the completed journal: %w", ErrMigrationRetirePending, err)
	}
	if err := b.FinishMigration(ctx); err != nil {
		return fmt.Errorf("%w: finish the migration journal: %w", ErrMigrationRetirePending, err)
	}
	return nil
}

// RecoverInterruptedMigration reconciles a migration that was interrupted by a
// crash, using the persisted journal, BEFORE the data stores are opened. It is
// idempotent and credential-free (it only moves directories, staged snapshot
// files, and the sealed root-key blob, never deriving keys), so it is safe to
// run on every boot.
//
// The directory set it reconciles is the union of storeDirs and the journal's
// own StoreDirs record. Callers that know the layout (the system barrier boot
// path) pass their dirs explicitly; callers that do not (the scope-agnostic
// tenant-barrier hook) pass nil and rely entirely on the journal.
//
//   - No journal: nothing to do.
//   - Committed (PhaseCommitting/Complete): ROLL FORWARD — finish any pending
//     directory swaps, commit any staged snapshot data files, and ensure the
//     canonical root key is the keyed one (adopting the staging blob if the
//     crash struck between the swaps and the root-key update). This rescues
//     the dangerous mid-commit window where the data dirs are keyed but the
//     root key is still "none" (which would otherwise wedge the node). When
//     the canonical key is still "none", the staging root key is read before
//     anything is swapped, copied, deleted or cleared: a failed or empty read
//     returns ErrMigrationStagingRootUnreadable and leaves the journal and
//     staging intact, because committing the staged records without a key
//     to adopt would leave every record unreadable. A Shamir target's
//     staged wrapped root key is adopted before the envelope, in
//     seal.AdoptMigratedRootKey's order. When the staging envelope's
//     strategy or the journal's TargetStrategy names Shamir, the staged
//     wrapped key must read back nonempty: a missing (not-found or nil)
//     or empty one returns ErrMigrationStagingRootUnreadable with nothing
//     touched, because a Shamir envelope without its wrapped key cannot
//     recover the root key. For any other target a missing or empty
//     wrapped key means there is nothing to adopt.
//   - Not committed (pending/copying/verifying/failed): ROLL BACK — discard the
//     staging copies and staged snapshots. A journal that records staging
//     ownership removes only the copies its Stores records, each verified by
//     its staging identity, and restores no backup (its migration moves no
//     original aside before the commit point); an older journal removes every
//     store directory's <dir>.keyed and restores any pre-migration backups.
//     A copy that cannot be removed keeps the journal, failed and recording
//     exactly the copies still on disk, for the next boot or Run to retry.
//
// In both terminal cases the journal and transient artifacts are removed.
func RecoverInterruptedMigration(ctx context.Context, backend seal.StorageBackend, canonicalRootKeyPath string, storeDirs []string) error {
	j, err := seal.LoadMigrationJournalFrom(ctx, backend, canonicalRootKeyPath)
	if err != nil {
		return err
	}
	if j == nil {
		return nil
	}
	dirs := unionDirs(storeDirs, j.StoreDirs)

	if j.Committed() {
		// Read the keyed staging root key (and, for a Shamir target, its
		// unseal-domain wrapped key) BEFORE anything is swapped, copied or
		// deleted: once the staged records overwrite the live ones, the
		// staging key is the only key that reads them, so an unreadable one
		// must stop the roll-forward with the journal and staging intact.
		var stagingRoot, stagingWrapped []byte
		adopt := false
		if persisted := persistedStrategy(ctx, backend, canonicalRootKeyPath); migrationSourceStrategy(persisted, j) && j.StagingRootKeyPath != "" {
			blob, gerr := backend.Get(ctx, j.StagingRootKeyPath)
			if gerr != nil {
				return fmt.Errorf("%w: %s: %w", ErrMigrationStagingRootUnreadable, j.StagingRootKeyPath, gerr)
			}
			if len(blob) == 0 {
				return fmt.Errorf("%w: %s: empty", ErrMigrationStagingRootUnreadable, j.StagingRootKeyPath)
			}
			stagingRoot = blob
			adopt = true
			wrappedPath := seal.WrappedRootKeyPath(j.StagingRootKeyPath)
			// A Shamir target (named by the staging envelope or the
			// journal) cannot be recovered without its wrapped key: a
			// missing or empty one refuses the roll-forward untouched.
			shamir := strategyOf(blob) == seal.StrategyShamir || j.TargetStrategy == seal.StrategyShamir
			wblob, werr := backend.Get(ctx, wrappedPath)
			switch {
			case werr == nil && len(wblob) > 0:
				stagingWrapped = wblob
			case werr == nil, errors.Is(werr, seal.ErrSecretNotFound):
				if shamir {
					return fmt.Errorf("%w: %s: missing or empty wrapped key for a Shamir target", ErrMigrationStagingRootUnreadable, wrappedPath)
				}
				// Not a Shamir target: no wrapped key to adopt.
			default:
				return fmt.Errorf("%w: %s: %w", ErrMigrationStagingRootUnreadable, wrappedPath, werr)
			}
		}
		// Roll forward: ensure every store dir holds its keyed copy. A
		// journal that records staging ownership swaps only the stores it
		// recorded as copied: a keyed sibling of any other directory (one the
		// caller names but the migration never staged) is not this
		// migration's, and is neither swapped into place nor has its backup
		// removed.
		swapped, cerr := committedDirs(j, dirs)
		if cerr != nil {
			return cerr
		}
		for _, dir := range swapped {
			if serr := swapStaged(j, dir, func() error { return writeRecoveryJournal(ctx, backend, canonicalRootKeyPath, j) }); serr != nil {
				return &MigrateStoreDirError{Dir: dir, Err: serr}
			}
		}
		// Commit any staged snapshot data files the crash left beside their
		// originals (idempotent: an already-committed sibling is skipped).
		if cerr := CommitStagedSnapshots(j.StagedSnapshots); cerr != nil {
			return cerr
		}
		// Copy the staged barrier records over their live keys, BEFORE the
		// keyed root key below makes the live ones the only readable copies.
		if cerr := seal.CommitStagedRecordsFrom(ctx, backend, j.StagedRecords); cerr != nil {
			return cerr
		}
		// Ensure the canonical root key is the keyed one. If the crash struck
		// before the root-key update, the staging blobs still hold it: adopt
		// the wrapped key first, then the envelope (AdoptMigratedRootKey's
		// order), so a canonical Shamir envelope never lacks its wrapped key.
		if adopt {
			// The bootstrap record names the key this replaces. It goes
			// first, so no crash leaves it beside the staged key, which the
			// next unseal would then refuse; that unseal writes a new one.
			if ferr := homecoord.ForgetBootstrapRecord(ctx, backend, canonicalRootKeyPath); ferr != nil {
				return ferr
			}
			if stagingWrapped != nil {
				if perr := backend.Put(ctx, seal.WrappedRootKeyPath(canonicalRootKeyPath), stagingWrapped); perr != nil {
					return perr
				}
			}
			if perr := backend.Put(ctx, canonicalRootKeyPath, stagingRoot); perr != nil {
				return perr
			}
		}
		// Cleanup: drop backups + staging blobs + journal. The backups go
		// durably before the journal does: one a power loss brings back
		// after the journal is gone is a copy under the retired key that no
		// recovery would ever remove.
		for _, dir := range swapped {
			// A backup is dropped only once the live store is in place: a
			// swap skipped for a staging copy that is not this migration's
			// keeps it.
			if _, serr := os.Lstat(dir); serr == nil {
				if derr := DiscardStoreBackup(dir); derr != nil {
					return derr
				}
			}
		}
		if j.StagingRootKeyPath != "" {
			_ = backend.Delete(ctx, seal.WrappedRootKeyPath(j.StagingRootKeyPath))
			_ = backend.Delete(ctx, j.StagingRootKeyPath)
		}
		return seal.ClearMigrationJournalFrom(ctx, backend, canonicalRootKeyPath)
	}

	// Roll back: discard keyed staging copies + staged snapshots, restore any
	// swapped originals.
	RollbackStagedSnapshots(j.StagedSnapshots)
	if rerr := seal.RollbackStagedRecordsFrom(ctx, backend, j.StagedRecords); rerr != nil {
		return rerr
	}
	var removeErrs []error
	if j.StagingOwned {
		// Run checkpoints PhaseCommitting before its first backup rename, so
		// a journal that records staging ownership and is not committed
		// moved no original aside: a <dir>.premigrate beside a store is not
		// this migration's, and the live store is never replaced by it. Only
		// the staging copies the journal records, verified by their staging
		// identity, are removed.
		removeErrs = removeRecordedStaging(j)
	} else {
		// An older journal format: its migration cleared any pre-existing
		// sibling itself, so every store directory's <dir>.keyed is its
		// own once its copy phase began, and a swap may have begun.
		// A journal still at PhasePending (BeginMigration's first write, which
		// a crash can leave before Run records staging ownership) created no
		// staging copy and moved no original aside: neither its siblings nor
		// any <dir>.premigrate are its own, and the live stores are kept.
		outstanding := map[string]*seal.DirIdentity{}
		for _, dir := range dirs {
			if j.Phase == seal.PhasePending {
				break
			}
			if rerr := removeLegacyStaging(dir, outstanding); rerr != nil {
				removeErrs = append(removeErrs, &MigrateStoreDirError{Dir: dir, Err: rerr})
			}
			if _, berr := os.Stat(dir + backupSuffix); berr == nil {
				// A backup exists (a swap began): restore it over any partial
				// dir. Each step is durable and its error stops the recovery
				// with the older-format journal kept as it is, so the next
				// boot restores again: a cleared journal over a restore whose
				// directory entry was lost leaves the node with neither the
				// original nor the backup, and a journal converted to staging
				// ownership would never restore a <dir>.premigrate.
				if rerr := os.RemoveAll(dir); rerr != nil {
					return errors.Join(append(removeErrs, &MigrateStoreDirError{Dir: dir, Err: rerr})...)
				}
				if rerr := fsync.Rename(dir+backupSuffix, dir); rerr != nil {
					return errors.Join(append(removeErrs, &MigrateStoreDirError{Dir: dir, Err: rerr})...)
				}
			}
		}
		if len(outstanding) > 0 || len(removeErrs) > 0 {
			// Convert to an ownership-aware journal whenever a removal
			// failed, even with no tree of this migration's left to move:
			// a sibling found to be a different directory is excluded only
			// by being absent from the converted record, so a later boot
			// never scans the fixed <dir>.keyed paths again and removes it.
			removeErrs = append(removeErrs, adoptLegacyOutstanding(ctx, backend, canonicalRootKeyPath, j, outstanding)...)
		}
	}
	if len(removeErrs) > 0 {
		// Keep the journal, failed and with the records of the copies still
		// on disk, so the next boot (or the next Run) retries their removal;
		// the staging root key it names is removed by that retry.
		j.Phase = seal.PhaseFailed
		if werr := writeRecoveryJournal(ctx, backend, canonicalRootKeyPath, j); werr != nil {
			removeErrs = append(removeErrs, fmt.Errorf("keep the migration journal for retry: %w", werr))
		}
		return errors.Join(removeErrs...)
	}
	if j.StagingRootKeyPath != "" {
		_ = backend.Delete(ctx, j.StagingRootKeyPath)
	}
	return seal.ClearMigrationJournalFrom(ctx, backend, canonicalRootKeyPath)
}

// migrationJournalKeySuffix is the suffix of the migration journal's key
// beside the canonical root key. It matches pkg/seal's journal key, which
// LoadMigrationJournalFrom and ClearMigrationJournalFrom read and remove.
const migrationJournalKeySuffix = ".migration"

// writeRecoveryJournal persists j over the migration journal recovery read
// from backend, so a rollback that could not finish keeps its outstanding
// ownership records for the next boot.
func writeRecoveryJournal(ctx context.Context, backend seal.StorageBackend, canonicalRootKeyPath string, j *seal.MigrationJournal) error {
	j.UpdatedAt = time.Now().UTC()
	blob, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return backend.Put(ctx, canonicalRootKeyPath+migrationJournalKeySuffix, blob)
}

// adoptLegacyOutstanding converts an older-format journal whose roll-back
// could not remove every fixed <dir>.keyed sibling into an ownership-aware
// retry that records each outstanding store under a fresh staging identity.
// The journal is persisted first; then each sibling still on disk (this pass
// has just proven it the migration's own) is moved into a staging directory
// claimed under that identity, so the retry removes it only after verifying
// the identity and never touches a directory later placed at the fixed
// sibling path. A store whose sibling is already gone (its removal failed
// only at the parent sync) keeps a record of the tree's identity whose
// staging directory is absent: the retry moves that tree should a crash
// restore it to the path, and otherwise syncs that parent before it retires
// the record. The errors
// returned name each store whose sibling could not be moved; that sibling is
// left in place, not removed.
func adoptLegacyOutstanding(ctx context.Context, backend seal.StorageBackend, canonicalRootKeyPath string, j *seal.MigrationJournal, outstanding map[string]*seal.DirIdentity) []error {
	var errs []error
	dirs := make([]string, 0, len(outstanding))
	for dir := range outstanding {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	j.StagingOwned = true
	j.Stores = make(map[string]bool, len(dirs))
	j.Staging = make(map[string]string, len(dirs))
	j.StoreIdentity = make(map[string]seal.DirIdentity, len(dirs))
	j.LegacyMove = make(map[string]bool, len(dirs))
	for _, dir := range dirs {
		id, err := newStagingID()
		if err != nil {
			errs = append(errs, &MigrateStoreDirError{Dir: dir, Err: err})
			continue
		}
		j.Stores[dir] = false
		j.Staging[dir] = id
		// The record names the sibling's original location (LegacyMove)
		// and, when known, the tree itself (StoreIdentity) until the move
		// is durable, so a crash or failure mid-move, or a removal a crash
		// undid, leaves recovery the copy to find.
		j.LegacyMove[dir] = true
		if ident := outstanding[dir]; ident != nil {
			j.StoreIdentity[dir] = *ident
		}
	}
	j.Phase = seal.PhaseFailed
	if err := writeRecoveryJournal(ctx, backend, canonicalRootKeyPath, j); err != nil {
		return append(errs, fmt.Errorf("record the outstanding staging copies: %w", err))
	}
	moved := false
	for _, dir := range dirs {
		if !j.LegacyMove[dir] {
			continue
		}
		if err := moveLegacyStaging(j, dir); err != nil {
			errs = append(errs, &MigrateStoreDirError{Dir: dir, Err: err})
			continue
		}
		delete(j.LegacyMove, dir)
		moved = true
	}
	if moved {
		if err := writeRecoveryJournal(ctx, backend, canonicalRootKeyPath, j); err != nil {
			errs = append(errs, fmt.Errorf("record the moved staging copies: %w", err))
		}
	}
	return errs
}

// removeLegacyStaging removes an older journal's <dir>.keyed sibling. When
// the removal fails, every outcome that may leave this migration's tree on
// disk is recorded in outstanding under the identity the tree had before the
// removal began (nil when it could not be read): a tree that survived; a tree
// already unlinked whose parent's sync alone failed, which a crash before
// that sync can bring back at the path; and a path that can no longer be
// inspected. A different directory that has since appeared at the path is
// not this migration's and is left untouched, unrecorded.
func removeLegacyStaging(dir string, outstanding map[string]*seal.DirIdentity) error {
	keyedDir := dir + keyedSuffix
	before, berr := pathIdentity(keyedDir)
	var known *seal.DirIdentity
	if berr == nil {
		known = &before
	}
	rerr := removeTreeAt(keyedDir)
	if rerr == nil {
		return nil
	}
	after, aerr := pathIdentity(keyedDir)
	switch {
	case errors.Is(aerr, fs.ErrNotExist):
		// Unlinked, but not durably: the record keeps the tree's identity
		// so the retry moves a tree a crash restored to the path (and only
		// that tree), and otherwise syncs the parent.
		outstanding[dir] = known
		return fmt.Errorf("remove staging copy %s: %w", keyedDir, rerr)
	case errors.Is(aerr, errNotDirectory):
		// Inspected: no directory, so no tree of this migration's, is at
		// the path; what is there is not this migration's and is left.
		return fmt.Errorf("remove staging copy %s: %w; inspect what remains: %w", keyedDir, rerr, aerr)
	case aerr != nil:
		// What remains cannot be inspected: the tree may survive, so the
		// record is kept for the retry to establish it.
		outstanding[dir] = known
		return fmt.Errorf("remove staging copy %s: %w; inspect what remains: %w", keyedDir, rerr, aerr)
	case berr != nil || after != before:
		return fmt.Errorf("remove staging copy %s: %w; %w: a different directory now at the path is left in place", keyedDir, rerr, ErrMigrationForeignStaging)
	}
	outstanding[dir] = &before
	return fmt.Errorf("remove staging copy %s: %w", keyedDir, rerr)
}

// removeTreeAt removes the tree at path through a descriptor-relative,
// no-follow traversal of its parent (fsync.RemoveAllIn) and syncs the
// parent, so a directory component replaced by a symbolic link during the
// removal is never followed into an unrelated tree. An absent parent or
// path is no error.
func removeTreeAt(path string) error {
	parent := filepath.Dir(path)
	r, err := os.OpenRoot(parent)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open %s: %w", parent, err)
	}
	defer func() { _ = r.Close() }()
	if err := fsync.RemoveAllIn(r, parent, filepath.Base(path)); err != nil {
		return err
	}
	// The parent's sync through its path as well: Dir is the sync every
	// other durable step of the migration takes, and the one recovery's
	// retry repeats when it finds the tree already gone.
	return fsync.Dir(parent)
}

// moveLegacyStaging moves a converted legacy record's <dir>.keyed copy into
// the staging directory its identity names, claiming that directory first.
// The tree is moved only while it is the one the journal recorded: a copy
// found already at its destination ends the move, leaving whatever has since
// appeared at <dir>.keyed. Otherwise a different directory at <dir>.keyed is
// refused and left, and so is any directory there when the journal records
// no identity to compare it with.
// An absent sibling means the move (or the removal) already happened.
func moveLegacyStaging(j *seal.MigrationJournal, dir string) error {
	id := j.Staging[dir]
	keyedDir := dir + keyedSuffix
	root := stagingRoot(dir, id)
	store := filepath.Join(root, stagingStoreName)
	want, ok := j.StoreIdentity[dir]
	if ok {
		// The recorded copy already at its destination: the move completed
		// before a crash cut its record short. Make it durable; whatever
		// now occupies <dir>.keyed is not the copy and is left in place.
		if at, err := pathIdentity(store); err == nil && at == want {
			return syncLegacyMove(keyedDir, root)
		}
	}
	got, err := pathIdentity(keyedDir)
	switch {
	case !ok && errors.Is(err, fs.ErrNotExist):
		// No identity, and nothing at the sibling: only the parent's sync
		// of an earlier removal can be pending.
		if err := fsync.Dir(filepath.Dir(keyedDir)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("sync the parent of removed staging copy %s: %w", keyedDir, err)
		}
		return nil
	case !ok:
		return fmt.Errorf("%w: the journal records no identity for %s, so whether it is the migration's copy cannot be established; left in place", ErrMigrationStagingUnverified, keyedDir)
	case errors.Is(err, fs.ErrNotExist):
		// Moved (or removed) before: make the move durable.
		return syncLegacyMove(keyedDir, root)
	case err != nil:
		return fmt.Errorf("inspect staging copy %s: %w", keyedDir, err)
	case got != want:
		return fmt.Errorf("%w: %s is not the copy the migration recorded", ErrMigrationForeignStaging, keyedDir)
	}
	state, err := inspectStaging(dir, id)
	if err != nil {
		return err
	}
	switch state {
	case stagingClaimInterrupted:
		if err := removeOwnedStaging(dir, id, false, nil); err != nil {
			return err
		}
		fallthrough
	case stagingAbsent:
		if err := claimStagingRoot(dir, id); err != nil {
			return err
		}
	case stagingForeign:
		return fmt.Errorf("%w: %s", ErrMigrationForeignStaging, root)
	}
	if _, err := os.Lstat(store); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: %s already holds an entry", ErrMigrationForeignStaging, store)
	}
	if err := fsync.Rename(keyedDir, store); err != nil {
		return fmt.Errorf("move staging copy %s under its staging identity: %w", keyedDir, err)
	}
	// A directory renamed into <dir>.keyed between the check and the move
	// is returned to where it was found.
	if moved, err := pathIdentity(store); err != nil || moved != want {
		if rerr := fsync.Rename(store, keyedDir); rerr != nil {
			return fmt.Errorf("%w: %s replaced the recorded copy and could not be returned: %w", ErrMigrationForeignStaging, keyedDir, rerr)
		}
		return fmt.Errorf("%w: %s replaced the recorded copy and is left in place", ErrMigrationForeignStaging, keyedDir)
	}
	return nil
}

// syncLegacyMove makes a completed move of the legacy copy at keyedDir into
// the staging directory root durable: it syncs both parents of the rename.
func syncLegacyMove(keyedDir, root string) error {
	if err := fsync.Dir(filepath.Dir(keyedDir)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("sync the parent of moved staging copy %s: %w", keyedDir, err)
	}
	if err := fsync.Dir(root); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("sync staging directory %s: %w", root, err)
	}
	return nil
}

// committedDirs returns the directories a committed journal's roll-forward
// swaps: every one of dirs for an older journal format, and only those whose
// copy the journal records as complete for a journal that records staging
// ownership. A caller-supplied directory the journal never staged is
// ignored, but one the journal lists in StoreDirs without a completed copy
// refuses the roll-forward with ErrMigrationStagingUnverified before
// anything is swapped, adopted or cleared.
func committedDirs(j *seal.MigrationJournal, dirs []string) ([]string, error) {
	if !j.StagingOwned {
		return dirs, nil
	}
	// Every store the migration journaled must have its completed copy
	// recorded: a committed journal that lists one without it cannot show
	// that store was swapped, and that live store may still hold source
	// data the adopted key cannot read.
	for _, dir := range j.StoreDirs {
		if dir != "" && !j.Stores[dir] {
			return nil, &MigrateStoreDirError{Dir: dir, Err: fmt.Errorf("%w: the committed journal records no completed copy of %s", ErrMigrationStagingUnverified, dir)}
		}
	}
	out := make([]string, 0, len(j.Stores))
	for _, dir := range dirs {
		if j.Stores[dir] {
			out = append(out, dir)
		}
	}
	return out, nil
}

// migrationSourceStrategy reports whether a canonical root key persisted
// under strategy is still journal j's source -- none, no key at all, the
// journal's recorded source or a system-barrier wrapped key -- so a
// committed roll-forward must adopt the staging root key over it. A key
// under the journal's target strategy is already adopted.
func migrationSourceStrategy(strategy seal.StrategyID, j *seal.MigrationJournal) bool {
	switch strategy {
	case "", seal.StrategyNone:
		return true
	case j.TargetStrategy:
		return false
	default:
		return strategy == j.SourceStrategy || strategy == seal.StrategySystemBarrier
	}
}

// unionDirs merges the caller-supplied and journal-recorded store directory
// sets, preserving order and dropping duplicates and empty entries.
func unionDirs(a, b []string) []string {
	out := make([]string, 0, len(a)+len(b))
	seen := make(map[string]struct{}, len(a)+len(b))
	for _, dir := range append(append([]string(nil), a...), b...) {
		if dir == "" {
			continue
		}
		if _, dup := seen[dir]; dup {
			continue
		}
		seen[dir] = struct{}{}
		out = append(out, dir)
	}
	return out
}

// persistedStrategy reads the sealing strategy from a persisted sealed root-key
// blob, or "" when absent/undecodable.
func persistedStrategy(ctx context.Context, backend seal.StorageBackend, rootKeyPath string) seal.StrategyID {
	blob, err := backend.Get(ctx, rootKeyPath)
	if err != nil {
		return ""
	}
	return strategyOf(blob)
}

// strategyOf decodes the "strategy" field of a sealed root-key envelope
// blob. An empty or undecodable blob yields "".
func strategyOf(blob []byte) seal.StrategyID {
	if len(blob) == 0 {
		return ""
	}
	var sealed struct {
		Strategy seal.StrategyID `json:"strategy"`
	}
	if json.Unmarshal(blob, &sealed) != nil {
		return ""
	}
	return sealed.Strategy
}
