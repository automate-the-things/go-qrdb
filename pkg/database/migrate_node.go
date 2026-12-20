// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package database

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"time"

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
// persisted root key is the keyed one. On failure before the commit point the
// staging copies it created are removed and the originals are untouched; a
// store whose keyed sibling (<dir>.keyed) already exists is refused with
// ErrMigrationForeignStaging and that sibling is left in place. A staging copy
// that cannot be removed is reported joined with the failure.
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
		// The keyed sibling must be this migration's own: a pre-existing one
		// (another migration's, an operator's, or a stale copy recovery did
		// not claim) is refused and left untouched, never deleted. The
		// migration claims the sibling by creating it exclusively, and only
		// then records the store as staging-owned (false = copy begun, not
		// done): a sibling that appears between any check and the copy makes
		// the claim fail, so rollback and recovery remove only a sibling
		// this migration created. A crash between the claim and its
		// checkpoint leaves an empty sibling the journal does not record,
		// which the next run refuses rather than deletes.
		keyedDir := s.dir + keyedSuffix
		if serr := claimStaging(keyedDir); serr != nil {
			err = &MigrateStoreDirError{Dir: s.dir, Err: serr}
			return err
		}
		if j.Stores == nil {
			j.Stores = map[string]bool{}
		}
		j.Stores[s.dir] = false
		if cerr := m.journalStore().CheckpointMigration(ctx, j); cerr != nil {
			// The sibling is this migration's (claimStaging created it): the
			// rollback removes it and persists the journal without it.
			err = cerr
			return err
		}
		if _, cerr := s.recode(ctx, s.dir, src, keyedDir, dst); cerr != nil {
			err = &MigrateStoreDirError{Dir: s.dir, Err: cerr}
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
		if verr := s.verify(ctx, s.dir, src, s.dir+keyedSuffix, dst); verr != nil {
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
		if serr := swapDir(dir); serr != nil {
			err = &MigrateStoreDirError{Dir: dir, Err: serr}
			return err
		}
	}
	// 2. Adopt the keyed root key as the canonical root key.
	if err := m.journalStore().AdoptMigratedRootKey(ctx, m.Target); err != nil {
		return err
	}
	// 3. Remove the pre-migration backups now that the commit is durable.
	for _, dir := range j.StoreDirs {
		_ = os.RemoveAll(dir + backupSuffix)
	}
	// 4. Copy each staged record over its live record, then retire the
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
	keyedDir := dir + keyedSuffix
	backupDir := dir + backupSuffix
	// Idempotent for recovery: if the keyed copy is absent the swap already
	// completed for this dir (dir holds the keyed data), so there is nothing to
	// do. Without this guard a second call would move the keyed dir aside with
	// no replacement, destroying it.
	if _, err := os.Stat(keyedDir); os.IsNotExist(err) {
		return nil
	}
	// Move original aside (if still present and not already backed up).
	if _, err := os.Stat(dir); err == nil {
		if _, berr := os.Stat(backupDir); berr == nil {
			// A backup already exists from a prior attempt; discard the stale
			// original so the rename target is free.
			if rerr := os.RemoveAll(dir); rerr != nil {
				return rerr
			}
		} else if rerr := fsync.Rename(dir, backupDir); rerr != nil {
			return rerr
		}
	}
	// Move the keyed copy into place. Both renames are durable: the pair is a
	// two-step commit whose intermediate state (original moved aside, keyed
	// copy not yet in place) has NO directory at dir. A crash there is
	// recoverable only because the guard above reads it as "swap already
	// completed" or the backup restores it -- and both readings depend on the
	// directory entries surviving the crash in the order they were written
	// (go-qrdb#268).
	if _, err := os.Stat(keyedDir); err == nil {
		if rerr := fsync.Rename(keyedDir, dir); rerr != nil {
			return rerr
		}
	}
	return nil
}

// ErrMigrationForeignStaging reports that a store directory's keyed staging
// sibling (<dir>.keyed) already exists before the migration created it. The
// migration refuses rather than delete a directory it never recorded as its
// own; the operator removes or moves it and retries.
var ErrMigrationForeignStaging = errors.New("qrdb/database: migration staging directory already exists and is not this migration's; refused, left untouched")

// claimStaging creates keyedDir exclusively, the evidence that the staging
// sibling is this migration's own. It returns ErrMigrationForeignStaging when
// anything already exists at keyedDir (a directory, a file or a symlink,
// including one created after any earlier check), and the creation error
// otherwise: only a sibling the claim itself created lets the migration
// stage there.
func claimStaging(keyedDir string) error {
	err := os.Mkdir(keyedDir, 0o700)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, fs.ErrExist):
		return fmt.Errorf("%w: %s", ErrMigrationForeignStaging, keyedDir)
	default:
		return fmt.Errorf("create staging directory %s: %w", keyedDir, err)
	}
}

// rollback removes the staging copies this migration recorded as its own in
// the journal (a store present in j.Stores) and marks the journal failed. A
// keyed sibling the journal does not record is never touched. Each store whose
// staging copy is removed is retired from j.Stores, so the failed journal
// claims only the copies still on disk: a directory later placed at a removed
// copy's path is not this migration's, and recovery leaves it. Every staging
// copy is attempted; the removal errors (and a failure to persist the failed
// journal) are returned joined, each removal naming its store directory, so
// the caller reports them with the failure that caused the rollback.
func (m *NodeStoreMigration) rollback(ctx context.Context, j *MigrationJournalRef) error {
	var errs []error
	for _, dir := range m.dirs() {
		if _, owned := j.Stores[dir]; !owned {
			continue
		}
		keyedDir := dir + keyedSuffix
		if rerr := os.RemoveAll(keyedDir); rerr != nil {
			errs = append(errs, &MigrateStoreDirError{Dir: dir, Err: fmt.Errorf("remove staging copy %s: %w", keyedDir, rerr)})
			continue
		}
		delete(j.Stores, dir)
	}
	if len(m.Records) > 0 && m.Source != nil {
		_ = m.Source.RollbackStagedRecords(ctx, m.Records)
	}
	j.Phase = seal.PhaseFailed
	if cerr := m.journalStore().CheckpointMigration(ctx, j); cerr != nil {
		errs = append(errs, fmt.Errorf("checkpoint the failed journal: %w", cerr))
	}
	return errors.Join(errs...)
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
	for _, dir := range j.StoreDirs {
		_ = os.RemoveAll(dir + backupSuffix)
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
//     keyed staging copies and staged snapshots, and restore any pre-migration
//     backups.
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
		if persisted := persistedStrategy(ctx, backend, canonicalRootKeyPath); (persisted == seal.StrategyNone || persisted == "") && j.StagingRootKeyPath != "" {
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
		swapped := committedDirs(j, dirs)
		for _, dir := range swapped {
			if serr := swapDir(dir); serr != nil {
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
			if stagingWrapped != nil {
				if perr := backend.Put(ctx, seal.WrappedRootKeyPath(canonicalRootKeyPath), stagingWrapped); perr != nil {
					return perr
				}
			}
			if perr := backend.Put(ctx, canonicalRootKeyPath, stagingRoot); perr != nil {
				return perr
			}
		}
		// Cleanup: drop backups + staging blobs + journal.
		for _, dir := range swapped {
			_ = os.RemoveAll(dir + backupSuffix)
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
	for _, dir := range dirs {
		// Only a staging sibling the journal records as this migration's own
		// is removed: one it refused as foreign (ErrMigrationForeignStaging)
		// is not in Stores and survives recovery. A removed sibling's record
		// is retired; one that cannot be removed keeps its record, so a
		// later boot retries it rather than refusing it as foreign.
		if ownsStaging(j, dir) {
			keyedDir := dir + keyedSuffix
			if rerr := os.RemoveAll(keyedDir); rerr != nil {
				removeErrs = append(removeErrs, &MigrateStoreDirError{Dir: dir, Err: fmt.Errorf("remove staging copy %s: %w", keyedDir, rerr)})
			} else if j.StagingOwned {
				delete(j.Stores, dir)
			}
		}
		if _, berr := os.Stat(dir + backupSuffix); berr == nil {
			// A backup exists (a swap began): restore it over any partial dir.
			_ = os.RemoveAll(dir)
			// Best-effort like the rest of this rollback, but durable when it
			// does succeed: a restore whose directory entry is lost leaves the
			// node with neither the original nor the backup.
			_ = fsync.Rename(dir+backupSuffix, dir)
		}
	}
	if len(removeErrs) > 0 {
		// Keep the journal, with the records of the copies still on disk, so
		// the next boot retries their removal; the staging root key it names
		// is removed by that retry.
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

// ownsStaging reports whether recovery may remove dir's keyed staging sibling
// under journal j. A journal that records staging ownership owns exactly the
// siblings its Stores names. Otherwise (the first write BeginMigration
// persists, or an older journal format) the phase decides: no migration path
// creates a keyed sibling before its copy phase, so a journal still pending
// owns none, and a later one keeps the old roll-back, which removes every
// store directory's sibling.
func ownsStaging(j *seal.MigrationJournal, dir string) bool {
	if j.StagingOwned {
		_, owned := j.Stores[dir]
		return owned
	}
	return j.Phase != seal.PhasePending
}

// committedDirs returns the directories a committed journal's roll-forward
// swaps: every one of dirs for an older journal format, and only those whose
// copy the journal records as complete for a journal that records staging
// ownership.
func committedDirs(j *seal.MigrationJournal, dirs []string) []string {
	if !j.StagingOwned {
		return dirs
	}
	out := make([]string, 0, len(j.Stores))
	for _, dir := range dirs {
		if j.Stores[dir] {
			out = append(out, dir)
		}
	}
	return out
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
