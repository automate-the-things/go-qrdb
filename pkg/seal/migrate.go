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

package seal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// migrationJournalSuffix is appended to the configured RootKeyPath to form the
// storage key under which the encryption-migration journal is persisted. Like
// the barrier metadata it is a SIBLING of the root key (a "." suffix), never a
// child, so it never nests under the secret. The journal contains no secret
// material — only migration progress state — and is written in plaintext so a
// warm-booted barrier can detect and resume (or roll back) an interrupted
// migration before serving traffic.
const migrationJournalSuffix = ".migration"

// MigrationMechanism selects how the at-rest store is physically re-encrypted
// when enabling encryption on a previously-unencrypted barrier.
type MigrationMechanism string

const (
	// MechanismSwap re-encrypts by streaming the entire dataset through the
	// engine into a freshly-keyed staging store (snapshot Export/Import),
	// verifying it, then atomically swapping the staging store in for the
	// plaintext store. The directory swap is the single commit point, which
	// makes the operation crash-safe: a crash before the swap leaves the
	// original plaintext store intact; a crash after leaves the keyed store
	// intact. Requires roughly 2x peak disk during the copy.
	MechanismSwap MigrationMechanism = "swap"

	// MechanismInPlace re-encrypts each physical store file in place: read it
	// through the source (plaintext / none) encrypting FS and rewrite it
	// through the keyed encrypting FS to a temp file, then rename over the
	// original. A per-file journal records progress so an interrupted run
	// resumes from the next unconverted file. Lower peak disk than swap, at
	// the cost of a more delicate crash-safety contract.
	MechanismInPlace MigrationMechanism = "in-place"
)

// valid reports whether m is a known mechanism.
func (m MigrationMechanism) valid() bool {
	return m == MechanismSwap || m == MechanismInPlace
}

// MigrationAvailability selects how the node serves writes while a migration
// runs.
type MigrationAvailability string

const (
	// AvailabilityQuiesced blocks writes for the duration of the migration on
	// the node being converted (a maintenance window). It is the simplest mode
	// to reason about and is provably consistent — no writes race the
	// re-encryption. In a Raft cluster, replicas are migrated on a rolling
	// basis so the database as a whole stays available.
	AvailabilityQuiesced MigrationAvailability = "quiesced"

	// AvailabilityOnline keeps serving writes while re-encryption proceeds in
	// the background, then replays the delta accumulated during the copy before
	// committing. More complex and higher risk than quiesced; used when a
	// maintenance window is unacceptable.
	AvailabilityOnline MigrationAvailability = "online"
)

// valid reports whether a is a known availability mode.
func (a MigrationAvailability) valid() bool {
	return a == AvailabilityQuiesced || a == AvailabilityOnline
}

// MigrationPhase tracks the crash-safe progress of an encryption migration.
// The phase is the resume/rollback authority: on warm boot the barrier reads
// the journal and, based on the phase, either resumes the migration or rolls
// back to the original plaintext store.
type MigrationPhase string

const (
	// PhasePending: journal written, no irreversible work done yet.
	PhasePending MigrationPhase = "pending"
	// PhasePreparing: keyed barrier minted and staging store created.
	PhasePreparing MigrationPhase = "preparing"
	// PhaseCopying: data is being re-encrypted into the keyed store/files.
	PhaseCopying MigrationPhase = "copying"
	// PhaseVerifying: re-encrypted data is being verified against the source.
	PhaseVerifying MigrationPhase = "verifying"
	// PhaseCommitting: the atomic swap / strategy flip is in progress. This is
	// the point of no return; recovery rolls forward, never back.
	PhaseCommitting MigrationPhase = "committing"
	// PhaseComplete: migration finished; the journal is removed shortly after.
	PhaseComplete MigrationPhase = "complete"
	// PhaseFailed: migration aborted before the commit point; recovery rolls
	// back to the original plaintext store.
	PhaseFailed MigrationPhase = "failed"
)

// terminal reports whether the phase is an end state (no further work).
func (p MigrationPhase) terminal() bool {
	return p == PhaseComplete || p == PhaseFailed
}

// committed reports whether the migration has passed the point of no return.
// Recovery from a committed (or complete) journal must roll FORWARD to the
// keyed store; it must never restore the plaintext source.
func (p MigrationPhase) committed() bool {
	return p == PhaseCommitting || p == PhaseComplete
}

// MigrationOptions describes a request to enable encryption on a
// none-strategy barrier by migrating its at-rest data to a keyed strategy.
type MigrationOptions struct {
	// TargetStrategy is the keyed strategy to migrate to (StrategyPassphrase
	// or StrategyShamir). It must not be StrategyNone.
	TargetStrategy StrategyID

	// Mechanism selects the physical re-encryption approach.
	Mechanism MigrationMechanism

	// Availability selects the write-availability behaviour during migration.
	Availability MigrationAvailability

	// Credentials carry the passphrase for a passphrase-target migration.
	// Ignored for Shamir targets, which derive their unseal material from the
	// share-quorum ceremony.
	Credentials Credentials

	// ShamirThreshold / ShamirTotal configure the M-of-N scheme for a
	// Shamir-target migration. Ignored for passphrase targets.
	ShamirThreshold int
	ShamirTotal     int
}

// Validate checks the options for internal consistency, returning a typed
// error on the first problem found. It does NOT check the barrier's current
// state (that is the caller's responsibility at migration start).
func (o MigrationOptions) Validate() error {
	switch o.TargetStrategy {
	case StrategyNone, "":
		return ErrMigrationInvalidTarget
	}
	if !o.Mechanism.valid() {
		return ErrMigrationInvalidMechanism
	}
	if !o.Availability.valid() {
		return ErrMigrationInvalidAvailability
	}
	if o.TargetStrategy == StrategyShamir {
		if o.ShamirThreshold < 2 || o.ShamirTotal < o.ShamirThreshold {
			return ErrShamirThresholdInvalid
		}
	}
	return nil
}

// StagedSnapshot records one Raft snapshot data file that a migration
// re-encrypted under the destination barrier into a staging sibling OUTSIDE
// the directories the migration swaps (the IsolationRaft case, whose
// snapshots live in the shared host tree). At commit the staged copy is
// renamed over the live file; on rollback it is discarded. It is journalled
// so crash recovery can finish either action without the orchestrator.
type StagedSnapshot struct {
	// FinalPath is the live snapshot data file the post-migration host reads.
	FinalPath string `json:"final_path"`
	// KeyedPath is the staged, destination-barrier copy awaiting commit.
	KeyedPath string `json:"keyed_path"`
}

// MigrationJournal is the crash-safe, plaintext record of an in-progress (or
// recently completed) encryption migration. It is persisted to the barrier's
// storage backend at migrationJournalPath so that a process restart can detect
// and recover an interrupted migration. It contains no secret material.
type MigrationJournal struct {
	// SourceStrategy is the strategy the barrier had before migration (none).
	SourceStrategy StrategyID `json:"source_strategy"`
	// TargetStrategy is the keyed strategy being migrated to.
	TargetStrategy StrategyID `json:"target_strategy"`
	// Mechanism / Availability echo the options for resume decisions.
	Mechanism    MigrationMechanism    `json:"mechanism"`
	Availability MigrationAvailability `json:"availability"`
	// Phase is the recovery authority (see MigrationPhase).
	Phase MigrationPhase `json:"phase"`
	// StagingRootKeyPath is the root-key path of the freshly-keyed sibling
	// barrier used by the swap mechanism. Empty for in-place migrations.
	StagingRootKeyPath string `json:"staging_root_key_path,omitempty"`
	// Stores maps a logical store identifier (e.g. "mvcc", "vector", "ts") to
	// whether its re-encryption has completed. Used to resume multi-store
	// migrations from where they left off.
	Stores map[string]bool `json:"stores,omitempty"`
	// StagingOwned reports that this journal records in Stores each store
	// whose staging copy the migration owns (identified by Staging), and
	// retires the record once that copy's removal is durable, so a store
	// absent from Stores owns no staging copy. Crash recovery then removes
	// only the siblings Stores records and leaves any other one in place. A
	// journal written without it (an older format, whose migration cleared
	// any pre-existing sibling itself) keeps the old roll-back: every store
	// directory's sibling is removed.
	StagingOwned bool `json:"staging_owned,omitempty"`
	// Staging maps each store directory Stores records to the per-attempt
	// identity of its staging copy, recorded BEFORE the copy is created. The
	// copy lives in a directory named after that identity, which holds an
	// owner file naming it, so recovery verifies a staging copy is this
	// migration's before it swaps or removes it. A store in Stores without
	// an entry here names the fixed <dir>.keyed sibling of an older journal.
	Staging map[string]string `json:"staging,omitempty"`
	// Swapped records each store whose verified staging copy (named by
	// Staging) has been moved into its live directory. It is written after
	// the swap and BEFORE the emptied staging directory is removed, so it is
	// the durable evidence a roll-forward needs to accept an absent staging
	// directory as a completed swap: without it, a staging directory that is
	// absent or not this migration's refuses the roll-forward.
	Swapped map[string]bool `json:"swapped,omitempty"`
	// StoreIdentity maps each store directory Staging names to the
	// file-system identity of the copy directory the migration created (or,
	// for a converted legacy record, of the <dir>.keyed tree it adopted). A
	// rename keeps it, so a swap accepts the copy only while the staging path
	// or the live directory holds that same directory: a replacement put in
	// its place after verification is refused. An ownership-aware record
	// without it proves no copy.
	StoreIdentity map[string]DirIdentity `json:"store_identity,omitempty"`
	// LegacyMove records each store whose legacy <dir>.keyed copy (named by
	// StoreIdentity) is being moved under its staging identity. It is written
	// BEFORE the move and cleared only once the rename is durable, so a crash
	// in between leaves recovery the original location to finish the move
	// from.
	LegacyMove map[string]bool `json:"legacy_move,omitempty"`
	// StoreDirs lists the absolute store directories this migration stages
	// with keyed siblings and swaps at commit. Recording them makes crash
	// recovery scope-agnostic — a recoverer can roll the directory swaps
	// forward or back from the journal alone, without re-deriving the
	// directory set for the system, volume-tenant, or raft-tenant layout.
	StoreDirs []string `json:"store_dirs,omitempty"`
	// StagedSnapshots lists snapshot data files re-encrypted into staging
	// siblings outside the swapped directories (see StagedSnapshot). Crash
	// recovery renames them into place on roll-forward and discards them on
	// roll-back.
	StagedSnapshots []StagedSnapshot `json:"staged_snapshots,omitempty"`
	// StagedRecords lists the keyspaces of the barrier's own backend the
	// migration re-encrypts into staging keyspaces (see StagedRecords). Crash
	// recovery copies them over their live keys on roll-forward and deletes
	// them on roll-back.
	StagedRecords []StagedRecords `json:"staged_records,omitempty"`
	// StartedAt / UpdatedAt are UTC timestamps for observability and audit.
	StartedAt time.Time `json:"started_at"`
	UpdatedAt time.Time `json:"updated_at"`
	// Error records the failure reason when Phase == PhaseFailed.
	Error string `json:"error,omitempty"`
}

// RootKeyPath returns the storage key under which this barrier's sealed root
// key is persisted. Exposed so an encryption migration can record the staging
// barrier's path in its journal for crash recovery.
func (b *StorageBarrier) RootKeyPath() string { return b.config.RootKeyPath }

// LoadMigrationJournalFrom reads the migration journal directly from a storage
// backend (without a constructed barrier), for crash recovery during boot
// before the barrier is unsealed. rootKeyPath is the canonical root-key path;
// the journal lives at rootKeyPath + the journal suffix. Returns (nil, nil)
// when no journal is present.
func LoadMigrationJournalFrom(ctx context.Context, backend StorageBackend, rootKeyPath string) (*MigrationJournal, error) {
	blob, err := backend.Get(ctx, rootKeyPath+migrationJournalSuffix)
	if err != nil {
		if isSecretNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if len(blob) == 0 {
		return nil, nil
	}
	var j MigrationJournal
	if err := json.Unmarshal(blob, &j); err != nil {
		return nil, err
	}
	return &j, nil
}

// ClearMigrationJournalFrom removes the migration journal directly from a
// backend (crash-recovery cleanup). A missing journal is not an error.
func ClearMigrationJournalFrom(ctx context.Context, backend StorageBackend, rootKeyPath string) error {
	err := backend.Delete(ctx, rootKeyPath+migrationJournalSuffix)
	if err != nil && isSecretNotFound(err) {
		return nil
	}
	return err
}

// PersistedStrategy returns the sealing strategy recorded in the persisted
// sealed root-key blob, or "" when the barrier is not yet initialized or the
// blob cannot be read. It lets boot logic discover a barrier that was migrated
// to a keyed strategy after the fact (enable-encryption) so it can auto-unseal
// with the migrated strategy even when the static config still names the
// pre-migration one — the barrier is self-describing from its persisted state.
func (b *StorageBarrier) PersistedStrategy(ctx context.Context) StrategyID {
	return PersistedStrategyFrom(ctx, b.base, b.config.RootKeyPath)
}

// PersistedStrategyFrom reads the sealing strategy recorded in the sealed
// root-key blob at rootKeyPath in the given backend, returning "" when no blob
// exists or it cannot be decoded. It is the barrier-free form of
// PersistedStrategy, for boot logic that must decide which strategies to
// register BEFORE constructing the StorageBarrier — e.g. a barrier migrated
// none->keyed via enable-encryption must register the migrated keyed strategy
// even when the static config still names "none", so the re-init can unseal it.
func PersistedStrategyFrom(ctx context.Context, backend StorageBackend, rootKeyPath string) StrategyID {
	blob, err := backend.Get(ctx, rootKeyPath)
	if err != nil || len(blob) == 0 {
		return ""
	}
	var sealed struct {
		Strategy StrategyID `json:"strategy"`
	}
	if json.Unmarshal(blob, &sealed) != nil {
		return ""
	}
	return sealed.Strategy
}

// Committed reports whether the migration has passed the point of no return
// (PhaseCommitting or PhaseComplete). Recovery from a committed journal must
// roll FORWARD to the keyed store and never restore the plaintext source.
func (j *MigrationJournal) Committed() bool { return j.Phase.committed() }

// Terminal reports whether the migration has reached an end state.
func (j *MigrationJournal) Terminal() bool { return j.Phase.terminal() }

// DirIdentity identifies a directory on its file system, independent of the
// path it is reached by and kept across a rename: its device (or volume) and
// inode (or file index), and its creation time where the platform records
// one. The creation time tells the directory from a later one the file
// system gives the same inode number once the first is deleted.
type DirIdentity struct {
	Dev   uint64 `json:"dev"`
	Ino   uint64 `json:"ino"`
	Birth int64  `json:"birth,omitempty"`
}

// StagingOutstanding reports whether j is a failed migration's journal that
// still records staging copies (StagingOwned with a nonempty Stores) its
// rollback has not removed. A nil journal has none.
func (j *MigrationJournal) StagingOutstanding() bool {
	return j != nil && j.Phase == PhaseFailed && j.StagingOwned && len(j.Stores) > 0
}

// migrationJournalPath returns the storage key for the barrier's migration
// journal (a sibling of the root key).
func (b *StorageBarrier) migrationJournalPath() string {
	return b.config.RootKeyPath + migrationJournalSuffix
}

// LoadMigrationJournal reads the persisted migration journal, returning
// (nil, nil) when no migration is in progress (no journal present). A present
// but malformed journal is reported as ErrCorruptRootKey's sibling: callers
// treat a decode failure as a corrupt journal and must not proceed blindly.
func (b *StorageBarrier) LoadMigrationJournal(ctx context.Context) (*MigrationJournal, error) {
	blob, err := b.base.Get(ctx, b.migrationJournalPath())
	if err != nil {
		// A missing journal is not an error: most barriers have none.
		if isSecretNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if len(blob) == 0 {
		return nil, nil
	}
	var j MigrationJournal
	if err := json.Unmarshal(blob, &j); err != nil {
		return nil, err
	}
	return &j, nil
}

// writeMigrationJournal persists the journal blob, stamping UpdatedAt. It is
// the single writer of the journal; callers mutate a *MigrationJournal and
// call this to checkpoint progress.
func (b *StorageBarrier) writeMigrationJournal(ctx context.Context, j *MigrationJournal) error {
	j.UpdatedAt = time.Now().UTC()
	blob, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return b.base.Put(ctx, b.migrationJournalPath(), blob)
}

// clearMigrationJournal removes the migration journal after a migration
// reaches a terminal, fully-reconciled state. Best-effort: a missing journal
// is not an error.
func (b *StorageBarrier) clearMigrationJournal(ctx context.Context) error {
	err := b.base.Delete(ctx, b.migrationJournalPath())
	if err != nil && isSecretNotFound(err) {
		return nil
	}
	return err
}

// beginMigrationJournal validates options, ensures no migration is already in
// flight, and writes the initial PhasePending journal. It returns the journal
// the caller threads through the migration, checkpointing it via
// writeMigrationJournal as phases advance.
func (b *StorageBarrier) beginMigrationJournal(ctx context.Context, opts MigrationOptions) (*MigrationJournal, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	// Enabling encryption is only defined from credential-free source strategies:
	// StrategyNone (plaintext, unencrypted) and StrategySystemBarrier (the tenant
	// root key is wrapped by the system barrier and can be unwrapped credential-free
	// whenever the system barrier is unsealed). User-credential-bound strategies
	// (passphrase, Shamir) are not a valid migration source.
	active, _ := b.activeStrategy.Load().(StrategyID)
	if active != StrategyNone && active != StrategySystemBarrier {
		return nil, ErrMigrationSourceNotNone
	}
	existing, err := b.LoadMigrationJournal(ctx)
	if err != nil {
		return nil, err
	}
	if existing != nil && !existing.Phase.terminal() {
		return nil, ErrMigrationInProgress
	}
	if existing.StagingOutstanding() {
		// A failed migration's staging copies that its rollback could not
		// remove are recorded only in this journal: overwriting it would
		// lose the record a later removal needs.
		return nil, ErrMigrationStagingOutstanding
	}
	now := time.Now().UTC()
	j := &MigrationJournal{
		SourceStrategy: active,
		TargetStrategy: opts.TargetStrategy,
		Mechanism:      opts.Mechanism,
		Availability:   opts.Availability,
		Phase:          PhasePending,
		Stores:         map[string]bool{},
		StartedAt:      now,
		UpdatedAt:      now,
	}
	if err := b.writeMigrationJournal(ctx, j); err != nil {
		return nil, err
	}
	return j, nil
}

// BeginMigration validates opts, ensures the barrier is a credential-free source
// (StrategyNone or StrategySystemBarrier) with no migration already in flight,
// and writes the initial journal. The returned journal is threaded through the
// migration and checkpointed via CheckpointMigration as phases advance. It is
// the exported entrypoint the data-plane orchestrator uses.
func (b *StorageBarrier) BeginMigration(ctx context.Context, opts MigrationOptions) (*MigrationJournal, error) {
	return b.beginMigrationJournal(ctx, opts)
}

// CheckpointMigration persists the current journal state (stamping UpdatedAt),
// recording crash-safe progress between phases.
func (b *StorageBarrier) CheckpointMigration(ctx context.Context, j *MigrationJournal) error {
	return b.writeMigrationJournal(ctx, j)
}

// FinishMigration removes the journal after a migration reaches a terminal,
// fully-reconciled state.
func (b *StorageBarrier) FinishMigration(ctx context.Context) error {
	return b.clearMigrationJournal(ctx)
}

// DeleteRootKey removes this barrier's persisted sealed root-key blob, and its
// wrapped-root-key sibling (see unsealkey.go), from the backend. It is used to
// clean up a STAGING sibling barrier (minted via MintKeyedSibling or
// MintKeyedShamirSibling) when a migration rolls back, or on mint failure:
// without this, the orphaned staging blob makes the next mint's Initialize
// fail with ErrAlreadyInitialized, permanently wedging every retry. The
// wrapped sibling is deleted too so a failed or rolled-back Shamir mint
// (MintKeyedShamirSibling writes the wrapped blob to the staging ".wrapped"
// path before this is ever called for rollback) does not leave orphaned
// ciphertext behind — it carries no plaintext secret, but cleanup should
// still be complete. Unlike Delete it is not seal-gated — cleanup of a
// staging blob must succeed regardless of seal state. A missing blob (either
// one) is not an error. The volume key records sealed under the root key (see
// volume_key_record.go) go with it; any other key whose path starts like
// theirs is kept. The root key is deleted first: should the call stop at any
// later point, the barrier is uninitialized, and its next initialization clears
// the records that are left (clearLeftoverVolumeKeyRecords).
//
// No caller deletes a root key that is in use. Each one works on the staging
// copy of a migration (MintKeyedSibling, MintKeyedShamirSibling and the
// migrations that call them) or rolls back an initialization that failed
// (rollbackInitialization). On a root key in use the call would lose the
// barrier's data.
func (b *StorageBarrier) DeleteRootKey(ctx context.Context) error {
	if err := b.base.Delete(ctx, b.config.RootKeyPath); err != nil && !isSecretNotFound(err) {
		return err
	}
	if err := b.base.Delete(ctx, b.wrappedKeyPath(DomainUnseal)); err != nil && !isSecretNotFound(err) {
		return err
	}
	return b.deleteVolumeKeyRecords(ctx)
}

// isSecretNotFound reports whether err signals a missing backend key,
// centralising the sentinel check the journal loader/clearer share with the
// metadata loader.
func isSecretNotFound(err error) bool {
	return errors.Is(err, ErrSecretNotFound)
}

// The concrete re-encryption Migrator (swap / in-place) operates on physical
// Pebble store directories and therefore lives at the data-plane layer
// (pkg/database), which owns Pebble + pkg/atrest knowledge. pkg/seal owns only
// the barrier-side primitives above (options, journal, key material, and the
// strategy transition below).

// MintKeyedSibling creates and initializes a fresh keyed barrier over THIS
// barrier's exact backend and config — same StorageBackend, same DeploymentID
// (which participates in DEK derivation) — at the root-key path
// b.RootKeyPath()+stagingSuffix. It is the uniform way an encryption migration
// mints its target for either the system barrier or a per-tenant barrier: by
// mirroring the source's backend + config, the keyed data it produces is
// reproducible by the normal boot path, and the sibling's sealed root key can
// be adopted onto the canonical path at commit (AdoptMigratedRootKey).
//
// strategy must be a keyed strategy and SHOULD be the same implementation the
// boot path registers for that strategy ID (e.g. NewDeferredSoftwareStrategy
// for passphrase) so the sealed blob is unsealable after a restart. creds carry
// the unseal credential.
func (b *StorageBarrier) MintKeyedSibling(ctx context.Context, stagingSuffix string, strategy SealingStrategy, creds Credentials) (*StorageBarrier, error) {
	cfg := BarrierConfig{
		RootKeyPath:      b.config.RootKeyPath + stagingSuffix,
		DeploymentID:     b.config.DeploymentID,
		SealDrainTimeout: b.config.SealDrainTimeout,
		// The migration's barriers record on the same trail as b.
		AuditLogger: b.config.AuditLogger,
	}
	sib, err := NewStorageBarrier(b.logger, b.base, cfg, strategy)
	if err != nil {
		return nil, err
	}
	// The staging root-key path is owned EXCLUSIVELY by the migration subsystem
	// (a fixed suffix off this barrier's path), so any pre-existing blob there is
	// an abandoned staging key from a prior interrupted migration — never a live
	// barrier. Clear it before Initialize so the first-writer CAS in Initialize
	// does not fail with ErrAlreadyInitialized. This makes mint idempotent and
	// self-healing: a migration can always be retried (in-process or after a
	// crash) without every caller having to remember to delete the staging blob on
	// its rollback path. Concurrency-safe because per-barrier migrations are
	// serialized by the caller's migrating guard.
	if derr := sib.DeleteRootKey(ctx); derr != nil {
		return nil, derr
	}
	if err := sib.Initialize(ctx, creds); err != nil {
		return nil, err
	}
	return sib, nil
}

// MintKeyedShamirSibling is the Shamir analogue of MintKeyedSibling. A Shamir
// barrier cannot be produced by MintKeyedSibling's generic Initialize path:
// ShamirStrategy.SealRootKey deliberately persists no key material (the whole
// point of Shamir custody), so a plain Initialize against it would silently
// "succeed" while leaving the root key unrecoverable. A real Shamir barrier
// requires the direct-mode ceremony: the freshly-generated root key is wrapped
// under an ephemeral unseal key, and that unseal key — not the root key — is
// split threshold-of-total and sealed to THIS barrier's enrolled Security
// Officers via its CeremonyDistributor.
//
// This does NOT delegate to sib.InitializeShamir: that helper's wrapped-blob
// AEAD binds its associated data to the barrier's OWN RootKeyPath
// (wrappedRootKeyAAD, an explicit anti-transplant protection — see
// unsealkey.go), which for a sibling is the STAGING path. AdoptMigratedRootKey
// copies the wrapped blob verbatim onto the CANONICAL path, so a blob wrapped
// under the staging AAD would authenticate-fail forever on every future
// unseal. This method instead wraps the sibling's root key using b.wrapRootKey
// — bound to THIS (the migration source's canonical) RootKeyPath — so the
// blob is already correct for wherever AdoptMigratedRootKey installs it.
//
// It mints the sibling at b.RootKeyPath()+stagingSuffix, generates its root
// key via the plain Initialize path (ShamirStrategy.SealRootKey's envelope
// carries no key material, matching initializeShamirDirect's own bootstrap),
// wraps that root key under a fresh unseal key with the canonical AAD and the
// holder roster, splits the unseal key to the enrolled holders, and returns the unsealed sibling
// plus the ShamirInitParams (threshold/total/share count) — no share bytes;
// officers claim their share via the normal share-claim flow once the
// migration adopts this sibling's root key (AdoptMigratedRootKey).
//
// Preconditions mirror a fresh BarrierShamirInitialize exactly: b must already
// have a CeremonyDistributor wired (SetCeremonyDistributor) and at least
// `total` officers enrolled for it, or this fails with the same typed errors
// (ErrCeremonyDistributorNotConfigured / ErrInsufficientOfficers) a fresh
// Shamir init would. Enabling encryption to Shamir has the same operational
// precondition as initializing a new Shamir barrier — it is not a lesser or
// different ceremony.
func (b *StorageBarrier) MintKeyedShamirSibling(ctx context.Context, stagingSuffix string, threshold, total int) (*StorageBarrier, *ShamirInitParams, error) {
	if b.distributor == nil {
		return nil, nil, ErrCeremonyDistributorNotConfigured
	}
	strategy, err := NewShamirStrategy(threshold, total)
	if err != nil {
		return nil, nil, err
	}
	cfg := BarrierConfig{
		RootKeyPath:      b.config.RootKeyPath + stagingSuffix,
		DeploymentID:     b.config.DeploymentID,
		SealDrainTimeout: b.config.SealDrainTimeout,
		// The migration's barriers record on the same trail as b.
		AuditLogger: b.config.AuditLogger,
	}
	sib, err := NewStorageBarrier(b.logger, b.base, cfg, strategy)
	if err != nil {
		return nil, nil, err
	}
	// See MintKeyedSibling: the staging path is migration-owned, so clear any
	// abandoned prior attempt before Initialize's first-writer CAS.
	if derr := sib.DeleteRootKey(ctx); derr != nil {
		return nil, nil, derr
	}
	sib.SetShamirConfig(b.shamirConfigFor(threshold, total))
	sib.SetCeremonyDistributor(b.distributor)

	if ierr := sib.initializeShamirKey(ctx); ierr != nil {
		return nil, nil, ierr
	}
	rootKey, err := sib.masterKeyBuffer(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer rootKey.Destroy()

	// The blob is written under the sibling's path but wrapped with THIS
	// barrier's canonical AAD, and the holders get their shares through this
	// barrier's distributor: the same distribution path as a fresh
	// InitializeShamir, with the default factor policy.
	params, err := b.redistributeTo(ctx, sib, DomainUnseal, rootKey, threshold, FactorPolicyDesignated, nil, total)
	if err != nil {
		return nil, nil, err
	}
	return sib, params, nil
}

// ReopenKeyed constructs a fresh barrier over THIS barrier's backend and config
// (canonical RootKeyPath, same DeploymentID) using the given keyed strategy and
// unseals it. It is the post-commit step of an encryption migration: after
// AdoptMigratedRootKey has written the keyed root key onto the canonical path,
// the live (none) barrier is replaced with the value ReopenKeyed returns. The
// caller has already quiesced the stores the barrier protects.
//
// A Shamir strategy is the one exception: ShamirStrategy.UnsealRootKey always
// fails closed with ErrShamirUnsealRequiresQuorum — by design, a Shamir
// barrier never auto-unseals from disk, migration or not — so ReopenKeyed does
// not attempt Unseal for it. Instead it registers the M-of-N scheme, this
// barrier's quorum lifetime, CeremonyDistributor and HolderVerifier on the
// fresh instance and returns it SEALED,
// pending the normal share-holder quorum (SubmitHolderShare). This
// matches Shamir's behavior everywhere else in this package; the caller must
// tolerate a sealed return (Services()-style callers already do, via
// seal.ErrSealed).
func (b *StorageBarrier) ReopenKeyed(ctx context.Context, strategy SealingStrategy, creds Credentials) (*StorageBarrier, error) {
	cfg := BarrierConfig{
		RootKeyPath:      b.config.RootKeyPath,
		DeploymentID:     b.config.DeploymentID,
		SealDrainTimeout: b.config.SealDrainTimeout,
		AuditLogger:      b.config.AuditLogger,
	}
	nb, err := NewStorageBarrier(b.logger, b.base, cfg, strategy)
	if err != nil {
		return nil, err
	}
	if !b.rootKeyAdopted.Load() {
		nb.reopenedFrom = b.id
	}
	if strategy.ID() == StrategyShamir {
		if shamirStrat, ok := strategy.(*ShamirStrategy); ok {
			nb.SetShamirConfig(b.shamirConfigFor(shamirStrat.Threshold(), shamirStrat.TotalShares()))
		}
		// The reopened barrier is unsealed only by the holder quorum, so it
		// needs both halves of the custody wiring: the distributor that seals
		// shares and the verifier that authenticates their submission.
		nb.SetCeremonyDistributor(b.distributor)
		b.quorumMu.Lock()
		verifier := b.holderVerifier
		b.quorumMu.Unlock()
		nb.SetHolderVerifier(verifier)
		return nb, nil
	}
	if err := nb.Unseal(ctx, creds); err != nil && !errors.Is(err, ErrAlreadyUnsealed) {
		return nil, err
	}
	return nb, nil
}

// AdoptMigratedRootKey commits an encryption migration on the barrier side: it
// overwrites this (none) barrier's persisted root-key blob with the keyed root
// key from target and transitions the active strategy, so that on the next
// boot the node unseals via the keyed strategy. It is the barrier half of the
// migration commit; the caller has already re-encrypted and swapped the data
// stores and is holding the migration journal at PhaseCommitting.
//
// This deliberately overwrites the canonical root-key path (bypassing
// Initialize's first-writer CAS) because adopting the migrated key is the whole
// point of the operation. It must only be called as the commit step of a
// journalled migration, after the keyed data stores are durably in place.
//
// target must be an initialized, unsealed keyed barrier (StrategyPassphrase or
// StrategyShamir); both barriers share this package so the keyed sealed blob is
// read directly from target.
//
// For a Shamir target this ALSO adopts the wrapped-root-key blob the Shamir
// indirection depends on (see unsealkey.go): ShamirStrategy.SealRootKey
// persists no key material in the envelope copied below by design (that is
// the whole point of Shamir custody) — the actual root key lives, AEAD-wrapped
// under the ephemeral unseal key the M-of-N shares reconstruct, at
// target.wrappedKeyPath(DomainUnseal). Without also copying that blob onto b's
// canonical wrapped path, a migrated Shamir barrier would adopt an
// envelope with no way to ever recover the root key — permanently unsealable.
// It also registers the target's ShamirStrategy (with its threshold/total) and
// CeremonyDistributor onto b so this in-process instance can serve a
// subsequent holder quorum / Status() call immediately.
func (b *StorageBarrier) AdoptMigratedRootKey(ctx context.Context, target *StorageBarrier) error {
	if target == nil {
		return ErrNilSealedData
	}
	targetStrategy, _ := target.activeStrategy.Load().(StrategyID)
	switch targetStrategy {
	case StrategyPassphrase, StrategyShamir:
		// ok — keyed target.
	default:
		return ErrMigrationInvalidTarget
	}

	// Capture the source strategy before overwriting it so the audit log is accurate
	// regardless of whether the source was StrategyNone or StrategySystemBarrier.
	sourceStrategy, _ := b.activeStrategy.Load().(StrategyID)

	// Writing the target's key over this barrier's and retiring this
	// barrier's persister are one operation (see rootKeyRewrap and
	// rootKeyAdopted): a rotation, purge or backoff write of this barrier's
	// live state at any point after the first Put below would write its
	// pre-migration key back over the migrated one. It waits rather than
	// refuses: no holder of the slot or of rootKeyRewrap waits for the
	// EpochBarrier lock while it holds them (GenerateRecoveryKeys reads the
	// key before it takes the slot; a persister only TryLocks rootKeyRewrap),
	// so even an adoption made while that lock is held completes.
	//
	// The recovery domain's redistribution slot is taken first (the order
	// every redistribution takes them in): the recovery keys wrap the
	// pre-migration root key and are deleted below, and a GenerateRecoveryKeys
	// running alongside must either finish before that delete or start after
	// the new root key is in force, never wrap the old key after it.
	releaseRecovery, err := b.lockRedistribution(ctx, DomainRecovery)
	if err != nil {
		return err
	}
	defer releaseRecovery()
	b.rootKeyRewrap.Lock()
	defer b.rootKeyRewrap.Unlock()
	// One barrier adopts one target. Once it has adopted a key, the barrier
	// serving the migration is a reopen over that key; adopting any other
	// target here would write a superseded root key back over it. Adopting
	// the same target again (a retry after a later step failed) rewrites the
	// key already in force.
	if b.rootKeyAdopted.Load() && b.adoptedTarget.Load() != target.id {
		emitAudit(b.config.AuditLogger, "enable_encryption", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": ErrRootKeyAdopted.Error(), "to": string(targetStrategy)})
		return ErrRootKeyAdopted
	}
	keepRecovery := b.rootKeyUnchangedBy(target)

	sealed := target.barrier.SealedRootKeyData()
	if sealed == nil {
		return ErrNilSealedData
	}
	blob, err := json.Marshal(sealed)
	if err != nil {
		return err
	}

	// For a Shamir target, write the wrapped-root-key blob BEFORE the
	// canonical root-key blob. The canonical blob at b.config.RootKeyPath is
	// the boot marker: boot logic keys off its presence (and its Strategy
	// field) to decide how to unseal, and a Shamir barrier without its wrapped
	// blob cannot be unsealed at all. Writing the canonical blob
	// LAST makes the commit crash-safe write-ahead: if the process crashes
	// between the two Puts, boot still observes the PRE-migration (source)
	// canonical blob and the migration simply restarts from scratch — it can
	// never observe a canonical blob naming Shamir without the wrapped blob
	// its unseal path depends on. The previous ordering (canonical first,
	// wrapped second) left exactly that crash window and produced a
	// permanently unsealable barrier with wrong DEKs derived from the raw
	// unseal key.
	if targetStrategy == StrategyShamir {
		wrapped, werr := target.base.Get(ctx, target.wrappedKeyPath(DomainUnseal))
		if werr != nil {
			return werr
		}
		if perr := b.base.Put(ctx, b.wrappedKeyPath(DomainUnseal), wrapped); perr != nil {
			return perr
		}
	}

	// The recovery keys wrap the root key this commit replaces: a recovery
	// quorum would rebuild a key that opens nothing (for a no-encryption
	// source, a random key no barrier ever held). They are deleted only once
	// the commit below is durable, so a migration that fails before it
	// leaves the source, still on its old key, with its recovery quorum. A
	// pending-deletion marker written first covers the window between the
	// commit and the delete: from the commit on, it makes the recovery keys
	// unusable, and the next unseal or recovery-key read deletes them (see
	// settleRecoveryDeletionLocked). A target that carries the source's own
	// root key leaves them in place: they still open it.
	if !keepRecovery {
		if err := b.markRecoveryDeletionPending(ctx, sourceStrategy, targetStrategy); err != nil {
			return err
		}
	}

	// Overwrite the canonical root-key blob with the keyed sealed root key.
	// This MUST be the last durable write in the commit sequence (see the
	// ordering comment above): its presence is the boot marker, and for a
	// Shamir target it must only ever be observed alongside an already-durable
	// wrapped blob.
	if err := b.base.Put(ctx, b.config.RootKeyPath, blob); err != nil {
		if !keepRecovery {
			// The canonical blob still names the source's key, so the
			// marker already reads as "not committed"; removing it is tidy,
			// not needed, and a failure to is left for the next settle.
			_ = b.base.Delete(ctx, b.recoveryDeletionPendingPath())
		}
		return err
	}
	if hook := b.rootKeyWritten; hook != nil {
		hook()
	}
	// The canonical blob now names the target's key: from here on no write
	// of this barrier's live state may reach disk. Set while rootKeyRewrap
	// is held, so no persist lands between the write and this.
	b.adoptedTarget.Store(target.id)
	b.rootKeyAdopted.Store(true)

	if !keepRecovery {
		// The commit is durable; the marker keeps the stale recovery keys
		// unusable if this delete fails, and the next settle retries it.
		if err := b.settleRecoveryDeletionLocked(ctx); err != nil {
			b.logger.Warn("encryption migration committed but could not delete the stale recovery keys yet; they stay unusable and the next unseal deletes them",
				"path", b.config.RootKeyPath, "error", err.Error())
		}
	}

	if targetStrategy == StrategyShamir {
		if shamirStrategy := target.ShamirStrategy(); shamirStrategy != nil {
			b.setStrategy(StrategyShamir, shamirStrategy)
			b.SetShamirConfig(b.shamirConfigFor(shamirStrategy.Threshold(), shamirStrategy.TotalShares()))
		}
	}

	// Transition the in-memory active strategy so Status() reflects the keyed
	// strategy immediately; the durable transition is the blob above.
	b.activeStrategy.Store(targetStrategy)

	// Refresh the initialization metadata timestamp (the keyed barrier is, for
	// audit purposes, newly established at migration time).
	if err := b.persistMetadata(ctx, barrierMetadata{InitializedAt: time.Now().UTC()}); err != nil {
		return err
	}

	emitAudit(b.config.AuditLogger, "enable_encryption", "barrier", b.config.RootKeyPath,
		"allow", map[string]string{"from": string(sourceStrategy), "to": string(targetStrategy)})
	return nil
}

// rootKeyUnchangedBy reports whether target holds b's own root key, so
// adopting target's key leaves b's recovery keys valid: target was opened by
// b.ReopenKeyed over b's canonical blob before b adopted any other key, and b
// has adopted none since (a target reopened before an earlier adoption holds
// the key that adoption replaced, not the one the recovery keys wrap). Every
// other target, a minted sibling (MintKeyedSibling, MintKeyedShamirSibling)
// above all, holds a freshly generated key. It reads no key material: the
// adoption may run inside a persister that holds b's barrier lock.
func (b *StorageBarrier) rootKeyUnchangedBy(target *StorageBarrier) bool {
	return target.reopenedFrom != 0 && target.reopenedFrom == b.id && !b.rootKeyAdopted.Load()
}

// deleteRecoveryKeysForAdoption deletes b's recovery keys during an
// AdoptMigratedRootKey that installs a new root key, and says so to the
// operator: a warning in the log and a recovery_keys_deleted audit event,
// written when the keys go, so a migration that fails after this point
// still leaves the record that recovery keys must be generated again.
func (b *StorageBarrier) deleteRecoveryKeysForAdoption(ctx context.Context, from, to StrategyID) error {
	had, err := b.base.Exists(ctx, b.wrappedKeyPath(DomainRecovery))
	if err != nil {
		return err
	}
	if err := b.base.Delete(ctx, b.wrappedKeyPath(DomainRecovery)); err != nil && !isSecretNotFound(err) {
		return err
	}
	b.destroyDomainRounds(DomainRecovery)
	if !had {
		return nil
	}
	b.logger.Warn("encryption migration deleted the recovery keys: they wrap the root key it replaces; generate recovery keys again",
		"from", string(from), "to", string(to))
	emitAudit(b.config.AuditLogger, "recovery_keys_deleted", "barrier", b.config.RootKeyPath,
		"allow", map[string]string{"from": string(from), "to": string(to), "reason": "root key replaced by encryption migration"})
	return nil
}

// recoveryDeletionPendingSuffix is the sibling suffix of the marker an
// adoption writes before it commits a new root key over recovery keys that
// wrap the old one (see markRecoveryDeletionPending).
const recoveryDeletionPendingSuffix = ".recovery.delete-pending"

// recoveryDeletionPending is the marker's content. Before is the SHA-256 of
// the canonical root-key blob the adoption replaces: while the canonical
// blob still hashes to it the commit has not happened and the recovery keys
// still open the key in force; any other canonical blob (the committed one,
// or one a later rotation wrote over it) means they wrap a replaced key.
type recoveryDeletionPending struct {
	Before string     `json:"before"`
	From   StrategyID `json:"from"`
	To     StrategyID `json:"to"`
}

func (b *StorageBarrier) recoveryDeletionPendingPath() string {
	return b.config.RootKeyPath + recoveryDeletionPendingSuffix
}

// canonicalRootKeyDigest returns the hex SHA-256 of the canonical root-key
// blob, or "" when there is none.
func (b *StorageBarrier) canonicalRootKeyDigest(ctx context.Context) (string, error) {
	blob, err := b.base.Get(ctx, b.config.RootKeyPath)
	if err != nil {
		if isSecretNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("read the canonical root-key blob %q: %w", b.config.RootKeyPath, err)
	}
	sum := sha256.Sum256(blob)
	return hex.EncodeToString(sum[:]), nil
}

// markRecoveryDeletionPending durably records, before an adoption commits,
// that b's recovery keys are to be deleted once the canonical blob changes.
func (b *StorageBarrier) markRecoveryDeletionPending(ctx context.Context, from, to StrategyID) error {
	before, err := b.canonicalRootKeyDigest(ctx)
	if err != nil {
		return err
	}
	marker, err := json.Marshal(recoveryDeletionPending{Before: before, From: from, To: to})
	if err != nil {
		return err
	}
	if err := b.base.Put(ctx, b.recoveryDeletionPendingPath(), marker); err != nil {
		return fmt.Errorf("write the recovery-key deletion marker %q: %w", b.recoveryDeletionPendingPath(), err)
	}
	return nil
}

// pendingRecoveryDeletion reads the marker. It returns nil when there is
// none, and stale when the recovery keys wrap a replaced root key: the
// canonical blob no longer hashes to the marker's Before, or the marker
// cannot be decoded (fail closed: the keys are treated as replaced).
func (b *StorageBarrier) pendingRecoveryDeletion(ctx context.Context) (marker *recoveryDeletionPending, stale bool, err error) {
	path := b.recoveryDeletionPendingPath()
	exists, err := b.base.Exists(ctx, path)
	if err != nil {
		return nil, false, fmt.Errorf("check the recovery-key deletion marker %q: %w", path, err)
	}
	if !exists {
		return nil, false, nil
	}
	raw, err := b.base.Get(ctx, path)
	if err != nil {
		if isSecretNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read the recovery-key deletion marker %q: %w", path, err)
	}
	marker = &recoveryDeletionPending{}
	if jerr := json.Unmarshal(raw, marker); jerr != nil {
		return marker, true, nil
	}
	current, err := b.canonicalRootKeyDigest(ctx)
	if err != nil {
		return nil, false, err
	}
	return marker, marker.Before == "" || current != marker.Before, nil
}

// settleRecoveryDeletionLocked resolves a pending-deletion marker: it
// deletes the recovery keys when they wrap a replaced root key, then the
// marker. The caller holds rootKeyRewrap, so no adoption is mid-commit.
func (b *StorageBarrier) settleRecoveryDeletionLocked(ctx context.Context) error {
	marker, stale, err := b.pendingRecoveryDeletion(ctx)
	if err != nil || marker == nil {
		return err
	}
	if stale {
		if err := b.deleteRecoveryKeysForAdoption(ctx, marker.From, marker.To); err != nil {
			return fmt.Errorf("delete the recovery keys a committed migration replaced: %w", err)
		}
	}
	if err := b.base.Delete(ctx, b.recoveryDeletionPendingPath()); err != nil && !isSecretNotFound(err) {
		return fmt.Errorf("delete the recovery-key deletion marker %q: %w", b.recoveryDeletionPendingPath(), err)
	}
	return nil
}

// recoveryKeysReplaced reports whether a pending-deletion marker says b's
// recovery keys wrap a replaced root key, so they must be treated as absent.
// It settles the marker when rootKeyRewrap is free; when it is held (an
// adoption, unseal or root-key rewrite is running) the answer alone is
// returned and a later settle deletes them.
func (b *StorageBarrier) recoveryKeysReplaced(ctx context.Context) (bool, error) {
	marker, stale, err := b.pendingRecoveryDeletion(ctx)
	if err != nil || marker == nil || !stale {
		return false, err
	}
	if b.rootKeyRewrap.TryLock() {
		defer b.rootKeyRewrap.Unlock()
		if err := b.settleRecoveryDeletionLocked(ctx); err != nil {
			b.logger.Warn("could not delete recovery keys a committed migration replaced; they stay unusable",
				"path", b.config.RootKeyPath, "error", err.Error())
		}
	}
	return true, nil
}

// shamirConfigFor returns a threshold-of-total Shamir configuration that keeps
// this barrier's configured quorum lifetime, so a migration that installs a
// new scheme does not silently reset the operator's seal.share_ttl.
func (b *StorageBarrier) shamirConfigFor(threshold, total int) *ShamirConfig {
	cfg := &ShamirConfig{Threshold: threshold, TotalShares: total}
	if existing := b.shamirConfig(); existing != nil {
		cfg.QuorumTTL = existing.QuorumTTL
	}
	return cfg
}
