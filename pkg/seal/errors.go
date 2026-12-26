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
	"errors"
	"fmt"
	"strconv"
	"strings"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
)

var (
	// ErrSealed is returned when an operation is attempted on a sealed barrier.
	// It is quiesce.ErrSealed, declared there so that the stores this
	// package's tests open (pkg/storage/file) can name it without importing
	// pkg/seal.
	ErrSealed = quiesce.ErrSealed

	// ErrBarrierSealed is go-quicraft's sentinel for a data-path read or
	// write that met its sealed EpochBarrier. A node re-sealed at runtime
	// returns it from every store read, including the user and role lookups
	// authentication depends on, until UnsealedC fires. It is a distinct
	// value from ErrSealed, so every classifier names both.
	ErrBarrierSealed = quicraftseal.ErrBarrierSealed

	// ErrAlreadyUnsealed is returned when attempting to unseal a barrier that
	// is already in the unsealed state.
	ErrAlreadyUnsealed = errors.New("qrdb/seal: barrier is already unsealed")

	// ErrAlreadyInitialized is returned when Initialize is called on a barrier
	// that has already been initialized with a root key.
	ErrAlreadyInitialized = errors.New("qrdb/seal: barrier already initialized")

	// ErrRestartRequired is returned by every initialization of a barrier
	// whose earlier initialization failed and was rolled back. The rollback
	// returns storage and status to uninitialized, but the in-memory epoch
	// barrier cannot leave the initialized state within the process, so the
	// node must be restarted before the barrier is initialized again.
	ErrRestartRequired = errors.New("qrdb/seal: a failed initialization was rolled back; restart the node before initializing again")

	// ErrNotInitialized is returned when Unseal is called on a barrier that
	// has not been initialized. Call Initialize first.
	ErrNotInitialized = errors.New("qrdb/seal: barrier not initialized")

	// ErrInvalidCredentials is returned when the provided credentials fail to
	// unseal the root key (wrong password, wrong token, etc).
	ErrInvalidCredentials = errors.New("qrdb/seal: invalid credentials")

	// ErrCredentialMismatch is returned by VerifyCredentials when the
	// supplied credentials do not unseal the same root key the barrier
	// already holds unsealed in memory. Distinct from ErrInvalidCredentials
	// (which Unseal returns when the barrier is still sealed): this is the
	// check for a caller re-presenting a credential against a barrier that
	// is ALREADY unsealed, so there is a live key to compare against.
	ErrCredentialMismatch = errors.New("qrdb/seal: supplied credentials do not match the barrier's current key")

	// ErrPassphraseChangeConflict is returned by ChangePassword when the
	// persisted root-key blob changed between the check of the current
	// passphrase and the guarded write of the re-wrapped one: a rotation,
	// rekey or second passphrase change landed first. Nothing was written;
	// the caller retries against the new state.
	ErrPassphraseChangeConflict = errors.New("qrdb/seal: root key blob changed during the passphrase change; nothing was written")

	// ErrRootKeyWriteInProgress is returned when the persisted root-key blob
	// is being rewritten (a passphrase change, a share redistribution's
	// record of its Shamir parameters, or a migration's adoption of its
	// target's key, between its write and the live barrier's adoption of the
	// new state) and another write of it is refused rather than interleaved:
	// a second passphrase change, or a rotation, purge or backoff write
	// go-quicraft makes through the barrier's state persister. Nothing was
	// written or committed; the caller retries once the rewrite has
	// finished, and go-quicraft's scheduled rotation does so on its next tick.
	ErrRootKeyWriteInProgress = errors.New("qrdb/seal: the root key blob is being re-wrapped; nothing was written")

	// ErrRootKeyAdopted is returned by the state persister of a barrier whose
	// root key a migration target has replaced (AdoptMigratedRootKey): its
	// live state wraps a key the canonical blob no longer names, and writing
	// it would undo the migration. Nothing was written; the caller reopens
	// the keyed barrier (ReopenKeyed) and works through that one.
	ErrRootKeyAdopted = errors.New("qrdb/seal: the root key was adopted by a migration target; this barrier no longer persists it")

	// ErrDecryptionFailed is returned when an unseal decryption operation
	// fails, typically because the supplied passphrase is wrong (the AEAD tag
	// fails to verify). It is wrapped by go-quicraft's *UnsealError, so
	// errors.Is matches through the wrapper. A wrong passphrase is
	// client-supplied bad credential material, not a server fault.
	ErrDecryptionFailed = quicraftseal.ErrDecryptionFailed

	// ErrNoAvailableStrategy is returned when no registered sealing strategy
	// reports itself as available.
	ErrNoAvailableStrategy = errors.New("qrdb/seal: no available sealing strategy")

	// ErrNoStrategySpecified is returned when strategy selection is attempted
	// but no PreferenceOrder was configured. There is no implicit default —
	// the caller must explicitly specify which strategy to use.
	ErrNoStrategySpecified = errors.New("qrdb/seal: no sealing strategy specified (explicit selection required)")

	// ErrStrategyNotFound is returned when a requested strategy ID is not
	// registered with the barrier.
	ErrStrategyNotFound = errors.New("qrdb/seal: requested strategy not registered")

	// ErrStrategyMismatch is returned when attempting to unseal data with a
	// different strategy than the one that sealed it.
	ErrStrategyMismatch = errors.New("qrdb/seal: sealed with different strategy than requested")

	// ErrCorruptRootKey is returned when the root key blob stored in the
	// backend fails to deserialize or has an unexpected format.
	ErrCorruptRootKey = errors.New("qrdb/seal: root key blob corrupted")

	// ErrMigrationInvalidTarget is returned when an encryption migration
	// requests a target strategy that is not a valid migration destination
	// (e.g. migrating to "none", or to the same strategy already in effect).
	ErrMigrationInvalidTarget = errors.New("qrdb/seal: invalid migration target strategy")

	// ErrMigrationSourceNotNone is returned when an enable-encryption migration
	// is attempted on a barrier whose active strategy is not a credential-free
	// source. Valid sources are StrategyNone (plaintext) and StrategySystemBarrier
	// (auto-unseal; the tenant root key is wrapped by the system barrier).
	// User-credential-bound strategies (passphrase, Shamir) are not a valid
	// migration source; changing between keyed strategies is a rekey/re-provision,
	// not this migration path.
	ErrMigrationSourceNotNone = errors.New("qrdb/seal: encryption migration requires a credential-free source barrier (none or system-barrier)")

	// ErrMigrationInvalidMechanism is returned when an unknown re-encryption
	// mechanism is requested.
	ErrMigrationInvalidMechanism = errors.New("qrdb/seal: invalid migration mechanism")

	// ErrMigrationInvalidAvailability is returned when an unknown availability
	// mode is requested.
	ErrMigrationInvalidAvailability = errors.New("qrdb/seal: invalid migration availability mode")

	// ErrMigrationInProgress is returned when a migration is started while a
	// prior migration journal is still present in a non-terminal phase.
	ErrMigrationInProgress = errors.New("qrdb/seal: an encryption migration is already in progress")

	// ErrMigrationStagingOutstanding is returned by BeginMigration when the
	// previous migration failed and its journal still records staging copies
	// its rollback could not remove: the journal is kept until they are.
	ErrMigrationStagingOutstanding = errors.New("qrdb/seal: a failed encryption migration still records staging copies to remove")

	// ErrMigrationRecordMismatch is returned when a barrier record a migration
	// re-encrypted into its staging keyspace is missing there or does not
	// decrypt to the source record's plaintext.
	ErrMigrationRecordMismatch = errors.New("qrdb/seal: migrated barrier record does not match its source")

	// ErrNilSealedData is returned when a nil SealedData pointer is passed
	// to an unseal operation.
	ErrNilSealedData = quicraftseal.ErrNilSealedData

	// ErrEncryptorNotAvailable is returned when the barrier's encryptor
	// is not available (barrier not unsealed or encryptor not initialized).
	ErrEncryptorNotAvailable = errors.New("qrdb/seal: encryptor not available")

	// ErrHardwareEncryptorRequired is returned when GetMasterKey is called
	// on a hardware-backed strategy that keeps keys in hardware.
	ErrHardwareEncryptorRequired = errors.New("qrdb/seal: master key not exportable from hardware-backed strategy")

	// ErrShamirNotConfigured is returned when a Shamir operation is attempted
	// on a barrier that does not have Shamir secret sharing configured.
	ErrShamirNotConfigured = errors.New("qrdb/seal: shamir not configured")

	// ErrShamirUnsealRequiresQuorum is returned by the Shamir strategy's
	// credential-style UnsealRootKey. Shamir shares are NEVER persisted
	// server-side in plaintext: each is sealed to its holder and held in
	// memory only during a quorum round. A Shamir barrier must therefore be
	// unsealed by a quorum of authenticated share holders (SubmitHolderShare),
	// not the sealing strategy; there is no disk auto-unseal path.
	ErrShamirUnsealRequiresQuorum = errors.New("qrdb/seal: shamir barrier must be unsealed by a share-holder quorum, not a credential")

	// ErrShamirInitializeRequiresHolders is returned when a Shamir barrier is
	// initialized through a credential entry point (Initialize,
	// InitializeWithStrategy). Those would leave a barrier with no wrapped
	// key and no roster, which could never be unsealed once sealed. A Shamir
	// barrier is initialized only by InitializeShamir, over its enrolled
	// share holders.
	ErrShamirInitializeRequiresHolders = errors.New("qrdb/seal: a shamir barrier is initialized over its enrolled share holders (InitializeShamir), not with a credential")

	// ErrShamirThresholdInvalid is returned when the Shamir threshold is less
	// than 2 or greater than the total number of shares.
	ErrShamirThresholdInvalid = quicraftseal.ErrShamirThresholdInvalid

	// ErrShamirDuplicateShare is returned when a share that has already been
	// submitted is submitted again to the quorum accumulator.
	ErrShamirDuplicateShare = errors.New("qrdb/seal: duplicate share submitted")

	// ErrShamirQuorumExpired is returned when the quorum TTL has elapsed and
	// all accumulated shares have been discarded.
	ErrShamirQuorumExpired = errors.New("qrdb/seal: quorum TTL expired, submit shares again")

	// ErrShamirQuorumIncomplete is returned when not enough shares have been
	// provided to meet the reconstruction threshold.
	ErrShamirQuorumIncomplete = quicraftseal.ErrShamirQuorumIncomplete

	// ErrShamirCombineFailed is returned when the Shamir combine operation
	// fails to reconstruct the secret from the provided shares.
	ErrShamirCombineFailed = quicraftseal.ErrShamirCombineFailed

	// ErrShamirShareNotFound is returned when a requested Shamir share does
	// not exist in storage.
	ErrShamirShareNotFound = quicraftseal.ErrShamirShareNotFound

	// ErrShamirVerificationFailed is returned when share verification detects
	// inconsistent or corrupted shares.
	ErrShamirVerificationFailed = quicraftseal.ErrShamirVerificationFailed

	// ErrShamirNoSharesFound is returned when no shares exist in storage.
	ErrShamirNoSharesFound = quicraftseal.ErrShamirNoSharesFound

	// ErrShamirStorageFailed is returned when a share storage operation fails.
	ErrShamirStorageFailed = quicraftseal.ErrShamirStorageFailed

	// ErrShamirNilStorage is returned when a nil storage backend is provided
	// to the Shamir strategy constructor.
	ErrShamirNilStorage = quicraftseal.ErrShamirNilStorage

	// ErrShamirSplitFailed is returned when the Shamir secret splitting
	// operation fails.
	ErrShamirSplitFailed = quicraftseal.ErrShamirSplitFailed

	// ErrShamirSerializationFailed is returned when JSON serialization or
	// deserialization of a Shamir share fails.
	ErrShamirSerializationFailed = quicraftseal.ErrShamirSerializationFailed

	// ErrNilSealedBackend is returned when a nil sealed backend is provided.
	ErrNilSealedBackend = errors.New("qrdb/seal: sealed backend must not be nil")

	// ErrSecretNotFound is returned when a named secret is not found.
	ErrSecretNotFound = errors.New("qrdb/seal: secret not found")

	// ErrInvalidSecretName is returned when a seal-store secret name is not
	// one opaque path segment.
	ErrInvalidSecretName = errors.New(`qrdb/seal: secret name must not be empty, "." or "..", and must not contain '/', '\' or control characters`)

	// ErrResealFailed is returned when re-sealing a secret fails.
	ErrResealFailed = errors.New("qrdb/seal: reseal failed")

	// ErrRootTokenVerificationFailed is returned when the reconstructed
	// secret from Shamir shares does not produce a valid DEK.
	ErrRootTokenVerificationFailed = errors.New("qrdb/seal: root token share verification failed")

	// ErrTenantNotFound is returned when a requested tenant ID is not
	// registered in the barrier registry.
	ErrTenantNotFound = errors.New("qrdb/seal: tenant not found")

	// ErrTenantAlreadyExists is returned when attempting to register a
	// tenant that is already registered in the barrier registry.
	ErrTenantAlreadyExists = errors.New("qrdb/seal: tenant already exists")

	// ErrEmptyTenantID is returned when an empty tenant ID is provided
	// to a tenant barrier operation.
	ErrEmptyTenantID = errors.New("qrdb/seal: tenant ID must not be empty")

	// ErrNilSystemBarrier is returned when a nil system barrier is provided
	// to the barrier registry or tenant barrier constructor.
	ErrNilSystemBarrier = errors.New("qrdb/seal: system barrier must not be nil")

	// ErrTenantSealed is returned when an operation is attempted on a
	// sealed tenant barrier.
	ErrTenantSealed = errors.New("qrdb/seal: tenant barrier is sealed")

	// ErrTenantAlreadyInitialized is returned when Initialize is called
	// on a tenant barrier that already has a root key.
	ErrTenantAlreadyInitialized = errors.New("qrdb/seal: tenant barrier already initialized")

	// ErrTenantNotInitialized is returned when Unseal is called on a
	// tenant barrier that has not been initialized.
	ErrTenantNotInitialized = errors.New("qrdb/seal: tenant barrier not initialized")

	// ErrTenantAlreadyUnsealed is returned when Unseal is called on a
	// tenant barrier that is already unsealed.
	ErrTenantAlreadyUnsealed = errors.New("qrdb/seal: tenant barrier is already unsealed")

	// ErrNoStrategy is returned when a tenant is registered without a
	// sealing strategy.
	ErrNoStrategy = errors.New("qrdb/seal: sealing strategy is required")

	// ErrNilStorageBackend is returned when a nil storage backend is
	// provided to the tenant barrier constructor.
	ErrNilStorageBackend = errors.New("qrdb/seal: storage backend must not be nil")

	// ErrNilTenantBarrier is returned when a nil tenant barrier is provided
	// to NewTenantBarrierKVStore.
	ErrNilTenantBarrier = errors.New("qrdb/seal: tenant barrier must not be nil")

	// ErrInvalidPassphrase is returned when an empty password is provided
	// to ChangePassword.
	ErrInvalidPassphrase = errors.New("qrdb/seal: passphrase must not be empty")

	// ErrPassphraseStrategyNotSoftware is returned by ChangePassword when the
	// strategy registered under StrategyPassphrase does not report its KDF
	// parameters -- that is, does not satisfy KDFDescriber. A password change
	// re-seals under a replacement built from the current strategy's KDF
	// version and work factor; a strategy that cannot report them is a
	// composition error, and re-sealing under library defaults instead would
	// be the silent work-factor reset #156 removed.
	//
	// The name is kept for compatibility: a strategy composing a software one
	// now satisfies KDFDescriber and is accepted, so "not software" describes
	// the common cause rather than the test.
	ErrPassphraseStrategyNotSoftware = errors.New("qrdb/seal: passphrase strategy does not report its KDF parameters; cannot preserve them")

	// ErrSealStoreSecretNotFound is returned when a named secret does
	// not exist in the seal store.
	ErrSealStoreSecretNotFound = errors.New("qrdb/seal: sealstore secret not found")

	// ErrSealStoreBarrierSealed is returned when a seal store operation
	// is attempted while the underlying barrier is sealed.
	ErrSealStoreBarrierSealed = errors.New("qrdb/seal: sealstore barrier is sealed")

	// ErrShamirBarrierRequiresQuorum is returned when a single-admin seal is
	// attempted on a Shamir-protected barrier. A seal quorum of share holders
	// (SubmitHolderShare with OpSeal) seals it instead.
	ErrShamirBarrierRequiresQuorum = errors.New("seal: shamir barrier requires a seal quorum of share holders")

	// ErrCeremonyDistributorNotConfigured is returned when an operation
	// requires a CeremonyDistributor but none has been set on the barrier.
	ErrCeremonyDistributorNotConfigured = errors.New("seal: ceremony distributor not configured")

	// ErrWrappedRootKeyCorrupt is returned when the wrapped root key blob
	// (the root key AEAD-encrypted under the current unseal key) fails to
	// deserialize or has an unexpected format.
	ErrWrappedRootKeyCorrupt = errors.New("qrdb/seal: wrapped root key blob corrupted")

	// ErrUnsealKeyMismatch is returned when the unseal key reconstructed from
	// Shamir shares fails to decrypt the wrapped root key. The submitted
	// shares are wrong, or they were revoked by a prior rekey.
	ErrUnsealKeyMismatch = errors.New("qrdb/seal: reconstructed unseal key failed to decrypt the wrapped root key (wrong shares, or shares revoked by a prior rekey)")

	// ErrPoolNotConfigured is returned by RegisterTenant when called
	// with a nil StorageBackend on a registry that has no volume
	// allocator/resolver attached. Callers must either supply a backend
	// explicitly or configure the registry with WithVolumeAllocator and
	// WithVolumeResolver.
	ErrPoolNotConfigured = errors.New("qrdb/seal: volume pool not configured on barrier registry")

	// ErrPerTenantRegistryNotConfigured is returned by RegisterTenant
	// when called with a nil StorageBackend on a registry that has no
	// PerTenantRegistry attached. It must be configured for the
	// pooled-tenant flow to work.
	ErrPerTenantRegistryNotConfigured = errors.New("qrdb/seal: per-tenant pebble registry not configured")

	// ErrTenantPathEscapesPool is returned when a tenant id, used as a
	// path segment under a volume-pool root, resolves outside that root
	// (path traversal, e.g. a "../.." component). The tenant service
	// rejects such ids at creation; this is the fail-closed defense at
	// the filesystem sink.
	ErrTenantPathEscapesPool = errors.New("qrdb/seal: tenant path escapes volume pool root")

	// ErrMoveStepInvalid is returned by RunMoveCopyStep when it is called
	// without a node ID or without a destination pool name.
	ErrMoveStepInvalid = errors.New("qrdb/seal: move step needs a node ID and a destination pool")

	// ErrMoveSamePool is returned by RunMoveCopyStep when the destination
	// pool is the pool the tenant's assignment already names.
	ErrMoveSamePool = errors.New("qrdb/seal: move destination pool is the tenant's current pool")

	// ErrMoveTenantOpen is returned by RunMoveCopyStep when this registry
	// still holds a barrier for the tenant: the step copies a closed
	// replica directory, so the caller closes the tenant first.
	ErrMoveTenantOpen = errors.New("qrdb/seal: tenant must be closed on this node before its move step")

	// --- Sealed-blob import seam (self-managed tenant Raft replicas) ---.

	// ErrImportSealedBlobNil is returned when a nil blob is passed to
	// ImportSealedBlob.
	ErrImportSealedBlobNil = errors.New("qrdb/seal: sealed blob must not be nil")

	// ErrImportSealedBlobInvalid is returned when the blob passed to
	// ImportSealedBlob cannot be unmarshalled to a structurally valid
	// SealedRootKey (missing epoch, wrong salt length, epoch absent from
	// KnownEpochs, or malformed JSON).
	ErrImportSealedBlobInvalid = errors.New("qrdb/seal: sealed blob is not a valid sealed root key")

	// ErrImportSealedBlobShamir is returned when the blob passed to
	// ImportSealedBlob is a Shamir root key. A Shamir key unwraps only through
	// the wrapped-key and holder-roster records of the node that generated it,
	// which a blob does not carry; every Shamir replica keys itself at its
	// holders' first quorum instead (ArmShamir), and an imported blob would
	// block that.
	ErrImportSealedBlobShamir = errors.New("qrdb/seal: a shamir sealed blob is never imported; the replica keys itself through ArmShamir")
)

// GetError is returned when a barrier Get operation fails during decryption.
type GetError struct {
	Key string
	Err error
}

// Error returns a human-readable description of the get failure.
func (e *GetError) Error() string {
	return fmt.Sprintf("qrdb/seal: get failed for key %q: %v", e.Key, e.Err)
}

// Unwrap returns the underlying error.
func (e *GetError) Unwrap() error {
	return e.Err
}

// PutError is returned when a barrier Put operation fails during encryption.
type PutError struct {
	Key string
	Err error
}

// Error returns a human-readable description of the put failure.
func (e *PutError) Error() string {
	return fmt.Sprintf("qrdb/seal: put failed for key %q: %v", e.Key, e.Err)
}

// Unwrap returns the underlying error.
func (e *PutError) Unwrap() error {
	return e.Err
}

// SealStoreError is returned when a seal store operation fails.
type SealStoreError struct {
	Op  string // operation name (put, get, delete, list, reseal, status)
	Key string // secret name (empty for list/status)
	Err error  // underlying error
}

// Error returns a human-readable description of the seal store failure.
func (e *SealStoreError) Error() string {
	if e.Key != "" {
		return "sealstore: " + e.Op + " " + e.Key + ": " + e.Err.Error()
	}
	return "sealstore: " + e.Op + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *SealStoreError) Unwrap() error { return e.Err }

// ShamirError wraps a Shamir sentinel (such as ErrShamirSplitFailed or
// ErrShamirCombineFailed) or ErrCorruptRootKey together with the low-level
// cause returned by the secret-sharing library. It preserves errors.Is
// against the sentinel while surfacing the underlying detail, replacing the
// inline "%w: %v" sentinel-wrapping idiom.
type ShamirError struct {
	// Sentinel is the wrapped seal sentinel; errors.Is matches against it.
	Sentinel error
	// Op is an optional sub-operation that failed (e.g. "seal share",
	// "open share"). It may be empty.
	Op string
	// Cause is the underlying error from the secret-sharing library.
	Cause error
}

// Error returns the sentinel message followed by the optional sub-operation
// and the underlying cause.
func (e *ShamirError) Error() string {
	msg := e.Sentinel.Error()
	if e.Op != "" {
		msg += ": " + e.Op
	}
	if e.Cause != nil {
		msg += ": " + e.Cause.Error()
	}
	return msg
}

// Unwrap returns the wrapped sentinel so errors.Is(err, sentinel) succeeds,
// matching the original inline "%w" sentinel wrapping.
func (e *ShamirError) Unwrap() error { return e.Sentinel }

// DataRootMountMissingError is returned by ReattachVolumeTenant (the boot
// re-attach path) when a tenant's persisted barrier store is absent at the
// recorded DataRoot. The record was written on a prior run, so the barrier
// Pebble directory ({dataRoot}/barrier) MUST already exist; when it does not —
// typically because the operator's dedicated disk/mount is not mounted at boot
// — re-attach fails closed with this error rather than silently opening a
// fresh, empty barrier on the underlying root filesystem (a fail-open
// availability and data-confusion hazard).
type DataRootMountMissingError struct {
	TenantID    string
	BarrierPath string
	Err         error
}

// Error returns a human-readable description of the missing-mount failure.
func (e *DataRootMountMissingError) Error() string {
	subject := "qrdb/seal: tenant barrier store"
	if e.TenantID != "" {
		subject = "qrdb/seal: tenant " + e.TenantID + " barrier store"
	}
	msg := subject + " " + e.BarrierPath +
		" is absent on re-attach (dedicated mount not present?); refusing to create a fresh empty barrier"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying error, if any.
func (e *DataRootMountMissingError) Unwrap() error { return e.Err }

// MigrationRecoveryError is returned by RegisterVolumeTenant when the
// configured MigrationRecoverer fails to reconcile an interrupted encryption
// migration recorded in the tenant's journal. Registration fails closed: the
// barrier must not be built over half-swapped stores or an unreconciled root
// key.
type MigrationRecoveryError struct {
	TenantID string
	Err      error
}

// Error returns a human-readable description of the recovery failure.
func (e *MigrationRecoveryError) Error() string {
	return "qrdb/seal: migration recovery for tenant " + e.TenantID + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *MigrationRecoveryError) Unwrap() error { return e.Err }

// TenantStoreCloseError is returned by DestroyTenant when the tenant's
// per-tenant Pebble could not be closed. The destroy stops there rather than
// continuing: removing a directory whose files are still open would unlink
// them from under a live handle, and the caller can retry once the store is
// quiescent.
type TenantStoreCloseError struct {
	TenantID string
	Err      error
}

// Error returns a human-readable description of the close failure.
func (e *TenantStoreCloseError) Error() string {
	return "qrdb/seal: close tenant store for " + e.TenantID + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *TenantStoreCloseError) Unwrap() error { return e.Err }

// TenantRecordDeleteError is returned by DestroyTenant when one of the
// durable records that would RESTORE a tenant barrier at boot -- its DataRoot
// record or its volume-pool slot assignment -- could not be removed. Leaving
// either behind resurrects a deleted tenant's barrier on the next restart, so
// the failure is reported rather than logged.
type TenantRecordDeleteError struct {
	TenantID string
	// Record names which record failed: "tenant-root" or "slot-assignment".
	Record string
	Err    error
}

// Error returns a human-readable description of the record-delete failure.
func (e *TenantRecordDeleteError) Error() string {
	return "qrdb/seal: delete " + e.Record + " record for tenant " + e.TenantID + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *TenantRecordDeleteError) Unwrap() error { return e.Err }

// TenantDataRootRemoveError is returned by DestroyTenant when the tenant's
// dedicated DataRoot could not be removed from disk.
//
// State when it is returned: the tenant's in-memory barrier has been released
// and its per-tenant store closed, but the durable records that name the
// DataRoot -- the tenant-root record and the slot assignment -- are
// deliberately still in place. Those records are how a retried DestroyTenant,
// or the deleted-tenant reconcile, finds the directory again, so re-issuing
// the call finishes the removal. A DataRoot that is a mount point is not a
// cause of this error: once its contents are removed, a mount point that
// refuses its own rmdir counts as reclaimed (see RemoveDataRoot).
type TenantDataRootRemoveError struct {
	TenantID string
	DataRoot string
	Err      error
}

// Error returns a human-readable description of the removal failure.
func (e *TenantDataRootRemoveError) Error() string {
	return "qrdb/seal: remove data root " + e.DataRoot + " for tenant " + e.TenantID + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *TenantDataRootRemoveError) Unwrap() error { return e.Err }

// UnprotectedDecryptError is returned when an AEAD opened the wrapped root key
// into memory it allocated itself rather than into the protected buffer it was
// handed. The plaintext is wiped and refused: accepting it would put the
// barrier root key in ordinary, collectable heap memory, which is the exposure
// decrypting in place exists to prevent.
type UnprotectedDecryptError struct{}

// Error returns a human-readable description.
func (e *UnprotectedDecryptError) Error() string {
	return "seal: the AEAD did not decrypt the root key in place into protected memory"
}

// DataRootOutsideLocalRootsError refuses to remove a directory that is not
// strictly inside one of this node's own volume-pool paths, compared both as
// given and with every symbolic link resolved. Removal acts only on this
// node's pool, so a path outside it -- however it was obtained, and wherever a
// link inside the pool points -- is never deleted.
type DataRootOutsideLocalRootsError struct {
	DataRoot string
	// Err, when set, is why the path could not be resolved.
	Err error
}

// Error returns a human-readable description.
func (e *DataRootOutsideLocalRootsError) Error() string {
	msg := "qrdb/seal: refusing to remove " + e.DataRoot +
		": it is not inside one of this node's own volume-pool paths"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns why the path could not be resolved, if that is the reason.
func (e *DataRootOutsideLocalRootsError) Unwrap() error { return e.Err }

// PoolsUnresolvedError refuses a barrier registration, or an isolation change
// to barrier, on a node none of whose open volume pools resolves (every
// volume locked, say): no pool can hold the tenant's barrier, the node's
// configuration refuses it. It is ErrPoolNotConfigured (errors.Is), and
// Err keeps why each pool failed, joined, so neither the refusal nor its
// cause is lost (go-qrdb#2108). Error() names only the pools, never Err's
// message: a resolver's failure can embed a node-local mount path (an
// os.PathError), and REST and gRPC put Error() on the wire. Err stays
// reachable through Unwrap, and the registry logs it locally.
type PoolsUnresolvedError struct {
	// Pools names the pools this node lists, none of which resolved.
	Pools []string
	// Err is each pool's own resolution failure, joined.
	Err error
}

// Error returns a human-readable description.
func (e *PoolsUnresolvedError) Error() string {
	msg := ErrPoolNotConfigured.Error() + ": no volume pool on this node resolves"
	if len(e.Pools) > 0 {
		named := make([]string, len(e.Pools))
		for i, pool := range e.Pools {
			named[i] = "pool " + strconv.Quote(pool)
		}
		msg += " (" + strings.Join(named, ", ") + ")"
	}
	return msg
}

// Unwrap returns ErrPoolNotConfigured and, when set, the pools' own failures.
func (e *PoolsUnresolvedError) Unwrap() []error {
	if e.Err == nil {
		return []error{ErrPoolNotConfigured}
	}
	return []error{ErrPoolNotConfigured, e.Err}
}

// PlacementPoolUnavailableError is a tenant's placement pool that will not
// resolve on this node, as the registry answers it to a caller: Error()
// names only the pool and the node, never the resolver's cause, which can
// embed a node-local mount path (an os.PathError) that REST and gRPC would
// otherwise put on the wire. Err is the resolver's own error, the
// *volume.PoolUnavailableError with its cause, kept through Unwrap so the
// refusal still classifies as that pool's 503 and the cause reaches the
// server log (go-qrdb#2108).
type PlacementPoolUnavailableError struct {
	// Pool names the pool that did not resolve.
	Pool string
	// NodeID names the node it did not resolve on.
	NodeID string
	// Err is the resolver's error, cause included.
	Err error
}

// Error returns a human-readable description naming the pool and node only.
func (e *PlacementPoolUnavailableError) Error() string {
	return "volume: pool " + strconv.Quote(e.Pool) + " is unavailable on node " + strconv.Quote(e.NodeID)
}

// Unwrap returns the resolver's error.
func (e *PlacementPoolUnavailableError) Unwrap() error { return e.Err }

// TenantPathIsSymlinkError refuses a tenant directory operation (create,
// open, reattach or delete) because the tenant's path under its pool root
// is a symlink, or its fully symlink-resolved location does not land
// EXACTLY at resolvedRoot/<Assignment.Path>. A pool root is validated once
// at volume-open time (pkg/volume's "dir" provider), but the TENANT
// directory under it is created later and is as writable as any other path
// an operator (or a compromised writer) can reach; without this check, a
// symlink planted there could redirect create/open/reattach/delete outside
// the pool entirely, or onto a sibling tenant's directory (so deleting
// tenant A, for instance, actually deletes tenant B). Admission of a barrier
// registration (AdmitRegistration) refuses with it,
// too, a path that exists and is not a directory (a regular file, say),
// which registration could never open as the tenant's directory. Error() never
// includes the resolved path -- only the tenant id -- so a wire response
// built on this error carries no node-local filesystem detail; the path is
// available to the local log via Path.
type TenantPathIsSymlinkError struct {
	TenantID string
	// Path is the tenant directory this node refused to use. Never put
	// into a wire-facing message; log it locally only.
	Path string
	// Err, when set, is why the path could not be resolved.
	Err error
}

// Error returns a human-readable description that names the tenant but
// never the node-local path or Err's message (an os.PathError's message
// embeds the very path this type exists to keep off the wire).
func (e *TenantPathIsSymlinkError) Error() string {
	return "qrdb/seal: tenant " + e.TenantID + "'s directory is a symlink, resolves outside its pool, or is not a directory"
}

// Unwrap returns why the path could not be resolved, if that is the reason.
func (e *TenantPathIsSymlinkError) Unwrap() error { return e.Err }

// UnsealStrategyMismatchError refuses an unseal whose caller-chosen strategy
// is not the one that sealed the barrier's root key. A barrier reattached
// from its signed init statement unseals with exactly the strategy that
// statement names; a persisted root key naming another one means the
// statement and the barrier disagree, and the barrier stays sealed rather
// than trying whichever strategy happens to be registered under the
// persisted ID. It matches ErrStrategyMismatch under errors.Is.
type UnsealStrategyMismatchError struct {
	// Sealed is the strategy the persisted root key was sealed with.
	Sealed StrategyID
	// Requested is the strategy the caller asked to unseal with.
	Requested StrategyID
}

// ErrUnsealFailed is the class of every VerifyCredentials failure in which
// the strategy could not unseal the root key for a reason other than a
// refused credential: an enclave or hardware open failure, an unavailable
// strategy, a corrupt envelope. It is a server-side fault, never a wrong
// password, so a caller must not answer it with ErrCredentialMismatch's
// "credentials do not match". Match it with errors.Is; the concrete error
// is an *UnsealError carrying the strategy and the cause.
var ErrUnsealFailed = errors.New("qrdb/seal: strategy failed to unseal the root key")

// UnsealError is the error VerifyCredentials returns when the persisted
// strategy's UnsealRootKey fails for a reason other than a refused
// credential. errors.Is(err, ErrUnsealFailed) holds, and errors.Is and
// errors.As reach Err, the strategy's own error.
type UnsealError struct {
	// Strategy is the ID of the strategy whose UnsealRootKey failed.
	Strategy string
	// Err is the strategy's error.
	Err error
}

// Error implements error.
func (e *UnsealError) Error() string {
	return fmt.Sprintf("qrdb/seal: strategy %q failed to unseal the root key: %v", e.Strategy, e.Err)
}

// Unwrap returns the strategy's error.
func (e *UnsealError) Unwrap() error { return e.Err }

// Is reports target == ErrUnsealFailed, so the class matches without the
// cause having to.
func (e *UnsealError) Is(target error) bool { return target == ErrUnsealFailed }

// Error returns a human-readable description.
func (e *UnsealStrategyMismatchError) Error() string {
	return "qrdb/seal: root key is sealed with strategy " + string(e.Sealed) +
		", refusing to unseal it with " + string(e.Requested)
}

// Unwrap returns ErrStrategyMismatch.
func (e *UnsealStrategyMismatchError) Unwrap() error { return ErrStrategyMismatch }
