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

package sdk

import (
	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ---------------------------------------------------------------------------
// Seal sentinel errors
// ---------------------------------------------------------------------------

var (
	// ErrSealed is returned when an operation is attempted on a sealed barrier.
	ErrSealed = seal.ErrSealed

	// ErrAlreadyUnsealed is returned when unsealing an already-unsealed barrier.
	ErrAlreadyUnsealed = seal.ErrAlreadyUnsealed

	// ErrAlreadyInitialized is returned when initializing an already-initialized barrier.
	ErrAlreadyInitialized = seal.ErrAlreadyInitialized

	// ErrNotInitialized is returned when unsealing an uninitialized barrier.
	ErrNotInitialized = seal.ErrNotInitialized

	// ErrInvalidCredentials is returned when credentials fail to unseal the root key.
	ErrInvalidCredentials = seal.ErrInvalidCredentials

	// ErrNoAvailableStrategy is returned when no sealing strategy is available.
	ErrNoAvailableStrategy = seal.ErrNoAvailableStrategy

	// ErrStrategyNotFound is returned when a requested strategy ID is not registered.
	ErrStrategyNotFound = seal.ErrStrategyNotFound

	// ErrStrategyMismatch is returned when unsealing with a different strategy.
	ErrStrategyMismatch = seal.ErrStrategyMismatch

	// ErrCorruptRootKey is returned when the root key blob is corrupted.
	ErrCorruptRootKey = seal.ErrCorruptRootKey

	// ErrNilSealedData is returned when a nil SealedData pointer is provided.
	ErrNilSealedData = seal.ErrNilSealedData

	// ErrEncryptorNotAvailable is returned when the encryptor is unavailable.
	ErrEncryptorNotAvailable = seal.ErrEncryptorNotAvailable

	// ErrHardwareEncryptorRequired is returned when GetMasterKey is called on hardware.
	ErrHardwareEncryptorRequired = seal.ErrHardwareEncryptorRequired

	// ErrShamirNotConfigured is returned when Shamir is not configured.
	ErrShamirNotConfigured = seal.ErrShamirNotConfigured

	// ErrShamirThresholdInvalid is returned when the threshold is invalid.
	ErrShamirThresholdInvalid = seal.ErrShamirThresholdInvalid

	// ErrShamirDuplicateShare is returned when a duplicate share is submitted.
	ErrShamirDuplicateShare = seal.ErrShamirDuplicateShare

	// ErrShamirQuorumExpired is returned when the quorum TTL has elapsed.
	ErrShamirQuorumExpired = seal.ErrShamirQuorumExpired

	// ErrShamirQuorumIncomplete is returned when the quorum is not yet met.
	ErrShamirQuorumIncomplete = seal.ErrShamirQuorumIncomplete

	// ErrShamirCombineFailed is returned when shares fail to reconstruct the secret.
	ErrShamirCombineFailed = seal.ErrShamirCombineFailed

	// ErrShamirShareNotFound is returned when a Shamir share does not exist.
	ErrShamirShareNotFound = seal.ErrShamirShareNotFound

	// ErrShamirVerificationFailed is returned when share verification fails.
	ErrShamirVerificationFailed = seal.ErrShamirVerificationFailed

	// ErrShamirNoSharesFound is returned when no shares exist in storage.
	ErrShamirNoSharesFound = seal.ErrShamirNoSharesFound

	// ErrShamirStorageFailed is returned when a share storage operation fails.
	ErrShamirStorageFailed = seal.ErrShamirStorageFailed

	// ErrShamirNilStorage is returned when a nil storage backend is provided.
	ErrShamirNilStorage = seal.ErrShamirNilStorage

	// ErrShamirSplitFailed is returned when Shamir splitting fails.
	ErrShamirSplitFailed = seal.ErrShamirSplitFailed

	// ErrShamirSerializationFailed is returned when Shamir serialization fails.
	ErrShamirSerializationFailed = seal.ErrShamirSerializationFailed

	// ErrNilSealedBackend is returned when a nil sealed backend is provided.
	ErrNilSealedBackend = seal.ErrNilSealedBackend

	// ErrSecretNotFound is returned when a named secret is not found.
	ErrSecretNotFound = seal.ErrSecretNotFound

	// ErrInvalidSecretName is returned when a secret name is empty.
	ErrInvalidSecretName = seal.ErrInvalidSecretName

	// ErrResealFailed is returned when re-sealing a secret fails.
	ErrResealFailed = seal.ErrResealFailed

	// ErrRootTokenVerificationFailed is returned when root token verification fails.
	ErrRootTokenVerificationFailed = seal.ErrRootTokenVerificationFailed

	// ErrTenantNotFound is returned when a tenant ID is not registered.
	ErrTenantNotFound = seal.ErrTenantNotFound

	// ErrTenantAlreadyExists is returned when a tenant is already registered.
	ErrTenantAlreadyExists = seal.ErrTenantAlreadyExists

	// ErrEmptyTenantID is returned when an empty tenant ID is provided.
	ErrEmptyTenantID = seal.ErrEmptyTenantID

	// ErrNilSystemBarrier is returned when a nil system barrier is provided.
	ErrNilSystemBarrier = seal.ErrNilSystemBarrier

	// ErrTenantSealed is returned when a sealed tenant barrier is accessed.
	ErrTenantSealed = seal.ErrTenantSealed

	// ErrTenantAlreadyInitialized is returned when a tenant is already initialized.
	ErrTenantAlreadyInitialized = seal.ErrTenantAlreadyInitialized

	// ErrTenantNotInitialized is returned when a tenant is not initialized.
	ErrTenantNotInitialized = seal.ErrTenantNotInitialized

	// ErrTenantAlreadyUnsealed is returned when a tenant is already unsealed.
	ErrTenantAlreadyUnsealed = seal.ErrTenantAlreadyUnsealed

	// ErrNoStrategy is returned when no sealing strategy is provided.
	ErrNoStrategy = seal.ErrNoStrategy

	// ErrNilStorageBackend is returned when a nil storage backend is provided.
	ErrNilStorageBackend = seal.ErrNilStorageBackend

	// ErrInvalidPassphrase is returned when an empty passphrase is provided.
	ErrInvalidPassphrase = seal.ErrInvalidPassphrase

	// ErrPassphraseStrategyNotSoftware is returned by ChangePassword when the
	// strategy registered under StrategyPassphrase is not a SoftwareStrategy:
	// a password change re-seals under a replacement carrying the current
	// strategy's KDF version and work factor, which only a SoftwareStrategy
	// exposes, and re-sealing under library defaults instead would silently
	// change the factor.
	ErrPassphraseStrategyNotSoftware = seal.ErrPassphraseStrategyNotSoftware

	// ErrDecryptionFailed is returned when a decryption operation fails,
	// typically indicating an incorrect passphrase or tampered ciphertext.
	ErrDecryptionFailed = quicraftseal.ErrDecryptionFailed

	// ErrSealStoreSecretNotFound is returned when a seal store secret is missing.
	ErrSealStoreSecretNotFound = seal.ErrSealStoreSecretNotFound

	// ErrSealStoreBarrierSealed is returned when the seal store barrier is sealed.
	ErrSealStoreBarrierSealed = seal.ErrSealStoreBarrierSealed

	// ErrInvocationLimitExceeded is returned when the invocation limit is exceeded.
	ErrInvocationLimitExceeded = seal.ErrInvocationLimitExceeded

	// ErrNonceReuse is returned when a nonce is reused.
	ErrNonceReuse = seal.ErrNonceReuse

	// ErrMigrationInvalidTarget is returned when the requested target strategy
	// for an enable-encryption migration is invalid (e.g. "none").
	ErrMigrationInvalidTarget = seal.ErrMigrationInvalidTarget

	// ErrMigrationSourceNotNone is returned when enable-encryption is requested
	// on a barrier that is not using the none strategy (already keyed).
	ErrMigrationSourceNotNone = seal.ErrMigrationSourceNotNone

	// ErrMigrationInvalidMechanism is returned for an unknown enable-encryption
	// migration mechanism.
	ErrMigrationInvalidMechanism = seal.ErrMigrationInvalidMechanism

	// ErrMigrationInvalidAvailability is returned for an unknown enable-encryption
	// migration availability mode.
	ErrMigrationInvalidAvailability = seal.ErrMigrationInvalidAvailability

	// ErrMigrationInProgress is returned when an enable-encryption migration is
	// already running for the scope.
	ErrMigrationInProgress = seal.ErrMigrationInProgress

	// ErrPoolNotConfigured refuses a barrier-isolated tenant on a node that
	// has no volume pool to hold it: none is configured, or none opened at
	// boot. errors.Is with it is true for a *PoolsUnresolvedError too. The
	// node's configuration refuses the tenant; it is not an internal fault.
	ErrPoolNotConfigured = seal.ErrPoolNotConfigured
)

// ---------------------------------------------------------------------------
// Seal error types
// ---------------------------------------------------------------------------

// SealGetError is returned when a barrier Get operation fails.
type SealGetError = seal.GetError

// SealPutError is returned when a barrier Put operation fails.
type SealPutError = seal.PutError

// SealStoreError is returned when a seal store operation fails.
type SealStoreError = seal.SealStoreError

// SealInvalidShareError is returned when an invalid Shamir share is submitted.
type SealInvalidShareError = seal.InvalidShareError

// SealBarrierSealedError is returned when the barrier is sealed.
type SealBarrierSealedError = seal.BarrierSealedError

// SealDEKDerivationError is returned when DEK derivation fails.
type SealDEKDerivationError = seal.DEKDerivationError

// SealInvalidConfigError is returned when seal configuration is invalid.
type SealInvalidConfigError = seal.InvalidConfigError

// SealTenantDEKNotFoundError is returned when a tenant DEK is not found.
type SealTenantDEKNotFoundError = seal.TenantDEKNotFoundError

// PoolsUnresolvedError refuses the creation of a barrier-isolated tenant, and
// the change of a tenant to barrier isolation, on a node none of whose open
// volume pools resolves (every volume locked, say). Pools names them.
// errors.Is with ErrPoolNotConfigured is true for it.
type PoolsUnresolvedError = seal.PoolsUnresolvedError
