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

import "github.com/jeremyhahn/go-qrdb/pkg/ceremony"

// ---------------------------------------------------------------------------
// Ceremony sentinel errors
// ---------------------------------------------------------------------------

var (
	// ErrCeremonyNilConfig is returned when a nil CeremonyConfig is provided.
	ErrCeremonyNilConfig = ceremony.ErrNilConfig

	// ErrCeremonyNilBarrier is returned when a nil StorageBarrier is provided.
	ErrCeremonyNilBarrier = ceremony.ErrNilBarrier

	// ErrCeremonyNilLogger is returned when a nil logger is provided.
	ErrCeremonyNilLogger = ceremony.ErrNilLogger

	// ErrCeremonyNilStore is returned when a nil StorageBackend is provided.
	ErrCeremonyNilStore = ceremony.ErrNilStore

	// ErrCeremonyAlreadyInitialized is returned when the ceremony is already complete.
	ErrCeremonyAlreadyInitialized = ceremony.ErrAlreadyInitialized

	// ErrCeremonyRestoreFailed is returned by CeremonyInitialize when the
	// server could not determine the ceremony's actual state at startup
	// (a barrier storage read timed out or failed). The remedy is to fix
	// the underlying storage fault and restart, not to retry the call.
	ErrCeremonyRestoreFailed = ceremony.ErrRestoreFailed

	// ErrCeremonyInvalidSOPIN is returned when the SO PIN is invalid.
	ErrCeremonyInvalidSOPIN = ceremony.ErrInvalidSOPIN

	// ErrCeremonyInvalidUserPIN is returned when the user PIN is invalid.
	ErrCeremonyInvalidUserPIN = ceremony.ErrInvalidUserPIN

	// ErrCeremonyInvalidThreshold is returned when the Shamir threshold is invalid.
	ErrCeremonyInvalidThreshold = ceremony.ErrInvalidThreshold

	// ErrCeremonyNoOfficers is returned when no officers are configured.
	ErrCeremonyNoOfficers = ceremony.ErrNoOfficers

	// ErrCeremonyInvalidCSR is returned when CSR validation fails.
	ErrCeremonyInvalidCSR = ceremony.ErrInvalidCSR

	// ErrCeremonyDuplicateUsername is returned when an officer username is duplicated.
	ErrCeremonyDuplicateUsername = ceremony.ErrDuplicateUsername

	// ErrCeremonyShareAlreadyClaimed is returned when a share is already claimed.
	ErrCeremonyShareAlreadyClaimed = ceremony.ErrShareAlreadyClaimed

	// ErrCeremonyShareNotFound is returned when a share does not exist.
	ErrCeremonyShareNotFound = ceremony.ErrShareNotFound

	// ErrCeremonyShareExpired indicates a distributed share was wiped
	// unclaimed at the end of its time-to-live.
	ErrCeremonyShareExpired = ceremony.ErrShareExpired

	// ErrCeremonyCertThumbprintMismatch is returned when the caller's mTLS
	// certificate thumbprint does not match the enrolled officer record. It is
	// the refusal that keeps a named-but-unauthenticated caller from taking an
	// officer's Shamir share.
	ErrCeremonyCertThumbprintMismatch = ceremony.ErrCertThumbprintMismatch

	// ErrCeremonyOfficerNotFound is returned when no officer is enrolled under
	// the requested username.
	ErrCeremonyOfficerNotFound = ceremony.ErrOfficerNotFound

	// ErrCeremonyNoPendingShare is returned when no unclaimed share exists for
	// the officer.
	ErrCeremonyNoPendingShare = ceremony.ErrNoPendingShare

	// ErrCeremonyChallengeVerificationFailed is returned when nonce verification fails.
	ErrCeremonyChallengeVerificationFailed = ceremony.ErrChallengeVerificationFailed

	// ErrCeremonyUserNotFound is returned when a user is not found.
	ErrCeremonyUserNotFound = ceremony.ErrUserNotFound

	// ErrCeremonyThresholdNotSupported is returned when HSM threshold is unsupported.
	ErrCeremonyThresholdNotSupported = ceremony.ErrThresholdNotSupported

	// ErrCeremonyVendorNotRegistered is returned when a vendor is not registered.
	ErrCeremonyVendorNotRegistered = ceremony.ErrVendorNotRegistered

	// ErrCeremonyVendorNotAvailable is returned when vendor hardware is unavailable.
	ErrCeremonyVendorNotAvailable = ceremony.ErrVendorNotAvailable

	// ErrCeremonyInitFailed is returned when initialization fails.
	ErrCeremonyInitFailed = ceremony.ErrInitFailed

	// ErrCeremonyCANotInitialized is returned when the CA is not initialized.
	ErrCeremonyCANotInitialized = ceremony.ErrCANotInitialized

	// ErrCeremonyMissingCSRPEM is returned when CSR PEM is required but missing.
	ErrCeremonyMissingCSRPEM = ceremony.ErrMissingCSRPEM

	// ErrCeremonyMissingUsername is returned when username is required but missing.
	ErrCeremonyMissingUsername = ceremony.ErrMissingUsername

	// ErrCeremonyMissingRole is returned when role is required but missing.
	ErrCeremonyMissingRole = ceremony.ErrMissingRole

	// ErrCeremonyInvalidRole is returned when the role is not recognized.
	ErrCeremonyInvalidRole = ceremony.ErrInvalidRole

	// ErrCeremonyCSRSigningFailed is returned when CSR signing fails.
	ErrCeremonyCSRSigningFailed = ceremony.ErrCSRSigningFailed

	// ErrCeremonyNotInitializedOrEnrolling is returned when sign-csr is
	// called outside the enrolling state: it is pre-operational only.
	ErrCeremonyNotInitializedOrEnrolling = ceremony.ErrNotInitializedOrEnrolling

	// ErrCeremonyNotInitialized is returned by an operation that needs an
	// initialized ceremony before "qrdb init" has run.
	ErrCeremonyNotInitialized = ceremony.ErrNotInitialized

	// ErrCeremonyChallengeExpired is returned when a challenge has expired.
	ErrCeremonyChallengeExpired = ceremony.ErrChallengeExpired

	// ErrCeremonyChallengeNotFound is returned when no active challenge exists.
	ErrCeremonyChallengeNotFound = ceremony.ErrChallengeNotFound
)

// ---------------------------------------------------------------------------
// Ceremony error types
// ---------------------------------------------------------------------------

// CeremonyShamirSplitError wraps an error from the Shamir split operation.
type CeremonyShamirSplitError = ceremony.ShamirSplitError

// CeremonyCSRParseError wraps an error from CSR parsing.
type CeremonyCSRParseError = ceremony.CSRParseError

// CeremonyCertEncodeError wraps an error from certificate encoding.
type CeremonyCertEncodeError = ceremony.CertEncodeError

// CeremonyShareStoreError wraps an error from the share store.
type CeremonyShareStoreError = ceremony.ShareStoreError

// CeremonyCABundleError wraps an error from CA bundle operations.
type CeremonyCABundleError = ceremony.CABundleError

// CeremonySPKIPinError wraps an error from SPKI pin computation.
type CeremonySPKIPinError = ceremony.SPKIPinError
