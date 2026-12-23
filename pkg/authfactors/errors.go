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

package authfactors

import (
	"errors"
)

// HardwareUnavailableError is returned when the underlying hardware device
// (HSM, smart card reader, FIDO2 authenticator) cannot be reached.
type HardwareUnavailableError struct {
	// Factor is the factor type that encountered the hardware failure.
	Factor string
	// Reason is a human-readable description of the failure.
	Reason string
}

// Error implements the error interface.
func (e *HardwareUnavailableError) Error() string {
	return "authfactors: hardware unavailable [" + e.Factor + "]: " + e.Reason
}

// Sentinel errors returned by Factor implementations. Callers should use
// errors.Is to check for these values and errors.As for the structured types.
var (
	// ErrFactorDisabled is returned when a factor implementation was compiled
	// without its build tag (e.g., pkcs11 without cgo + libp11).
	ErrFactorDisabled = errors.New("authfactors: factor disabled in this build")

	// ErrHardwareUnavailable is returned when the underlying hardware
	// (HSM, smart card reader, FIDO2 authenticator) is not reachable.
	ErrHardwareUnavailable = errors.New("authfactors: hardware device not available")
)

// EnrollmentInvalidError is returned when an Enrollment is missing required
// fields or carries malformed public key material.
type EnrollmentInvalidError struct {
	// EnrollmentID identifies the enrollment (may be empty when ID is unknown).
	EnrollmentID string
	// Reason is a human-readable description of the validation failure.
	Reason string
}

// Error implements the error interface.
func (e *EnrollmentInvalidError) Error() string {
	if e.EnrollmentID != "" {
		return "authfactors: invalid enrollment " + e.EnrollmentID + ": " + e.Reason
	}
	return "authfactors: invalid enrollment: " + e.Reason
}

// ChallengeExpiredError is returned when a Challenge has passed its ExpiresAt
// deadline and the custodian's Response can no longer be accepted.
type ChallengeExpiredError struct {
	// ChallengeID identifies the expired challenge.
	ChallengeID string
}

// Error implements the error interface.
func (e *ChallengeExpiredError) Error() string {
	return "authfactors: challenge expired: " + e.ChallengeID
}

// VerificationFailedError is returned when the Response signature does not
// verify against the enrolled public key.
type VerificationFailedError struct {
	// FactorName is the factor that attempted verification ("pkcs11", "piv", "fido2").
	FactorName string
	// Reason is a short description of the failure.
	Reason string
}

// Error implements the error interface.
func (e *VerificationFailedError) Error() string {
	return "authfactors: verification failed [" + e.FactorName + "]: " + e.Reason
}

// FactorNotFoundError is returned when the requested factor name is not
// registered with the service layer.
type FactorNotFoundError struct {
	// Name is the requested factor name.
	Name string
}

// Error implements the error interface.
func (e *FactorNotFoundError) Error() string {
	return "authfactors: factor not found: " + e.Name
}

// EnrollmentNotFoundError is returned when an enrollment ID does not exist
// in the persistent store.
type EnrollmentNotFoundError struct {
	// EnrollmentID is the requested identifier.
	EnrollmentID string
}

// Error implements the error interface.
func (e *EnrollmentNotFoundError) Error() string {
	return "authfactors: enrollment not found: " + e.EnrollmentID
}

// EnrollmentRevokedError is returned when an operation is attempted on an
// enrollment that has already been revoked.
type EnrollmentRevokedError struct {
	// EnrollmentID identifies the revoked enrollment.
	EnrollmentID string
}

// Error implements the error interface.
func (e *EnrollmentRevokedError) Error() string {
	return "authfactors: enrollment already revoked: " + e.EnrollmentID
}

// FactorMismatchError is returned when a caller verifies a challenge naming a
// factor other than the one the challenge's enrollment was made with.
//
// The enrollment's recorded factor is authoritative: a challenge is only ever
// verified by the factor that enrolled it. Honouring a caller-supplied name
// instead would let a caller answer a strong factor's challenge through a
// weaker factor registered beside it, so a mismatch is refused rather than
// corrected, and the challenge is consumed either way.
type FactorMismatchError struct {
	// EnrollmentID identifies the enrollment the challenge was issued for.
	EnrollmentID string
	// Enrolled is the factor the enrollment was made with.
	Enrolled string
	// Requested is the factor the caller named.
	Requested string
}

// Error implements the error interface.
func (e *FactorMismatchError) Error() string {
	return "authfactors: enrollment " + e.EnrollmentID + " was made with factor " +
		e.Enrolled + ", not " + e.Requested
}

// FactorRegisterError is returned by FactorRegistry.Register when a factor
// cannot be installed (nil factor, empty Name()).
type FactorRegisterError struct {
	// Reason describes why registration failed.
	Reason string
}

// Error implements the error interface.
func (e *FactorRegisterError) Error() string {
	return "authfactors: factor register failed: " + e.Reason
}

// FactorAlreadyRegisteredError is returned by FactorRegistry.Register when
// the factor's Name() is already present in the registry. Callers that want
// replacement semantics must Unregister first.
type FactorAlreadyRegisteredError struct {
	// Name is the factor name that was already registered.
	Name string
}

// Error implements the error interface.
func (e *FactorAlreadyRegisteredError) Error() string {
	return "authfactors: factor already registered: " + e.Name
}
