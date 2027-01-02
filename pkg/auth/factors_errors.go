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

package auth

import (
	"errors"
	"strings"
)

// Sentinel errors returned by the AuthFactor service and login resolver.
// Callers MUST use errors.Is to compare against these values; concrete
// wrapper types embed these via Unwrap.
var (
	// ErrFactorNotFound is returned when a lookup by factor ID or by
	// (type, credential lookup key) yields no record.
	ErrFactorNotFound = errors.New("auth: factor not found")

	// ErrFactorRevoked is returned when an operation is attempted against a
	// factor whose RevokedAt is non-nil.
	ErrFactorRevoked = errors.New("auth: factor revoked")

	// ErrLastFactor is returned by Remove when the targeted factor is the
	// last active factor on the user. Callers may pass force=true to bypass
	// this guard, which moves the user to inactive.
	ErrLastFactor = errors.New("auth: cannot remove last active factor")

	// ErrUserHasNoFactors is returned by Resolve and List when the user has
	// no factor records at all (active or revoked).
	ErrUserHasNoFactors = errors.New("auth: user has no auth factors")

	// ErrFactorTypeUnsupported is returned when an AuthFactorType outside
	// the canonical set (mtls, fido2, piv) is used.
	ErrFactorTypeUnsupported = errors.New("auth: factor type unsupported")

	// ErrFactorAlreadyExists is returned by Add when the (type, credential
	// lookup key) tuple is already bound to a different user.
	ErrFactorAlreadyExists = errors.New("auth: factor credential already enrolled")

	// ErrReservedMetadata is returned when caller-supplied factor metadata
	// carries a key inside a namespace the server owns. See
	// ReservedMetadataPrefix.
	ErrReservedMetadata = errors.New("auth: factor metadata key is server-owned")

	// ErrInvalidFactor is returned when a request payload is missing
	// required fields (e.g., empty Credential, missing UserID).
	ErrInvalidFactor = errors.New("auth: factor record invalid")
)

// FactorNotFoundError is returned with the offending factor ID for
// diagnostic purposes. It unwraps to ErrFactorNotFound.
type FactorNotFoundError struct {
	// FactorID is the ID that was not found.
	FactorID string
}

// Error implements error.
func (e *FactorNotFoundError) Error() string {
	return "auth: factor not found: " + e.FactorID
}

// Unwrap returns the sentinel error so errors.Is succeeds.
func (e *FactorNotFoundError) Unwrap() error { return ErrFactorNotFound }

// FactorRevokedError is returned when a factor lookup matches a record
// whose RevokedAt is set. It unwraps to ErrFactorRevoked.
type FactorRevokedError struct {
	// FactorID is the revoked factor's ID.
	FactorID string
}

// Error implements error.
func (e *FactorRevokedError) Error() string {
	return "auth: factor revoked: " + e.FactorID
}

// Unwrap returns the sentinel error so errors.Is succeeds.
func (e *FactorRevokedError) Unwrap() error { return ErrFactorRevoked }

// FactorUsageConflictError is returned when a sign-in's usage is not recorded
// because the factor's signature counter, last use or revocation changed after
// the verifier was handed the factor. Nothing was written.
type FactorUsageConflictError struct {
	// FactorID is the ID of the factor that changed.
	FactorID string
}

// Error implements error.
func (e *FactorUsageConflictError) Error() string {
	return "auth: factor changed since it was verified: " + e.FactorID
}

// LastFactorError is returned by Remove when force=false and the factor is
// the user's last remaining active factor. It unwraps to ErrLastFactor.
type LastFactorError struct {
	// UserID is the affected user.
	UserID uint64
	// FactorID is the factor that could not be removed.
	FactorID string
}

// Error implements error.
func (e *LastFactorError) Error() string {
	return "auth: cannot remove last active factor: " + e.FactorID
}

// Unwrap returns the sentinel error so errors.Is succeeds.
func (e *LastFactorError) Unwrap() error { return ErrLastFactor }

// UserHasNoFactorsError is returned when a user has no factors at all
// (active or revoked). It unwraps to ErrUserHasNoFactors.
type UserHasNoFactorsError struct {
	// UserID is the affected user.
	UserID uint64
}

// Error implements error.
func (e *UserHasNoFactorsError) Error() string {
	return "auth: user has no auth factors"
}

// Unwrap returns the sentinel error so errors.Is succeeds.
func (e *UserHasNoFactorsError) Unwrap() error { return ErrUserHasNoFactors }

// FactorTypeUnsupportedError is returned when an AuthFactorType outside
// the canonical set (mtls, fido2, piv) is used. It unwraps to
// ErrFactorTypeUnsupported.
type FactorTypeUnsupportedError struct {
	// Type is the offending factor type string.
	Type string
}

// Error implements error.
func (e *FactorTypeUnsupportedError) Error() string {
	return "auth: factor type unsupported: " + e.Type
}

// Unwrap returns the sentinel error so errors.Is succeeds.
func (e *FactorTypeUnsupportedError) Unwrap() error { return ErrFactorTypeUnsupported }

// FactorAlreadyExistsError is returned by Add when the (type, credential
// lookup key) tuple is already bound to a (possibly different) user.
type FactorAlreadyExistsError struct {
	// Type is the factor type.
	Type AuthFactorType
	// FactorID is the existing factor's ID.
	FactorID string
}

// Error implements error.
func (e *FactorAlreadyExistsError) Error() string {
	return "auth: factor credential already enrolled: " + e.FactorID
}

// Unwrap returns the sentinel error so errors.Is succeeds.
func (e *FactorAlreadyExistsError) Unwrap() error { return ErrFactorAlreadyExists }

// InvalidFactorError is returned when a factor record fails validation
// (missing UserID, empty Credential, unsupported Type, etc.).
type InvalidFactorError struct {
	// Reason is a short human-readable description.
	Reason string
}

// Error implements error.
func (e *InvalidFactorError) Error() string {
	return "auth: factor record invalid: " + e.Reason
}

// Unwrap returns the sentinel error so errors.Is succeeds.
func (e *InvalidFactorError) Unwrap() error { return ErrInvalidFactor }

// ReservedMetadataPrefix names the AuthFactor.Metadata namespace that only
// the server may write. Caller-supplied metadata carrying any key with this
// prefix is REFUSED, on Add and on Rotate, by every transport.
//
// The keys under it record what an enrollment ceremony actually PROVED about
// an authenticator -- "hardware" only when a WebAuthn attestation chain or a
// PIV slot attestation verified against operator-configured roots -- and
// login policy reads that record to decide whether a credential may
// authenticate an administrator. A caller who can set such a key is not
// bypassing that control, they are supplying its input: a forged hardware
// claim wearing the field name the policy trusts, which defeats the control
// without touching it (go-qrdb#234, go-quicbaas#381).
//
// A PREFIX rather than a list of keys, deliberately. Enumerating the fields
// that exist today ("attest_level", "attest_aaguid") is a guard exactly as
// wide as today's field list, and the next attestation field is unprotected
// until someone remembers to extend it. A prefix fails closed for fields that
// do not exist yet.
const ReservedMetadataPrefix = "attest_"

// PasskeyMetadataPrefix names the second server-owned AuthFactor.Metadata
// namespace: the public key, authenticator flags and signature counter a
// passkey sign-in is verified against. A caller who could set one would be
// choosing the key their own assertion is checked with, so Add and Rotate
// refuse every key under it, by the same prefix rule as
// ReservedMetadataPrefix. service.AttestationRecorder records the keys, on a
// fido2 factor only.
const PasskeyMetadataPrefix = "passkey_"

// serverOwnedMetadataPrefixes lists every namespace ValidateMetadata refuses.
var serverOwnedMetadataPrefixes = [...]string{ReservedMetadataPrefix, PasskeyMetadataPrefix}

// ReservedMetadataKeyError is returned when caller-supplied factor metadata
// carries a key inside a server-owned namespace, or when the recording path is
// handed one it does not accept. It names both the key and the prefix, so an
// operator who hits it can tell a forged claim from an ordinary naming
// collision.
type ReservedMetadataKeyError struct {
	// Key is the offending metadata key exactly as the caller supplied it.
	Key string
	// Prefix is the reserved namespace the key falls inside:
	// ReservedMetadataPrefix or PasskeyMetadataPrefix.
	Prefix string
}

// Error implements error.
func (e *ReservedMetadataKeyError) Error() string {
	return "auth: factor metadata key " + e.Key + " is inside the server-owned " +
		e.Prefix + "* namespace and cannot be set by a caller"
}

// Unwrap returns the sentinel error so errors.Is succeeds.
func (e *ReservedMetadataKeyError) Unwrap() error { return ErrReservedMetadata }

// ValidateMetadata returns a *ReservedMetadataKeyError when md carries any key
// inside ReservedMetadataPrefix or PasskeyMetadataPrefix. It is the single definition of the rule; the
// service layer calls it on Add and Rotate so every transport inherits it
// rather than each handler re-implementing it.
//
// Keys are compared case-insensitively. A store that treated "Attest_Level"
// as distinct from "attest_level" would let the same forged claim through
// under a different spelling on any consumer that lower-cases before reading.
func ValidateMetadata(md map[string]string) error {
	for k := range md {
		for _, prefix := range serverOwnedMetadataPrefixes {
			if len(k) >= len(prefix) && strings.EqualFold(k[:len(prefix)], prefix) {
				return &ReservedMetadataKeyError{Key: k, Prefix: prefix}
			}
		}
	}
	return nil
}
