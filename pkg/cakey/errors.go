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

package cakey

// BarrierSealedError is returned when a SoftwareProvider operation that
// needs the barrier-decrypted key is attempted while the barrier is sealed.
type BarrierSealedError struct{}

// Error returns a human-readable description.
func (e *BarrierSealedError) Error() string {
	return "cakey: barrier is sealed"
}

// StoreError wraps a failure reading or writing the provider's key-value
// store.
type StoreError struct {
	Op     string
	Detail string
	Err    error
}

// Error returns a human-readable description.
func (e *StoreError) Error() string {
	msg := "cakey: store " + e.Op + " failed"
	if e.Detail != "" {
		msg += " (" + e.Detail + ")"
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying error.
func (e *StoreError) Unwrap() error {
	return e.Err
}

// GenerateError wraps a failure generating or encoding key material.
type GenerateError struct {
	Err error
}

// Error returns a human-readable description.
func (e *GenerateError) Error() string {
	msg := "cakey: key generation failed"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying error.
func (e *GenerateError) Unwrap() error {
	return e.Err
}

// MaterialCorruptError wraps a failure decoding a STORED record -- it is
// not valid JSON, or its key/certificate fields do not parse -- as
// distinct from GenerateError, which is this node failing to CREATE
// material. An earlier revision reported both as GenerateError, which told
// an operator "key generation failed" about a record this process never
// tried to generate: the AEAD-wrapped key, replicated to a node whose
// barrier differs from the writer's, decrypted to garbage there and the
// resulting parse failure was reported as a generation failure. Now that
// no AEAD wrap of cakey's own exists (see SoftwareProvider's doc comment),
// MaterialCorruptError means exactly what it says: the bytes read back
// from the store do not decode, independent of any barrier.
type MaterialCorruptError struct {
	Err error
}

// Error returns a human-readable description.
func (e *MaterialCorruptError) Error() string {
	msg := "cakey: stored material is corrupt"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying error.
func (e *MaterialCorruptError) Unwrap() error {
	return e.Err
}

// MaterialMismatchError is returned by AdoptIfAbsent when the certificate
// it was asked to adopt does not match the certificate already won the
// store's PutIfAbsent race (or was already there from an earlier boot).
// Two different CAs both claiming to be the cluster's one Key A is a
// split-brain condition the caller must stop and report -- never silently
// resolved by preferring whichever happened to be stored first, and never
// by deleting either side's cached material, which this package has no
// filesystem access to do and does not attempt.
type MaterialMismatchError struct{}

// Error returns a human-readable description.
func (e *MaterialMismatchError) Error() string {
	return "cakey: the certificate offered for adoption does not match the cluster CA already persisted; " +
		"refusing to silently resolve a split-brain"
}

// KeyCertMismatchError is returned when AdoptIfAbsent is offered a key and
// certificate whose public keys do not match -- the certificate was not
// issued for the private key it is being adopted alongside. Accepting the
// pair anyway would persist material this provider could never sign with
// using the key it claims to hold, discovered only the next time something
// tries.
type KeyCertMismatchError struct{}

// Error returns a human-readable description.
func (e *KeyCertMismatchError) Error() string {
	return "cakey: the offered key does not match the offered certificate's public key"
}

// NotInitializedError is returned when Signer or Certificate is called on a
// SoftwareProvider that has never been Initialize'd and has no material in
// its store.
type NotInitializedError struct{}

// Error returns a human-readable description.
func (e *NotInitializedError) Error() string {
	return "cakey: provider has not been initialized"
}

// SignerRevokedError is returned by a crypto.Signer SoftwareProvider.Signer
// issued, when SoftwareProvider.Seal has run since that specific Signer was
// obtained. It is distinct from BarrierSealedError: Seal can run (an
// explicit key revocation) while the barrier itself remains unsealed, and
// the two are checked independently on every Sign call.
type SignerRevokedError struct{}

// Error returns a human-readable description.
func (e *SignerRevokedError) Error() string {
	return "cakey: signer was revoked (Seal was called after it was obtained)"
}

// NilProviderError is returned when a nil Provider is supplied to a
// constructor that requires one (e.g. ceremony.NewProviderCA, an issuance
// adapter). A nil seam is refused rather than silently falling back to a
// built-in key, which would make a configuration mistake look like a
// successful injection.
type NilProviderError struct{}

// Error returns a human-readable description.
func (e *NilProviderError) Error() string {
	return "cakey: nil Provider"
}

// SealError wraps a failure sealing the CA private key into, or opening it
// out of, go-enclave protected memory (pkg/secure.Secret/Buffer). Op names
// which operation failed: "seal" (caching material into protected memory,
// on Initialize/AdoptIfAbsent/load) or "open" (recovering it for a single
// Sign call).
type SealError struct {
	Op  string
	Err error
}

// Error returns a human-readable description.
func (e *SealError) Error() string {
	msg := "cakey: " + e.Op + " of protected memory failed"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying go-enclave/secure error.
func (e *SealError) Unwrap() error {
	return e.Err
}
