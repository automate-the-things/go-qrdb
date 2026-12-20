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

// Package secret provides a shared secret-reference resolver for resolving
// URI-addressed secrets (e.g. "credential://db-password") to their plaintext
// values at runtime. It ships a ResolverRegistry for ordered dispatch, a
// zeroizable SecretValue, a CredentialResolver backed by the qrdb credential
// store, tenant-aware credential routing, and a reflection-based
// ConfigProcessor that resolves both protected SecretValue targets and plain
// string fields in arbitrary config structs.
package secret

import "errors"

var (
	// ErrNilContext is returned when a nil context is passed to a method that
	// requires a live context for cancellation and deadline propagation.
	ErrNilContext = errors.New("secret: nil context")

	// ErrUnresolvedSecretURI is returned by ConfigProcessor.Process when
	// WithFailClosed is set and at least one known-scheme secret reference
	// could not be resolved, or when resolution errors were encountered.
	ErrUnresolvedSecretURI = errors.New("secret: unresolved secret reference remains after resolution")
)

// unexported sentinel used inside CredentialResolver.Resolve when the
// retrieve function was never set.
var errNilRetrieve = errors.New("nil credential retrieve function")

// unexported sentinel wrapped by SecretValueDecodeError when a configuration
// document offers null where a secret reference belongs.
var errNullReference = errors.New("null is not a secret reference")

// unexported sentinel wrapped by ResolutionFailedError when a resolver reports
// success but returns no SecretValue, which the SecretResolver contract forbids.
var errNilResolvedValue = errors.New("resolver reported success with no value")

// unexported sentinel that stands in for a resolver's own error in a
// ReferenceOutcome. A resolver may put anything in its error, credential
// material included, so ConfigProcessor keeps the original only in
// ProcessResult.Errors.
var errResolverDetailWithheld = errors.New("resolver error withheld from the outcome; ProcessResult.Errors holds it")

// ErrNilSystemCredentialService is returned by a tenant-scoped
// CredentialRetrieveFunc when no system credential service was supplied to
// NewTenantScopedCredentialRetrieve: a system-scope request has no store to
// read, and a tenant-scope request has no service to derive the tenant's
// store from.
var ErrNilSystemCredentialService = errors.New("secret: nil system credential service")

// ErrTenantCredentialStoreUnavailable is returned by a tenant-scoped
// CredentialRetrieveFunc when a request carries a tenant ID but that tenant's
// own credential store cannot be reached: the tenant has no barrier of its
// own (an unknown tenant included), its barrier is sealed, or no barrier
// registry or home store source was supplied. The request never falls back
// to the system store.
var ErrTenantCredentialStoreUnavailable = errors.New("secret: tenant credential store unavailable")

// ErrTenantScopedRetrieveUnavailable is returned when a node cannot build a
// tenant-scoped CredentialRetrieveFunc because it has no barrier registry,
// no attached tenant home source or no core credential service: seal is
// disabled, the node is still sealed, or it has not finished booting. The
// error names the missing part.
var ErrTenantScopedRetrieveUnavailable = errors.New("secret: tenant-scoped credential retrieve unavailable")

// InvalidSecretURIError is returned when a raw secret reference is syntactically
// invalid — for example when the name portion after stripping the scheme prefix
// is empty.
type InvalidSecretURIError struct {
	// Raw is the original unresolved reference string. It is empty in the
	// category a ReferenceOutcome carries, which withholds the reference.
	Raw string
}

// Error implements the error interface.
func (e *InvalidSecretURIError) Error() string {
	if e.Raw == "" {
		return "secret: invalid secret reference"
	}
	return "secret: invalid secret reference: " + e.Raw
}

// SecretNotFoundError is returned when the named secret does not exist in
// the target backend.
type SecretNotFoundError struct {
	// Scheme is the URI scheme of the resolver that reported the miss.
	Scheme string

	// Name is the credential name that was not found. It is empty in the
	// category a ReferenceOutcome carries, which withholds the name.
	Name string
}

// Error implements the error interface.
func (e *SecretNotFoundError) Error() string {
	if e.Name == "" {
		return "secret: " + e.Scheme + ": not found"
	}
	return "secret: " + e.Scheme + ": not found: " + e.Name
}

// ResolutionFailedError is returned when a SecretResolver whose CanResolve
// returned true subsequently encounters an error during resolution.
type ResolutionFailedError struct {
	// Scheme is the URI scheme of the resolver that failed.
	Scheme string

	// Raw is the original unresolved reference string.
	Raw string

	// Err is the underlying cause.
	Err error
}

// Error implements the error interface.
func (e *ResolutionFailedError) Error() string {
	if e.Raw == "" {
		return "secret: " + e.Scheme + ": resolution failed: " + e.Err.Error()
	}
	return "secret: " + e.Scheme + ": resolution failed for " + e.Raw + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for errors.As / errors.Is traversal.
func (e *ResolutionFailedError) Unwrap() error { return e.Err }

// SealFailedError is returned by NewSecretValue when sealing the resolved
// plaintext into protected memory fails.
//
// A resolved secret that cannot be sealed must not silently become an empty
// SecretValue: every accessor on an empty value reports "" / nil, which is
// indistinguishable from "this reference legitimately resolves to nothing"
// and would let a credential vanish from configuration rather than fail the
// resolution that produced it.
type SealFailedError struct {
	// Ref identifies the reference that failed to seal, already redacted by
	// the same provenance rule SecretValue.Redacted uses: for a
	// StrategyLiteral value, or any raw reference the "literal://" scheme
	// forced a fallback for, the ORIGINAL raw reference IS the plaintext
	// secret rather than a pointer to one -- NewSecretValue only reaches the
	// sealing step it can fail at AFTER resolving that value (go-qrdb#114
	// review). Ref is therefore the redacted marker in that case, never the
	// plaintext.
	//
	// The plaintext itself is NOT stored on this error under any field, by
	// design: an earlier revision kept the raw reference in an exported Raw
	// field and redacted only inside Error(), which meant JSON encoding,
	// %#v, or plain reflection over the struct still recovered the secret
	// even though the error string never printed it (go-qrdb#114 review,
	// round 3). Redacting at construction, once, and keeping only the safe
	// result removes that whole class of leak rather than adding another
	// display path to remember to redact.
	Ref string

	// Err is the underlying secure.NewSecret failure.
	Err error
}

// Error implements the error interface. Ref is already redacted at
// construction (see the Ref field), so this never needs to inspect a raw
// reference or a strategy of its own.
func (e *SealFailedError) Error() string {
	return "secret: failed to seal resolved value for " + e.Ref + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for errors.As / errors.Is traversal.
func (e *SealFailedError) Unwrap() error { return e.Err }

// ResolvedReadError is recorded by ConfigProcessor.Process when a plain
// string field's reference resolved, but the resolved value could not be read
// back out of protected memory to write into the field — the process Sealer
// was wiped, the kernel refused to lock the transient buffer, or the buffer
// was destroyed mid-copy. The field keeps its reference and is reported as
// Unresolved; it is never overwritten with "" and never counted as resolved.
type ResolvedReadError struct {
	// Path is the dot-notation field path of the target.
	Path string

	// Err is the underlying open or copy failure.
	Err error
}

// Error implements the error interface.
func (e *ResolvedReadError) Error() string {
	return "secret: processor: resolved value could not be read at " + e.Path + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for errors.As / errors.Is traversal.
func (e *ResolvedReadError) Unwrap() error { return e.Err }

// ProcessorInputError is returned by ConfigProcessor.Process when the cfg
// argument is nil, not a pointer, or points to a non-struct value.
type ProcessorInputError struct {
	// Msg describes the validation failure.
	Msg string
}

// Error implements the error interface.
func (e *ProcessorInputError) Error() string { return "secret: processor: " + e.Msg }

// UnresolvableTargetError is recorded by ConfigProcessor.Process when a
// protected SecretValue target does not hold something it can resolve: an
// empty value, an inline "literal://" secret, a bare value with no scheme, or
// a scheme no registered resolver claims. Each of those leaves the field
// holding either nothing at all or the secret itself, sitting in the very
// plain string the protected target exists to avoid, so the walk refuses it
// instead of quietly carrying on.
//
// A secret that is genuinely optional is expressed as a *SecretValue field: an
// absent or null key leaves the pointer nil, which the walk passes over.
//
// The Raw value is deliberately not carried on this error — for an inline
// secret, Raw IS the secret.
type UnresolvableTargetError struct {
	// Path is the dot-notation field path of the target.
	Path string
}

// Error implements the error interface.
func (e *UnresolvableTargetError) Error() string {
	return "secret: processor: protected target must reference a resolvable secret at " + e.Path
}

// UnwritableTargetError is recorded by ConfigProcessor.Process when a target
// holding a known reference — a SecretValue or a plain string — is reachable
// but cannot be written to
// — a value stored in an interface the walk cannot set, for example, or any
// reference in a map entry whose key does not equal itself (a NaN), which
// can be neither looked up nor written back. The
// reference is reported rather than silently skipped, so a fail-closed walk can
// never mistake an unresolvable target for a resolved one.
type UnwritableTargetError struct {
	// Path is the dot-notation field path of the target.
	Path string
}

// Error implements the error interface.
func (e *UnwritableTargetError) Error() string {
	return "secret: processor: secret reference target cannot be written at " + e.Path
}

// SecretValueDecodeError is returned when a configuration node cannot be
// decoded into a SecretValue. A SecretValue is written in configuration as the
// scalar reference string it resolves from, so any other shape — a mapping, a
// sequence, a number — is a configuration mistake.
type SecretValueDecodeError struct {
	// Format names the encoding that produced the failure ("yaml" or "json").
	Format string

	// Err is the underlying decoder error.
	Err error
}

// Error implements the error interface.
func (e *SecretValueDecodeError) Error() string {
	return "secret: " + e.Format + ": secret value must be a reference string: " + e.Err.Error()
}

// Unwrap returns the underlying decoder error for errors.As / errors.Is traversal.
func (e *SecretValueDecodeError) Unwrap() error { return e.Err }

// MaxDepthExceededError is recorded by ConfigProcessor.Process when the config
// graph is nested more deeply than the walker's safety limit, which usually
// indicates a reference cycle. The walk stops descending at the offending path
// but continues with the rest of the structure.
type MaxDepthExceededError struct {
	// Path is the dot-notation field path where the limit was reached.
	Path string
}

// Error implements the error interface.
func (e *MaxDepthExceededError) Error() string {
	return "secret: processor: max walk depth exceeded at " + e.Path
}
