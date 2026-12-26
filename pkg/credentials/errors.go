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

package credentials

import (
	"errors"
	"strconv"
	"strings"
)

var (
	// ErrInvalidStrategy is returned when the configured strategy is not recognized.
	ErrInvalidStrategy = errors.New("credentials: invalid seal strategy")

	// ErrNilStore is returned by BindStore, ForTenant and NewKVStore for a
	// nil store.
	ErrNilStore = errors.New("credentials: nil store")

	// ErrStoreNotAtomic is returned by NewKVStore for a store that serves
	// no conditional writes: a rotation claim needs PutIfAbsent and
	// CompareAndSwap decided once for every node that shares the store.
	ErrStoreNotAtomic = errors.New("credentials: store serves no conditional writes")

	// ErrStoreUnavailable is returned by a barrier-strategy call made before
	// the node has bound the replicated store: the node is still sealed, or
	// its system shard's KV has not started.
	ErrStoreUnavailable = errors.New("credentials: credential store unavailable")

	// ErrNilBarrier is returned by ForTenant when it is given no legacy
	// barrier.
	ErrNilBarrier = errors.New("credentials: nil barrier")

	// ErrNilLogger is returned when a nil logger is provided to the constructor.
	ErrNilLogger = errors.New("credentials: nil logger")

	// ErrEmptyCredentialName is returned when a credential operation receives an empty name.
	ErrEmptyCredentialName = errors.New("credentials: empty credential name")

	// ErrEmptyCredentialValue is returned when a credential operation receives an empty value.
	ErrEmptyCredentialValue = errors.New("credentials: empty credential value")

	// ErrCredentialNotFound is returned when the requested credential does not exist.
	ErrCredentialNotFound = errors.New("credentials: credential not found")

	// ErrCredentialAlreadySubmitted is returned when a manual credential has already been submitted.
	ErrCredentialAlreadySubmitted = errors.New("credentials: credential already submitted")

	// ErrEnumerationNotSupported is returned by ListCredentials when the
	// active backend cannot enumerate stored credentials (e.g. an
	// HSM-backed strategy that only supports get/set by name).
	ErrEnumerationNotSupported = errors.New("credentials: enumeration not supported by backend")

	// ErrVersionNotFound is returned when RetrieveCredentialVersion is
	// asked for a version that was never written.
	ErrVersionNotFound = errors.New("credentials: version not found")

	// ErrVersionExpired is returned when RetrieveCredentialVersion is
	// asked for a historical version whose grace period has elapsed.
	ErrVersionExpired = errors.New("credentials: version grace period expired")

	// ErrCredentialDeleted is returned by reads and rotations of a
	// soft-deleted credential: its versions are kept until it is restored
	// with UndeleteCredential or purged with DeleteCredential.
	ErrCredentialDeleted = errors.New("credentials: credential is deleted")

	// ErrVersionDestroyed is returned by reads of a version whose data
	// DestroyCredentialVersions wiped; the version number stays recorded.
	ErrVersionDestroyed = errors.New("credentials: credential version destroyed")

	// ErrLifecycleInactive is matched by *LifecycleInactiveError: a
	// lifecycle mutation (soft delete, undelete, destroy, metadata) refused
	// while a cluster member may not understand lifecycle metadata.
	ErrLifecycleInactive = errors.New("credentials: credential lifecycle not active on every cluster member")

	// ErrExpectedVersionInactive is matched by *ExpectedVersionInactiveError:
	// a store conditional on the credential's version refused while a
	// cluster member may not raise the version on a plain store.
	ErrExpectedVersionInactive = errors.New("credentials: a cluster member may not raise the credential version on a plain store")

	// ErrInvalidMetadata is returned when per-credential metadata exceeds
	// its limits or holds an empty key.
	ErrInvalidMetadata = errors.New("credentials: invalid credential metadata")

	// ErrStrategyNotSupported is returned by operations the configured
	// strategy does not provide.
	ErrStrategyNotSupported = errors.New("credentials: operation not supported by the strategy")

	// ErrInvalidGracePeriod is returned when RotateCredential is called
	// with a negative grace period.
	ErrInvalidGracePeriod = errors.New("credentials: grace period must not be negative")

	// ErrNoRotationValueSource is the cause RotateDue reports for a due
	// credential when the service was built without
	// WithRotationValueSource: go-qrdb generates no credential values.
	ErrNoRotationValueSource = errors.New("credentials: no rotation value source configured")

	// ErrRotationMetaContended is returned when a rotation-policy update
	// loses its compare-and-swap on the metadata record more times than
	// the retry bound allows.
	ErrRotationMetaContended = errors.New("credentials: rotation metadata update contended")

	// ErrRotationClaimLost is returned when a scheduled rotation's commit
	// finds that its claim no longer holds: the credential was deleted,
	// rotated by another writer, or claimed again while the value source
	// ran. The rotation writes nothing further, so it never recreates a
	// deleted credential or overwrites a newer value.
	ErrRotationClaimLost = errors.New("credentials: scheduled rotation claim lost")

	// ErrInvalidMigrationResolution is returned when a migration conflict
	// is resolved by neither MigrationImport nor MigrationDiscard.
	ErrInvalidMigrationResolution = errors.New("credentials: migration resolution must be import or discard")

	// ErrMigrationConflictNotFound is returned when the named credential
	// has no unresolved migration conflict on this node.
	ErrMigrationConflictNotFound = errors.New("credentials: migration conflict not found")

	// ErrCorruptMigrationClaim is returned when a credential's migration
	// claim record exists but does not decode. Every verb on that name is
	// refused until an operator removes the record; a retry never helps,
	// and the record is never overwritten. The error names the credential,
	// never the record's bytes.
	ErrCorruptMigrationClaim = errors.New("credentials: migration claim is corrupt")

	// ErrUnknownBackend is the sentinel of *UnknownBackendError: the
	// configured credential backend name is not registered.
	ErrUnknownBackend = errors.New("credentials: credential backend not registered")

	// ErrInvalidBackend is the sentinel of *InvalidBackendError: a backend
	// registration or the backend a factory built is refused.
	ErrInvalidBackend = errors.New("credentials: invalid credential backend")

	// ErrReleaseOnEvidenceCustody is the sentinel of
	// *ReleaseOnEvidenceCustodyError: a credential with a release-on-evidence
	// policy cannot be kept in a provider-plaintext store.
	ErrReleaseOnEvidenceCustody = errors.New("credentials: release-on-evidence credential refused in a provider-plaintext store")

	// ErrMoveTargetExists is returned by MoveCredential when the target
	// backend already holds a credential of the name; nothing is moved.
	ErrMoveTargetExists = errors.New("credentials: move target already holds the credential")

	// ErrMoveSourceChanged is returned by MoveCredential when the source
	// credential changed while it was copied; the copy is withdrawn and the
	// source is left as it is.
	ErrMoveSourceChanged = errors.New("credentials: credential changed during move")
)

// ReleaseOnEvidenceCustodyError refuses a credential with a
// release-on-evidence policy in a store of custody class
// provider-plaintext, whose provider reads the value without the evidence
// the policy requires. It is returned on create, when the policy is added
// to an existing credential, and when a move targets such a store. It
// unwraps to ErrReleaseOnEvidenceCustody.
type ReleaseOnEvidenceCustodyError struct {
	// Name is the credential's name.
	Name string
	// Backend is the name of the refusing backend.
	Backend string
	// Custody is the refusing backend's custody class.
	Custody CustodyClass
}

// Error implements error.
func (e *ReleaseOnEvidenceCustodyError) Error() string {
	return "credentials: credential " + strconv.Quote(e.Name) +
		" has a release-on-evidence policy and is refused by backend " + strconv.Quote(e.Backend) +
		" (custody " + string(e.Custody) + ")"
}

// Unwrap returns ErrReleaseOnEvidenceCustody.
func (e *ReleaseOnEvidenceCustodyError) Unwrap() error { return ErrReleaseOnEvidenceCustody }

// UnknownBackendError reports, at start, a configured credential backend
// name that no RegisterBackend call registered. It unwraps to
// ErrUnknownBackend.
type UnknownBackendError struct {
	// Name is the configured backend name.
	Name string
	// Registered are the registered names, sorted.
	Registered []string
}

// Error implements error.
func (e *UnknownBackendError) Error() string {
	return "credentials: credential backend " + strconv.Quote(e.Name) +
		" is not registered (registered: " + strings.Join(e.Registered, ", ") + ")"
}

// Unwrap returns ErrUnknownBackend.
func (e *UnknownBackendError) Unwrap() error { return ErrUnknownBackend }

// InvalidBackendError reports a refused backend registration, a backend
// factory that failed, or a backend whose descriptor is not valid for the
// name it is registered under. errors.Is matches ErrInvalidBackend and,
// when set, Cause.
type InvalidBackendError struct {
	// Name is the backend name.
	Name string
	// Reason says what was refused.
	Reason string
	// Cause is the factory's error, nil otherwise.
	Cause error
}

// Error implements error.
func (e *InvalidBackendError) Error() string {
	msg := "credentials: credential backend " + strconv.Quote(e.Name) + ": " + e.Reason
	if e.Cause != nil {
		msg += ": " + e.Cause.Error()
	}
	return msg
}

// LifecycleInactiveError reports a lifecycle mutation refused because the
// cluster gate (SetSealedFormatGate) does not yet say every member reads
// this release's credential records. A member that predates them ignores
// the delete, destroy and metadata fields, so it would serve a deleted or
// destroyed credential and drop the fields on its next write. errors.Is
// matches ErrLifecycleInactive.
type LifecycleInactiveError struct {
	// Op is the refused operation.
	Op string
}

// Error implements error.
func (e *LifecycleInactiveError) Error() string {
	return "credentials: " + e.Op + ": credential lifecycle not active on every cluster member"
}

// Unwrap returns ErrLifecycleInactive.
func (e *LifecycleInactiveError) Unwrap() error { return ErrLifecycleInactive }

// ExpectedVersionInactiveError reports a store conditional on the
// credential's version refused because the cluster gate
// (SetExpectedVersionGate) does not yet say every member raises the version
// on a plain store. A member that predates that overwrites a value under the
// version it had, so a caller expecting that version would not see the store
// in between (docs/SPEC.md row credential-expected-version). errors.Is
// matches ErrExpectedVersionInactive.
type ExpectedVersionInactiveError struct {
	// Op is the refused operation.
	Op string
}

// Error implements error.
func (e *ExpectedVersionInactiveError) Error() string {
	return "credentials: " + e.Op + ": a cluster member may not raise the credential version on a plain store"
}

// Unwrap returns ErrExpectedVersionInactive.
func (e *ExpectedVersionInactiveError) Unwrap() error { return ErrExpectedVersionInactive }

// Unwrap returns ErrInvalidBackend and Cause.
func (e *InvalidBackendError) Unwrap() []error {
	if e.Cause == nil {
		return []error{ErrInvalidBackend}
	}
	return []error{ErrInvalidBackend, e.Cause}
}

// InvalidRotationPolicyError is returned by SetRotationPolicy for a policy
// the service will not store: an enabled policy with a non-positive
// interval or fewer than one retained version, or any policy on a manual
// service, whose values are non-resident and cannot be rotated unattended.
type InvalidRotationPolicyError struct {
	// Reason says which rule the policy broke.
	Reason string
}

// Error implements error.
func (e *InvalidRotationPolicyError) Error() string {
	return "credentials: invalid rotation policy: " + e.Reason
}

// RotationError reports why RotateDue did not rotate one due credential.
// RotateDue joins one per failed credential with errors.Join.
type RotationError struct {
	// Name is the credential that was due.
	Name string
	// Cause is the failure.
	Cause error
}

// Error implements error.
func (e *RotationError) Error() string {
	return "credentials: scheduled rotation of " + e.Name + ": " + e.Cause.Error()
}

// Unwrap returns the cause.
func (e *RotationError) Unwrap() error { return e.Cause }

// OperationError wraps a credential store or codec operation failure together
// with its underlying cause. It preserves errors.Is/errors.As against the
// cause, replacing the inline "credentials: <op>: %w" error-wrapping idiom.
type OperationError struct {
	// Op names the operation that failed (e.g. "list barrier",
	// "commit rotation", "decode meta").
	Op string
	// Cause is the underlying error.
	Cause error
}

// Error returns "credentials: <op>: <cause>".
func (e *OperationError) Error() string {
	return "credentials: " + e.Op + ": " + e.Cause.Error()
}

// Unwrap returns the underlying cause for errors.Is and errors.As support.
func (e *OperationError) Unwrap() error { return e.Cause }

// LayoutConflictError reports the credential names a move from an earlier
// credential store left in place because the new store already holds a
// record of that name. Neither copy is changed: the new store's records
// stay authoritative and the earlier store keeps its records of these
// names for an operator to reconcile. The message lists names only, never
// values.
type LayoutConflictError struct {
	// Names are the conflicting credential names, sorted.
	Names []string
	// Refused are the credentials, sorted, whose release-on-evidence
	// policy the new store's backend refuses (a provider-plaintext
	// custody class), or whose metadata does not decode so that policy
	// cannot be read: they are not moved.
	Refused []string
}

func (e *LayoutConflictError) Error() string {
	var parts []string
	if len(e.Names) > 0 {
		parts = append(parts, "the new credential store already holds records of "+strings.Join(e.Names, ", "))
	}
	if len(e.Refused) > 0 {
		parts = append(parts, "the new credential store's backend refuses the release-on-evidence policy of "+strings.Join(e.Refused, ", "))
	}
	return "credentials: " + strings.Join(parts, "; ") + "; their records stay in the earlier store"
}

// CredentialMigrationConflictError reports a credential whose node-local
// copy under the old "credentials/" layout differs from the replicated
// record another node already migrated to "__sys:credentials/". The node
// keeps its old records untouched until an operator resolves the conflict
// by importing or discarding the kept copy, so no secret is lost silently.
type CredentialMigrationConflictError struct {
	// Name is the credential name.
	Name string
	// Value reports that the current value differs.
	Value bool
	// Versions reports that the version history differs.
	Versions bool
	// Policy reports that the rotation policy differs.
	Policy bool
}

// Error implements error.
func (e *CredentialMigrationConflictError) Error() string {
	diff := e.Fields()
	if len(diff) == 0 {
		diff = append(diff, "record")
	}
	return "credentials: migration conflict for " + strconv.Quote(e.Name) +
		": local copy differs in " + strings.Join(diff, ", ")
}

// Fields returns the names of the parts that differ, in the order value,
// versions, policy.
func (e *CredentialMigrationConflictError) Fields() []string {
	var diff []string
	if e.Value {
		diff = append(diff, "value")
	}
	if e.Versions {
		diff = append(diff, "versions")
	}
	if e.Policy {
		diff = append(diff, "policy")
	}
	return diff
}
