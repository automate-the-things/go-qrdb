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
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Versioned credential types
// ---------------------------------------------------------------------------

// CredentialVersion describes a single version of a named credential.
type CredentialVersion = credentials.CredentialVersion

// RotateOptions configures a credential rotation operation.
type RotateOptions = credentials.RotateOptions

// RotateResult holds the result of a credential rotation.
type RotateResult = credentials.RotateResult

// RotationValueSource produces the new value of a scheduled credential
// rotation. Supply one to an embedded node with
// node.WithCredentialRotationValueSource, or to a versioned credential
// service with WithCredentialRotationValueSource.
type RotationValueSource = credentials.RotationValueSource

// ErrNoRotationValueSource is the cause a due rotation reports when no
// RotationValueSource is configured.
var ErrNoRotationValueSource = credentials.ErrNoRotationValueSource

// WithCredentialRotationValueSource sets the source a
// VersionedCredentialService draws scheduled rotation values from.
var WithCredentialRotationValueSource = credentials.WithRotationValueSource

// RotationPolicy schedules a credential's rotation: whether it is enabled,
// the interval, and how many prior versions to retain.
type RotationPolicy = credentials.RotationPolicy

// CredentialRotationPolicyStatus is a credential's rotation policy together
// with its next scheduled rotation, as the credential service reports it.
type CredentialRotationPolicyStatus = service.CredentialRotationPolicyStatus

// MigrationResolution is the operator's choice for a credential whose
// node-local copy conflicts with the replicated store during migration.
type MigrationResolution = credentials.MigrationResolution

const (
	// MigrationImport writes the node-local copy's current value as a new
	// version of the replicated record, retaining the version it replaces.
	MigrationImport = credentials.MigrationImport
	// MigrationDiscard drops the node-local copy and leaves the replicated
	// record as it is.
	MigrationDiscard = credentials.MigrationDiscard
)

// CredentialMigrationConflictError reports a credential whose node-local
// copy differs from the replicated store, and which parts differ.
type CredentialMigrationConflictError = credentials.CredentialMigrationConflictError

// ---------------------------------------------------------------------------
// Credential configuration
// ---------------------------------------------------------------------------

// CredentialConfig configures the versioned credential subsystem. (Aliases
// pkg/credentials.Config; named CredentialConfig to avoid colliding with
// other Config aliases in the flat SDK package.)
type CredentialConfig = credentials.Config

// CredentialStrategyManual is the manual credential rotation strategy
// identifier. (Aliases pkg/credentials.StrategyManual.)
const CredentialStrategyManual = credentials.StrategyManual

// CredentialStrategyBarrier is the barrier-sealed credential strategy
// identifier: credentials are stored encrypted through the seal
// StorageBarrier. (Aliases pkg/credentials.StrategyBarrier.)
const CredentialStrategyBarrier = credentials.StrategyBarrier

// ---------------------------------------------------------------------------
// Sentinel errors
// ---------------------------------------------------------------------------

// ErrCredentialNotFound is returned when a named credential does not exist.
var ErrCredentialNotFound = credentials.ErrCredentialNotFound

// ErrEmptyCredentialName is returned when a credential name is empty.
var ErrEmptyCredentialName = credentials.ErrEmptyCredentialName

// ErrEmptyCredentialValue is returned when a credential value is empty.
var ErrEmptyCredentialValue = credentials.ErrEmptyCredentialValue

// ErrEnumerationNotSupported is returned when the backend cannot enumerate
// credentials.
var ErrEnumerationNotSupported = credentials.ErrEnumerationNotSupported

// ErrInvalidGracePeriod is returned when a rotation grace period is invalid.
var ErrInvalidGracePeriod = credentials.ErrInvalidGracePeriod

// ErrInvalidStrategy is returned when a credential rotation strategy is
// invalid.
var ErrInvalidStrategy = credentials.ErrInvalidStrategy

// ErrVersionExpired is returned when a credential version has expired.
var ErrVersionExpired = credentials.ErrVersionExpired

// ErrVersionNotFound is returned when a credential version does not exist.
var ErrVersionNotFound = credentials.ErrVersionNotFound

// ---------------------------------------------------------------------------
// Versioned credential service constructor
// ---------------------------------------------------------------------------

// NewVersionedCredentialService creates a new versioned credential service
// (pkg/credentials.CredentialService) backed by the given barrier. This is
// distinct from NewCredentialService, which wraps the result in the
// service-layer CredentialServicer.
var NewVersionedCredentialService = credentials.NewCredentialService

// VersionedCredentialService is the concrete versioned credential store
// (pkg/credentials.CredentialService), distinct from the service-layer
// CredentialService alias.
type VersionedCredentialService = credentials.CredentialService
