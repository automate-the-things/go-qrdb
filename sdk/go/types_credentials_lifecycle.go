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
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// CredentialInfo is a credential's state without its value: current
// version, soft-delete time, destroyed versions and metadata.
type CredentialInfo = credentials.CredentialInfo

// KeyWrapper wraps and unwraps the credential data key.
type KeyWrapper = credentials.KeyWrapper

// CredentialLifecycleServicer is the service surface of the credential
// lifecycle verbs: soft delete, undelete, destroy, metadata and describe.
type CredentialLifecycleServicer = service.CredentialLifecycleServicer

// Request and response types of the credential lifecycle verbs.
type (
	CredentialSoftDeleteRequest      = transport.CredentialSoftDeleteRequest
	CredentialUndeleteRequest        = transport.CredentialUndeleteRequest
	CredentialDestroyVersionsRequest = transport.CredentialDestroyVersionsRequest
	CredentialSetMetadataRequest     = transport.CredentialSetMetadataRequest
	CredentialDescribeRequest        = transport.CredentialDescribeRequest
	CredentialDescribeResponse       = transport.CredentialDescribeResponse
)

// Response types of the credential data-key verbs.
type (
	CredentialKeyWrapping       = transport.CredentialKeyWrapping
	CredentialKeyStatusResponse = transport.CredentialKeyStatusResponse
)

// NewSoftwareKeyWrapper returns the software key-wrap strategy over a
// 32-byte key-encryption key.
var NewSoftwareKeyWrapper = credentials.NewSoftwareKeyWrapper

// WithKeyWrapper selects the key-wrap strategy of a credential service.
var WithKeyWrapper = credentials.WithKeyWrapper

// Credential lifecycle errors.
var (
	// ErrCredentialDeleted refuses a read of a soft-deleted credential.
	ErrCredentialDeleted = credentials.ErrCredentialDeleted
	// ErrVersionDestroyed refuses a read of a destroyed version.
	ErrVersionDestroyed = credentials.ErrVersionDestroyed
	// ErrInvalidMetadata refuses metadata over the key or size limits.
	ErrInvalidMetadata = credentials.ErrInvalidMetadata
	// ErrKeyWrapStrategyMismatch reports a data key wrapped by another
	// key-wrap strategy than the configured one.
	ErrKeyWrapStrategyMismatch = credentials.ErrKeyWrapStrategyMismatch
	// ErrDataKeyMissing reports sealed credential values without a data key.
	ErrDataKeyMissing = credentials.ErrDataKeyMissing
	// ErrSealedValueCorrupt reports a sealed value that does not open.
	ErrSealedValueCorrupt = credentials.ErrSealedValueCorrupt
)
