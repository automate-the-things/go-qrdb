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

import "github.com/jeremyhahn/go-qrdb/pkg/credentials"

// ---------------------------------------------------------------------------
// Credential backends (aliases of pkg/credentials). A backend keeps a
// credential service's records; "local", the barrier store, is built in.
// Other backends register with RegisterCredentialBackend and are selected
// by CredentialConfig.Backend. pkg/credentials/credtest is the conformance
// suite a backend passes.
// ---------------------------------------------------------------------------

// CredentialBackend keeps a credential service's records.
type CredentialBackend = credentials.Backend

// CredentialBackendDescriptor names a backend, its provider and its
// custody class.
type CredentialBackendDescriptor = credentials.BackendDescriptor

// CredentialBackendFactory builds a registered backend from its options.
type CredentialBackendFactory = credentials.BackendFactory

// CredentialCustodyClass names who can read a credential's value at rest.
type CredentialCustodyClass = credentials.CustodyClass

// CredentialRead is one read of a credential: its value, the version read,
// the backend and the custody class recorded for the version.
type CredentialRead = credentials.CredentialRead

// UnknownCredentialBackendError reports a configured backend name that is
// not registered.
type UnknownCredentialBackendError = credentials.UnknownBackendError

// InvalidCredentialBackendError reports a refused backend registration or
// backend.
type InvalidCredentialBackendError = credentials.InvalidBackendError

const (
	// CredentialBackendLocal is the built-in backend, the barrier store.
	CredentialBackendLocal = credentials.LocalBackend

	// CredentialCustodyPlatform: held under the platform's own keys.
	CredentialCustodyPlatform = credentials.CustodyPlatform
	// CredentialCustodyProviderEnvelope: the provider stores the value
	// wrapped under a key the provider holds.
	CredentialCustodyProviderEnvelope = credentials.CustodyProviderEnvelope
	// CredentialCustodyProviderPlaintext: the provider reads the value in
	// the clear.
	CredentialCustodyProviderPlaintext = credentials.CustodyProviderPlaintext
)

var (
	// RegisterCredentialBackend registers a backend factory by name.
	RegisterCredentialBackend = credentials.RegisterBackend

	// RegisteredCredentialBackends returns the registered backend names.
	RegisteredCredentialBackends = credentials.RegisteredBackends

	// ErrUnknownCredentialBackend matches UnknownCredentialBackendError.
	ErrUnknownCredentialBackend = credentials.ErrUnknownBackend

	// ErrInvalidCredentialBackend matches InvalidCredentialBackendError.
	ErrInvalidCredentialBackend = credentials.ErrInvalidBackend
)
