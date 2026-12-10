// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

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
