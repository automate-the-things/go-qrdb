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

import "github.com/jeremyhahn/go-qrdb/pkg/dek"

// ---------------------------------------------------------------------------
// Tenant DEK provider seam
//
// A tenant's data-encryption keys live behind a DEKProvider. The default is
// the software keyring; an embedder that keeps tenant keys in a device
// implements these types and passes its provider to node.WithDEKProvider. The
// seam carries operations, never keys. (Aliases pkg/dek.)
// ---------------------------------------------------------------------------

// DEKProvider is the engine of a tenant's default keyring: status, rotate,
// retire, encrypt, decrypt and rewrap. Every provider implements it; it is
// what node.WithDEKProvider takes. (Aliases pkg/dek.Provider.)
type DEKProvider = dek.Provider

// DEKNamedProvider is the optional half that serves a tenant's named keys. A
// provider implements it on the same value; without it every named-key call
// is answered with *DEKUnsupportedError. (Aliases pkg/dek.NamedProvider.)
type DEKNamedProvider = dek.NamedProvider

// DEKKeyRewrapper is the optional half that wraps a key version again under
// another wrapping key. A provider implements it on the same value; without
// it the call is answered with *DEKUnsupportedError. (Aliases
// pkg/dek.KeyRewrapper.)
type DEKKeyRewrapper = dek.KeyRewrapper

// ---------------------------------------------------------------------------
// Results a provider returns
// ---------------------------------------------------------------------------

// DEKStatus is what a provider returns to describe a keyring or a named key:
// its current version, its versions and its state, never key bytes. (Aliases
// pkg/dek.Status.)
type DEKStatus = dek.Status

// DEKVersionInfo is how a provider describes one key version in a DEKStatus.
// (Aliases pkg/dek.VersionInfo.)
type DEKVersionInfo = dek.VersionInfo

// DEKSealed is what a provider returns from an encrypt: the opaque ciphertext
// and the version that sealed it. (Aliases pkg/dek.Sealed.)
type DEKSealed = dek.Sealed

// DEKOpened is what a provider returns from a decrypt: the plaintext and the
// version that had sealed it. (Aliases pkg/dek.Opened.)
type DEKOpened = dek.Opened

// DEKRewrapped is what a provider returns from a rewrap: the ciphertext under
// the current version, and the versions it moved between. (Aliases
// pkg/dek.Rewrapped.)
type DEKRewrapped = dek.Rewrapped

// DEKKeyInfo is how a provider describes one named key in a listing. (Aliases
// pkg/dek.KeyInfo.)
type DEKKeyInfo = dek.KeyInfo

// ---------------------------------------------------------------------------
// Errors a provider returns, each as a pointer
// ---------------------------------------------------------------------------

// DEKInvalidInputError is what a provider returns for a missing or malformed
// argument, such as a key name outside the allowed form. (Aliases
// pkg/dek.InvalidInputError.)
type DEKInvalidInputError = dek.InvalidInputError

// DEKMalformedCiphertextError is what a provider returns for input that is
// not one of its ciphertexts. (Aliases pkg/dek.MalformedCiphertextError.)
type DEKMalformedCiphertextError = dek.MalformedCiphertextError

// DEKAuthenticationFailedError is what a provider returns for a ciphertext
// that does not authenticate. It does not say why: tampering, other
// associated data and another tenant's ciphertext are one answer. (Aliases
// pkg/dek.AuthenticationFailedError.)
type DEKAuthenticationFailedError = dek.AuthenticationFailedError

// DEKUnknownVersionError is what a provider returns for a key version that
// never existed. (Aliases pkg/dek.UnknownVersionError.)
type DEKUnknownVersionError = dek.UnknownVersionError

// DEKVersionRetiredError is what a provider returns for a key version whose
// key was destroyed. (Aliases pkg/dek.VersionRetiredError.)
type DEKVersionRetiredError = dek.VersionRetiredError

// DEKRetireCurrentVersionError is what a provider returns when asked to retire
// the current version. (Aliases pkg/dek.RetireCurrentVersionError.)
type DEKRetireCurrentVersionError = dek.RetireCurrentVersionError

// DEKConcurrentUpdateError is what a provider returns for a change that lost
// to another writer and changed nothing. (Aliases
// pkg/dek.ConcurrentUpdateError.)
type DEKConcurrentUpdateError = dek.ConcurrentUpdateError

// DEKUnknownKeyError is what a provider returns for a key name the tenant
// never created. (Aliases pkg/dek.UnknownKeyError.)
type DEKUnknownKeyError = dek.UnknownKeyError

// DEKKeyExistsError is what a provider returns for a create under a taken
// name; a destroyed key keeps its name. (Aliases pkg/dek.KeyExistsError.)
type DEKKeyExistsError = dek.KeyExistsError

// DEKKeyDisabledError is what a provider returns for an encrypt, a decrypt or
// a rotate under a disabled key. (Aliases pkg/dek.KeyDisabledError.)
type DEKKeyDisabledError = dek.KeyDisabledError

// DEKKeyDestroyedError is what a provider returns for a use of a key whose
// material was destroyed. (Aliases pkg/dek.KeyDestroyedError.)
type DEKKeyDestroyedError = dek.KeyDestroyedError

// DEKUnsupportedError is what a provider returns for an operation its device
// cannot do, and what a caller gets when the provider has no such half.
// (Aliases pkg/dek.UnsupportedError.)
type DEKUnsupportedError = dek.UnsupportedError
