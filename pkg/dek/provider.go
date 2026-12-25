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

package dek

import "context"

// Provider is the tenant DEK seam: the engine behind a tenant's keyring that
// seals and opens the caller's data.
//
// Every method acts on the tenant it is given. Tenant scoping -- a request may
// reach only the caller's own keyring -- is enforced above this interface, by
// service.DEKService, so an implementation sees only the tenant already
// resolved.
//
// The interface carries operations, not keys. A caller hands over plaintext
// and receives ciphertext, or the reverse; no method returns a key, and none
// takes one. That is what lets a hardware-backed implementation satisfy it: it
// holds each tenant's versioned keys in a device that never exports them and
// runs the AEAD, the rotation and the retirement there. A Provider that
// returned or required a raw key would be a gap in this seam.
//
// Keyring is the software default. It keeps every version's key in the
// tenant's own replicated store, wrapped under a KEK from the keywrap seam, so
// keywrap.Provider stays the key-wrap seam and is distinct from this one:
// keywrap wraps a key a Keyring holds, a Provider replaces the Keyring.
// A composer injects its own through server.WithDEKProvider.
//
// Semantics every implementation preserves, because the transports and the
// documentation promise them:
//
//   - Encrypt seals under the current version and binds the tenant and the
//     caller's associated data; a ciphertext moved to another tenant, or
//     opened with other associated data, fails to decrypt.
//   - Rotate adds a version and makes it current; earlier versions keep
//     decrypting.
//   - Rewrap moves a ciphertext to the current version without returning its
//     plaintext.
//   - Retire destroys an old version's key, irreversibly; the current version
//     is refused.
//   - Status reports versions and their wrapping metadata, never key bytes.
type Provider interface {
	// Status reports the tenant's keyring versions.
	Status(ctx context.Context, tenantID string) (*Status, error)

	// Rotate adds a key version and makes it current.
	Rotate(ctx context.Context, tenantID string) (*Status, error)

	// Retire destroys an old key version. The current version is refused.
	Retire(ctx context.Context, tenantID string, version uint64) (*Status, error)

	// Encrypt seals plaintext under the current version, binding aad.
	Encrypt(ctx context.Context, tenantID string, plaintext, aad []byte) (*Sealed, error)

	// Decrypt opens a ciphertext sealed for the same tenant and aad.
	Decrypt(ctx context.Context, tenantID string, ciphertext, aad []byte) (*Opened, error)

	// Rewrap re-seals a ciphertext under the current version without
	// returning its plaintext.
	Rewrap(ctx context.Context, tenantID string, ciphertext, aad []byte) (*Rewrapped, error)
}

// NamedProvider is the optional named-key half of the tenant DEK seam: a
// tenant's named data-encryption keys beside its default keyring. It is a
// second interface on the same value server.WithDEKProvider supplies, so a
// composer's Provider that does not implement it still compiles and is
// answered with *UnsupportedError for every named-key call.
//
// Every method takes a non-empty key name: 1 to 128 bytes of
// [A-Za-z0-9._-], starting with a letter or digit; anything else is
// *InvalidInputError. The default keyring is reached through Provider, and
// the service maps an empty key name to it.
//
// Semantics every implementation preserves:
//
//   - Two names in one tenant, and one name in two tenants, are separate
//     keys: a ciphertext sealed under one fails to decrypt under the other.
//   - A ciphertext sealed under a named key never opens under the default
//     keyring, and the reverse.
//   - A created name stays taken, destroyed or not (*KeyExistsError).
//   - A disabled key refuses encrypt, decrypt and rotate with
//     *KeyDisabledError; disabling is one-way.
//   - DecryptKey checks the key before the ciphertext: an unknown,
//     destroyed or disabled key reports *UnknownKeyError,
//     *KeyDestroyedError or *KeyDisabledError for any ciphertext,
//     malformed or not.
//   - ListKeys is complete or an error: a record it cannot read fails the
//     call rather than being left out.
//   - A destroyed key's material is gone; status keeps its versions and
//     timestamps.
//   - No method returns a key, wrapped or raw.
type NamedProvider interface {
	// CreateKey creates a named key at version 1.
	CreateKey(ctx context.Context, tenantID, keyName string) (*Status, error)

	// KeyStatus reports a named key's versions and state.
	KeyStatus(ctx context.Context, tenantID, keyName string) (*Status, error)

	// ListKeys lists the tenant's named keys, sorted by name.
	ListKeys(ctx context.Context, tenantID string) ([]KeyInfo, error)

	// RotateKey adds a version to a named key and makes it current.
	RotateKey(ctx context.Context, tenantID, keyName string) (*Status, error)

	// DisableKey disables a named key.
	DisableKey(ctx context.Context, tenantID, keyName string) (*Status, error)

	// DestroyKey destroys a named key's material, keeping its name taken.
	DestroyKey(ctx context.Context, tenantID, keyName string) (*Status, error)

	// EncryptKey seals plaintext under a named key's current version.
	EncryptKey(ctx context.Context, tenantID, keyName string, plaintext, aad []byte) (*Sealed, error)

	// DecryptKey opens a ciphertext sealed under the same named key.
	DecryptKey(ctx context.Context, tenantID, keyName string, ciphertext, aad []byte) (*Opened, error)
}

// KeyRewrapper is the optional half of the tenant DEK seam that moves a key
// version to another wrapping key. Like NamedProvider it is a further
// interface on the value server.WithDEKProvider supplies: a Provider without
// it is answered with *UnsupportedError.
//
// Semantics every implementation preserves:
//
//   - The key itself does not change: every ciphertext under the version
//     still decrypts.
//   - The replacement is guarded: a rewrap takes effect only if the key's
//     record has not changed since the rewrap read it, and otherwise fails
//     with *ConcurrentUpdateError having changed nothing. So of two rewraps
//     that read the same record, one fails. This is promised for the rewrap
//     alone: a change it races, such as a rotation, may retry and succeed.
//   - A disabled key is rewrapped. A destroyed key, a retired version, an
//     unknown version and an unknown key are refused with
//     *KeyDestroyedError, *VersionRetiredError, *UnknownVersionError and
//     *UnknownKeyError.
//   - A failed unwrap or wrap leaves the stored key as it was.
//   - It returns no key, wrapped or raw.
type KeyRewrapper interface {
	// RewrapKey wraps one key version again under the currently configured
	// wrapping key. An empty key name is the tenant's default keyring.
	RewrapKey(ctx context.Context, tenantID, keyName string, version uint64) (*Status, error)
}

// Compile-time checks that the software default satisfies the seam.
var (
	_ Provider      = (*Keyring)(nil)
	_ NamedProvider = (*Keyring)(nil)
	_ KeyRewrapper  = (*Keyring)(nil)
)
