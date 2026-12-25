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

package transport

import "time"

// TenantDEKRequest names the tenant a keyring call acts on. Empty means the
// caller's own tenant, which is also the only tenant the server accepts: a
// request naming another tenant is refused, from the system tenant too.
// KeyName, on status and rotate, names one of the tenant's named keys;
// empty means the tenant's default keyring.
type TenantDEKRequest struct {
	TenantID string `json:"tenant_id,omitempty"`
	KeyName  string `json:"key_name,omitempty"`
}

// TenantDEKRetireRequest names the key version to retire.
type TenantDEKRetireRequest struct {
	TenantID string `json:"tenant_id,omitempty"`
	Version  uint64 `json:"version"`
}

// TenantDEKRewrapKeyRequest names the key version to wrap again under the
// currently configured wrapping key. An empty KeyName is the default keyring.
type TenantDEKRewrapKeyRequest struct {
	TenantID string `json:"tenant_id,omitempty"`
	KeyName  string `json:"key_name,omitempty"`
	Version  uint64 `json:"version"`
}

// TenantDEKVersion describes one keyring version.
type TenantDEKVersion struct {
	Version   uint64    `json:"version"`
	CreatedAt time.Time `json:"created_at"`
	// RetiredAt is set once the version's key has been destroyed.
	RetiredAt *time.Time `json:"retired_at,omitempty"`
	// ProviderID is the keywrap.Provider ID that wrapped this version's
	// key -- never the key itself. Empty for a retired version.
	ProviderID string `json:"provider_id,omitempty"`
	// KeyRef is the tenant-scoped key reference the provider wrapped it
	// under. Empty for a retired version.
	KeyRef string `json:"key_ref,omitempty"`
}

// TenantDEKStatusResponse describes a tenant's default keyring or one of its
// named keys. It never carries key material. CurrentVersion 0 means the
// tenant has no default keyring yet; the first encrypt or rotate creates
// version 1. KeyName, DisabledAt and DestroyedAt are set only for a named
// key, and absent from the default keyring's JSON.
type TenantDEKStatusResponse struct {
	TenantID       string             `json:"tenant_id"`
	Algorithm      string             `json:"algorithm"`
	CurrentVersion uint64             `json:"current_version"`
	Versions       []TenantDEKVersion `json:"versions"`
	KeyName        string             `json:"key_name,omitempty"`
	// DisabledAt is set once the named key has been disabled.
	DisabledAt *time.Time `json:"disabled_at,omitempty"`
	// DestroyedAt is set once the named key's material has been destroyed.
	DestroyedAt *time.Time `json:"destroyed_at,omitempty"`
}

// TenantDEKEncryptRequest carries data to seal under the current version of
// the named key KeyName, or of the tenant's default keyring when KeyName is
// empty. AAD is bound into the ciphertext and must be presented unchanged to
// decrypt and rewrap. Byte fields are base64 in JSON.
type TenantDEKEncryptRequest struct {
	TenantID  string `json:"tenant_id,omitempty"`
	KeyName   string `json:"key_name,omitempty"`
	Plaintext []byte `json:"plaintext"`
	AAD       []byte `json:"aad,omitempty"`
}

// TenantDEKEncryptResponse carries the opaque ciphertext and the key version
// it was sealed under. The version is informational: the ciphertext carries
// it internally.
type TenantDEKEncryptResponse struct {
	Ciphertext []byte `json:"ciphertext"`
	Version    uint64 `json:"version"`
}

// TenantDEKDecryptRequest carries a ciphertext and its associated data.
// KeyName names the key it was sealed under; empty means the tenant's default
// keyring.
type TenantDEKDecryptRequest struct {
	TenantID   string `json:"tenant_id,omitempty"`
	KeyName    string `json:"key_name,omitempty"`
	Ciphertext []byte `json:"ciphertext"`
	AAD        []byte `json:"aad,omitempty"`
}

// TenantDEKDecryptResponse carries the plaintext and the key version it was
// sealed under.
type TenantDEKDecryptResponse struct {
	Plaintext []byte `json:"plaintext"`
	Version   uint64 `json:"version"`
}

// TenantDEKRewrapRequest carries a ciphertext to move to the current key
// version.
type TenantDEKRewrapRequest struct {
	TenantID   string `json:"tenant_id,omitempty"`
	Ciphertext []byte `json:"ciphertext"`
	AAD        []byte `json:"aad,omitempty"`
}

// TenantDEKRewrapResponse carries the re-sealed ciphertext. FromVersion and
// ToVersion are equal when the input was already current, in which case the
// ciphertext is returned unchanged.
type TenantDEKRewrapResponse struct {
	Ciphertext  []byte `json:"ciphertext"`
	FromVersion uint64 `json:"from_version"`
	ToVersion   uint64 `json:"to_version"`
}

// TenantDEKKeyRequest names one of the caller's named keys. KeyName is 1 to
// 128 bytes of [A-Za-z0-9._-], starting with a letter or digit.
type TenantDEKKeyRequest struct {
	TenantID string `json:"tenant_id,omitempty"`
	KeyName  string `json:"key_name"`
}

// TenantDEKKey describes one named key: its name, current version and state.
// It never carries key material: ProviderID and KeyRef name the KEK that
// wrapped the current version's key, and are empty once the key is
// destroyed.
type TenantDEKKey struct {
	TenantID       string    `json:"tenant_id"`
	Name           string    `json:"name"`
	Algorithm      string    `json:"algorithm"`
	CurrentVersion uint64    `json:"current_version"`
	CreatedAt      time.Time `json:"created_at"`
	// DisabledAt is set once the key has been disabled.
	DisabledAt *time.Time `json:"disabled_at,omitempty"`
	// DestroyedAt is set once the key's material has been destroyed.
	DestroyedAt *time.Time `json:"destroyed_at,omitempty"`
	ProviderID  string     `json:"provider_id,omitempty"`
	KeyRef      string     `json:"key_ref,omitempty"`
}

// TenantDEKListKeysResponse lists the caller's named keys, sorted by name;
// each key names its tenant. Keys is never null: a tenant with no named key
// gets an empty list.
type TenantDEKListKeysResponse struct {
	Keys []TenantDEKKey `json:"keys"`
}
