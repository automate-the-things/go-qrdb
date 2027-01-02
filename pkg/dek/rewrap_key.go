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

import (
	"bytes"
	"context"
	"encoding/json"
	"unicode/utf8"

	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// RewrapKey replaces the wrapped form of one key version: it unwraps the key
// under the provider and key reference the record names, wraps the same key
// under the ones this keyring is configured with, and records the new
// wrapping. The key itself does not change, so every ciphertext under the
// version still decrypts. An empty keyName is the tenant's default keyring.
//
// The replacement is one compare-and-swap against the bytes read, never
// retried: if the record changed meanwhile nothing is written and the result
// is *ConcurrentUpdateError. The key is always wrapped again, even when the
// record already names the configured provider and key reference, since
// neither tells whether the wrapping key behind the reference has moved on.
//
// A disabled key is rewrapped like any other, so a retiring wrapping key can
// be withdrawn without losing it.
func (k *Keyring) RewrapKey(ctx context.Context, tenantID, keyName string, version uint64) (*Status, error) {
	const op = "RewrapKey"
	if tenantID == "" {
		return nil, &InvalidInputError{Op: op, Field: "tenant ID"}
	}
	if keyName != "" {
		if err := validateKeyName(op, keyName); err != nil {
			return nil, err
		}
	}
	if version == 0 {
		return nil, &InvalidInputError{Op: op, Field: "version"}
	}
	store, err := k.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	rec, raw, err := k.readAt(ctx, tenantID, store, keyName)
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(raw)
	v, err := rewrapTarget(tenantID, keyName, version, rec)
	if err != nil {
		return nil, err
	}
	if err := k.replaceWrapping(ctx, tenantID, v); err != nil {
		return nil, err
	}
	// The provider may return the wrapping already stored. The revision keeps
	// the bytes written different from the bytes read all the same, so of two
	// callers that read the same record only one can win.
	rec.Revision++
	next, err := json.Marshal(rec)
	if err != nil {
		return nil, &CorruptKeyringError{TenantID: tenantID, Err: err}
	}
	defer secure.Wipe(next)
	written, err := store.CompareAndSwap(ctx, recordKey(keyName), raw, next)
	if err != nil {
		return nil, &StoreError{TenantID: tenantID, Op: "write", Err: err}
	}
	if !written {
		return nil, &ConcurrentUpdateError{TenantID: tenantID, Attempts: 1}
	}
	return rec.status(tenantID), nil
}

// rewrapTarget returns the version of rec that RewrapKey replaces the
// wrapping of, refusing one that holds no key. rec is nil when no record is
// stored: an unknown named key, or a default keyring without versions.
func rewrapTarget(tenantID, keyName string, version uint64, rec *keyringRecord) (*versionRecord, error) {
	if rec == nil {
		if keyName != "" {
			return nil, &UnknownKeyError{TenantID: tenantID, KeyName: keyName}
		}
		return nil, &UnknownVersionError{TenantID: tenantID, Version: version}
	}
	if rec.DestroyedAt != nil {
		return nil, &KeyDestroyedError{TenantID: tenantID, KeyName: keyName}
	}
	v := rec.find(version)
	if v == nil {
		return nil, &UnknownVersionError{TenantID: tenantID, Version: version}
	}
	if v.RetiredAt != nil {
		return nil, &VersionRetiredError{TenantID: tenantID, Version: version}
	}
	return v, nil
}

// replaceWrapping unwraps v's key as v records it and wraps it, behind the
// same algorithm header, under the configured provider and key reference,
// updating v only once both have succeeded. A destination the record cannot
// name is refused before any provider is called: JSON replaces bytes that are
// not UTF-8, so the stored reference would no longer be the one the key was
// wrapped under.
func (k *Keyring) replaceWrapping(ctx context.Context, tenantID string, v *versionRecord) error {
	keyRef := k.keyRefFunc(tenantID)
	var reason string
	switch {
	case keyRef == "":
		reason = "empty key reference"
	case !utf8.ValidString(keyRef):
		reason = "key reference is not valid UTF-8"
	case !utf8.ValidString(k.providerID):
		reason = "provider ID is not valid UTF-8"
	}
	if reason != "" {
		return &KeyWrapFailedError{TenantID: tenantID, Version: v.Version, Err: &recordShapeError{reason: reason}}
	}
	plain, err := k.unwrapVersion(ctx, tenantID, v)
	if err != nil {
		return err
	}
	defer secure.Wipe(plain)
	provider, err := keywrap.Lookup(k.keyWrap, k.providerID)
	if err != nil {
		return wrapKeyWrapLookupError(err, tenantID, v.Version)
	}
	wrapped, err := provider.Wrap(ctx, keyRef, plain)
	if err != nil {
		return wrapKeyWrapLookupError(err, tenantID, v.Version)
	}
	// This overwrites the only copy of the key, so a provider that returns
	// nothing must not be recorded.
	if len(wrapped) == 0 {
		return &KeyWrapFailedError{TenantID: tenantID, Version: v.Version, Err: &recordShapeError{reason: "empty wrapped key"}}
	}
	// A provider may wrap in place and return the slice it was handed, which
	// is wiped on return.
	v.WrappedKey, v.ProviderID, v.KeyRef = bytes.Clone(wrapped), k.providerID, keyRef
	return nil
}
