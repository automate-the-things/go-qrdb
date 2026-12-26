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
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// Named keys.
//
// A tenant keeps any number of named keys beside its default keyring. Each
// named key is its own record in the tenant's resolved store, at
// namedKeyPrefix + name, in the default keyring's record format plus the
// record's own name and, once set, its disabled and destroyed timestamps.
// One record per name keeps keys independent: an operation on one name
// never contends with another name's compare-and-swap.
//
// A named key's ciphertext carries namedCiphertextFormat in its header and
// binds the key name into the AEAD after the tenant ID, so it never opens
// under the default keyring or under another name, and the reverse.
const (
	// namedKeyPrefix is the store key prefix of named key records, beside
	// keyringStoreKey in the same tenant store.
	namedKeyPrefix = "__sys:dek/keys/"

	// namedCiphertextFormat is the ciphertext format byte of a named key.
	namedCiphertextFormat = 2

	// maxKeyNameLen bounds a key name in bytes.
	maxKeyNameLen = 128
)

// KeyInfo describes one named key in a listing. It never carries key
// material: ProviderID and KeyRef name the KEK that wrapped the current
// version's key, and are empty once the key is destroyed.
type KeyInfo struct {
	TenantID  string
	Name      string
	Algorithm string
	// Current is the version new encryptions use.
	Current uint64
	// CreatedAt is when the key's first version was created.
	CreatedAt   time.Time
	DisabledAt  *time.Time
	DestroyedAt *time.Time
	ProviderID  string
	KeyRef      string
}

// recordKey is the store key of keyName's record: the default keyring's when
// keyName is empty.
func recordKey(keyName string) string {
	if keyName == "" {
		return keyringStoreKey
	}
	return namedKeyPrefix + keyName
}

// validateKeyName checks a key name before any store access: 1 to
// maxKeyNameLen bytes of [A-Za-z0-9._-], starting with a letter or digit. The
// charset has no "/", so a name is always one segment of its store key.
func validateKeyName(op, keyName string) error {
	if keyName == "" {
		return &InvalidInputError{Op: op, Field: "key name"}
	}
	if len(keyName) > maxKeyNameLen {
		return &InvalidInputError{Op: op, Field: "key name", Reason: "is longer than 128 bytes"}
	}
	if !isAlnum(keyName[0]) {
		return &InvalidInputError{Op: op, Field: "key name", Reason: "must start with a letter or digit"}
	}
	for i := 0; i < len(keyName); i++ {
		c := keyName[i]
		if !isAlnum(c) && c != '.' && c != '_' && c != '-' {
			return &InvalidInputError{Op: op, Field: "key name", Reason: "may hold only A-Z, a-z, 0-9, '.', '_' and '-'"}
		}
	}
	return nil
}

func isAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// namedStore validates the tenant and the key name, then resolves the
// tenant's store.
func (k *Keyring) namedStore(ctx context.Context, op, tenantID, keyName string) (kvstore.AtomicKVStore, error) {
	if tenantID == "" {
		return nil, &InvalidInputError{Op: op, Field: "tenant ID"}
	}
	if err := validateKeyName(op, keyName); err != nil {
		return nil, err
	}
	return k.store(ctx, tenantID)
}

// usable refuses a named key that does not exist (nil or an empty record),
// is destroyed, or is disabled. A destroyed key is reported as destroyed
// even when it was disabled first.
func usable(tenantID, keyName string, rec *keyringRecord) error {
	switch {
	case rec == nil || len(rec.Versions) == 0:
		return &UnknownKeyError{TenantID: tenantID, KeyName: keyName}
	case rec.DestroyedAt != nil:
		return &KeyDestroyedError{TenantID: tenantID, KeyName: keyName}
	case rec.DisabledAt != nil:
		return &KeyDisabledError{TenantID: tenantID, KeyName: keyName, DisabledAt: *rec.DisabledAt}
	}
	return nil
}

// CreateKey creates the tenant's named key keyName at version 1, wrapped
// under the configured provider and key reference. A name the tenant already
// holds, destroyed or not, is refused with *KeyExistsError; of two concurrent
// creates of one name, exactly one succeeds.
func (k *Keyring) CreateKey(ctx context.Context, tenantID, keyName string) (*Status, error) {
	store, err := k.namedStore(ctx, "CreateKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	existing, _, err := k.readAt(ctx, tenantID, store, keyName)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return nil, &KeyExistsError{TenantID: tenantID, KeyName: keyName}
	}
	rec := &keyringRecord{Format: recordFormat, Name: keyName}
	if err := k.addVersion(ctx, tenantID, rec); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, &CorruptKeyringError{TenantID: tenantID, Err: err}
	}
	written, err := store.PutIfAbsent(ctx, recordKey(keyName), raw)
	secure.Wipe(raw)
	if err != nil {
		return nil, &StoreError{TenantID: tenantID, Op: "write", Err: err}
	}
	if !written {
		return nil, &KeyExistsError{TenantID: tenantID, KeyName: keyName}
	}
	return rec.status(tenantID), nil
}

// KeyStatus reports the named key's versions and state. An unknown name is
// *UnknownKeyError; a disabled or destroyed key reports its timestamps.
func (k *Keyring) KeyStatus(ctx context.Context, tenantID, keyName string) (*Status, error) {
	store, err := k.namedStore(ctx, "KeyStatus", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	rec, _, err := k.readAt(ctx, tenantID, store, keyName)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, &UnknownKeyError{TenantID: tenantID, KeyName: keyName}
	}
	return rec.status(tenantID), nil
}

// ListKeys lists every named key of the tenant, destroyed ones included,
// sorted by name. The default keyring is not a named key and is not listed.
//
// The names come from the store's key listing and each record is then read
// on its own, so a record that cannot be read fails the whole call: the
// listing is complete or it is an error, never a silent subset. Values are
// read with Get, which hands back the caller's own copy; nothing a store
// lends during a scan is held or wiped.
func (k *Keyring) ListKeys(ctx context.Context, tenantID string) ([]KeyInfo, error) {
	if tenantID == "" {
		return nil, &InvalidInputError{Op: "ListKeys", Field: "tenant ID"}
	}
	store, err := k.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	stored, err := store.List(ctx, namedKeyPrefix)
	if err != nil {
		return nil, &StoreError{TenantID: tenantID, Op: "list", Err: err}
	}
	keys := make([]KeyInfo, 0, len(stored))
	for _, key := range stored {
		name := strings.TrimPrefix(key, namedKeyPrefix)
		if err := validateKeyName("ListKeys", name); err != nil {
			return nil, &CorruptKeyringError{TenantID: tenantID, Err: err}
		}
		rec, _, err := k.readAt(ctx, tenantID, store, name)
		if err != nil {
			return nil, err
		}
		if rec == nil {
			// Named records are never deleted (a destroyed key keeps its
			// tombstone), so a listed name with no record is a store that
			// disagrees with itself.
			return nil, &StoreError{TenantID: tenantID, Op: "list", Err: &recordShapeError{reason: "listed key " + strconv.Quote(name) + " has no record"}}
		}
		keys = append(keys, rec.info(tenantID))
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Name < keys[j].Name })
	return keys, nil
}

// RotateKey adds a version to the named key and makes it current; earlier
// versions keep decrypting. A disabled or destroyed key is refused.
func (k *Keyring) RotateKey(ctx context.Context, tenantID, keyName string) (*Status, error) {
	store, err := k.namedStore(ctx, "RotateKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	rec, err := k.updateAt(ctx, tenantID, store, keyName, func(rec *keyringRecord) (bool, error) {
		if err := usable(tenantID, keyName, rec); err != nil {
			return false, err
		}
		return true, k.addVersion(ctx, tenantID, rec)
	})
	if err != nil {
		return nil, err
	}
	return rec.status(tenantID), nil
}

// DisableKey disables the named key: from then on encrypt, decrypt and rotate
// under it return *KeyDisabledError. Disabling is one-way. Disabling a
// disabled key succeeds and keeps the first timestamp; a destroyed key is
// refused.
func (k *Keyring) DisableKey(ctx context.Context, tenantID, keyName string) (*Status, error) {
	store, err := k.namedStore(ctx, "DisableKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	rec, err := k.updateAt(ctx, tenantID, store, keyName, func(rec *keyringRecord) (bool, error) {
		switch {
		case len(rec.Versions) == 0:
			return false, &UnknownKeyError{TenantID: tenantID, KeyName: keyName}
		case rec.DestroyedAt != nil:
			return false, &KeyDestroyedError{TenantID: tenantID, KeyName: keyName}
		case rec.DisabledAt != nil:
			return false, nil
		}
		at := k.now()
		rec.DisabledAt = &at
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return rec.status(tenantID), nil
}

// DestroyKey destroys the named key's material, enabled or disabled: every
// version loses its wrapped key, provider ID and key reference, and the
// record stays as a tombstone that keeps the name taken. The same write
// removes every earlier revision of the record, so the store holds the wrapped
// keys at no revision; snapshots and backups taken before still do. Destroying
// a destroyed key removes the earlier revisions again and keeps the first
// timestamp, so a destroy that failed is finished by repeating it.
//
// A store that cannot remove them refuses the destroy, and nothing is cleared:
// *StoreError wrapping kvstore.ErrHistoryEraseUnsupported, or
// *feature.NotActiveError until every member of the cluster can.
func (k *Keyring) DestroyKey(ctx context.Context, tenantID, keyName string) (*Status, error) {
	store, err := k.namedStore(ctx, "DestroyKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	erase := func(ctx context.Context, key string, expected, next []byte) (bool, error) {
		return kvstore.SwapErasingHistory(ctx, store, key, expected, next)
	}
	rec, err := k.updateBy(ctx, tenantID, store, keyName, erase, func(rec *keyringRecord) (bool, error) {
		switch {
		case len(rec.Versions) == 0:
			return false, &UnknownKeyError{TenantID: tenantID, KeyName: keyName}
		case rec.DestroyedAt != nil:
			// The record is written back as it is: earlier revisions a failed
			// or an older destroy left are removed by the same step.
			return true, nil
		}
		for i := range rec.Versions {
			v := &rec.Versions[i]
			secure.Wipe(v.WrappedKey)
			v.WrappedKey = nil
			v.ProviderID = ""
			v.KeyRef = ""
		}
		at := k.now()
		rec.DestroyedAt = &at
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return rec.status(tenantID), nil
}

// EncryptKey seals plaintext under the named key's current version, binding
// the tenant, the key name and aad.
func (k *Keyring) EncryptKey(ctx context.Context, tenantID, keyName string, plaintext, aad []byte) (*Sealed, error) {
	store, err := k.namedStore(ctx, "EncryptKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	rec, _, err := k.readAt(ctx, tenantID, store, keyName)
	if err != nil {
		return nil, err
	}
	if err := usable(tenantID, keyName, rec); err != nil {
		return nil, err
	}
	key, err := k.unwrapKey(ctx, tenantID, rec.find(rec.Current))
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(key)
	ct, err := sealAs(tenantID, keyName, rec.Current, key, plaintext, aad)
	if err != nil {
		return nil, err
	}
	return &Sealed{Ciphertext: ct, Version: rec.Current}, nil
}

// DecryptKey opens a ciphertext EncryptKey sealed under the same tenant, key
// name and aad. An unknown, destroyed or disabled key is refused before the
// ciphertext is parsed, so a malformed ciphertext never masks that refusal.
func (k *Keyring) DecryptKey(ctx context.Context, tenantID, keyName string, ciphertext, aad []byte) (*Opened, error) {
	store, err := k.namedStore(ctx, "DecryptKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	// The key's state is checked before the ciphertext is looked at, so an
	// unknown, destroyed or disabled key reports that, whatever is passed.
	rec, _, err := k.readAt(ctx, tenantID, store, keyName)
	if err != nil {
		return nil, err
	}
	if err := usable(tenantID, keyName, rec); err != nil {
		return nil, err
	}
	version, err := parseVersionAs(ciphertext, keyName)
	if err != nil {
		return nil, err
	}
	plaintext, err := k.openAs(ctx, tenantID, keyName, rec, version, ciphertext, aad)
	if err != nil {
		return nil, err
	}
	return &Opened{Plaintext: plaintext, Version: version}, nil
}

// info projects a named key's record for ListKeys, without key material.
func (r *keyringRecord) info(tenantID string) KeyInfo {
	ki := KeyInfo{
		TenantID:    tenantID,
		Name:        r.Name,
		Algorithm:   Algorithm,
		Current:     r.Current,
		DisabledAt:  r.DisabledAt,
		DestroyedAt: r.DestroyedAt,
	}
	if first := r.find(1); first != nil {
		ki.CreatedAt = first.CreatedAt
	}
	if cur := r.find(r.Current); cur != nil {
		ki.ProviderID = cur.ProviderID
		ki.KeyRef = cur.KeyRef
	}
	return ki
}
