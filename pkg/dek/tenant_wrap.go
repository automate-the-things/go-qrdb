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
	"io"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

const (
	// TenantProviderID names the keyring's built-in provider that wraps a
	// tenant's keys under a key of that tenant, kept in the tenant's own
	// store. It is never looked up in a keywrap.Registry, which is not
	// scoped to a tenant, and NewKeyring refuses a registry that holds it.
	TenantProviderID = "tenant"

	// WrappingKeyStoreKey is the wrapping key's record inside the tenant's
	// resolved store. The record is the key itself, so nothing but the
	// keyring may read it.
	WrappingKeyStoreKey = "__sys:dek/wrapping-key"

	// wrappingKeyFormat is the record's first byte; the key follows it.
	wrappingKeyFormat = 1

	// tenantWrapDomain starts the associated data of every wrapping.
	tenantWrapDomain = "qrdb/dek/tenant-wrap/v1\x00"
)

// tenantProvider wraps one tenant's keys under that tenant's wrapping key. It
// is built for each call, holds no key, and reads the record through the
// keyring's resolver, so a sealed or deleted tenant's key cannot be used.
type tenantProvider struct {
	keyring  *Keyring
	tenantID string
}

// Compile-time interface check.
var _ keywrap.Provider = (*tenantProvider)(nil)

// ProviderID returns "tenant".
func (p *tenantProvider) ProviderID() string { return TenantProviderID }

// Wrap seals key under the tenant's wrapping key, making that key first when
// the tenant has none. The key reference selects nothing: a tenant has one
// wrapping key.
func (p *tenantProvider) Wrap(ctx context.Context, _ string, key []byte) ([]byte, error) {
	var wrapped []byte
	err := p.withKey(ctx, true, func(kek []byte) error {
		var err error
		if wrapped, err = aesgcm.EncryptWithAAD(kek, key, p.aad()); err != nil {
			return &CryptoError{Op: "wrap key", Err: err}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return wrapped, nil
}

// Unwrap opens what Wrap returned for the same tenant. It never makes a
// wrapping key: a tenant without one has nothing this provider wrapped.
func (p *tenantProvider) Unwrap(ctx context.Context, _ string, wrapped []byte) ([]byte, error) {
	var key []byte
	err := p.withKey(ctx, false, func(kek []byte) error {
		var err error
		if key, err = aesgcm.DecryptWithAAD(kek, wrapped, p.aad()); err != nil {
			return &keywrap.UnwrapFailedError{}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return key, nil
}

// aad binds a wrapping to its use and its tenant.
func (p *tenantProvider) aad() []byte { return []byte(tenantWrapDomain + p.tenantID) }

// withKey lends the tenant's wrapping key to use. With create set, a tenant
// that has none gets a random one: of several first uses one write wins, and
// the others read the winner's key.
func (p *tenantProvider) withKey(ctx context.Context, create bool, use func(kek []byte) error) error {
	store, err := p.keyring.store(ctx, p.tenantID)
	if err != nil {
		return err
	}
	for range maxUpdateAttempts {
		stored, err := store.Get(ctx, WrappingKeyStoreKey)
		if err != nil {
			return &StoreError{TenantID: p.tenantID, Op: "read", Err: err}
		}
		if stored != nil {
			// The store may lend its own buffer, so only a copy is wiped.
			rec := bytes.Clone(stored)
			defer secure.Wipe(rec)
			if len(rec) != 1+KeySize || rec[0] != wrappingKeyFormat {
				return &CorruptKeyringError{TenantID: p.tenantID, Err: &recordShapeError{reason: "unusable wrapping key record"}}
			}
			return use(rec[1:])
		}
		if !create {
			return &keywrap.UnwrapFailedError{}
		}
		made, err := p.makeKey(ctx, store.PutIfAbsent, use)
		if made || err != nil {
			return err
		}
	}
	return &ConcurrentUpdateError{TenantID: p.tenantID, Attempts: maxUpdateAttempts}
}

// makeKey writes a random wrapping key with put and lends it to use. It
// reports false, having used nothing, when another write came first.
func (p *tenantProvider) makeKey(ctx context.Context, put func(ctx context.Context, key string, value []byte) (bool, error), use func(kek []byte) error) (bool, error) {
	buf, err := secure.NewBuffer(1 + KeySize)
	if err != nil {
		return false, &CryptoError{Op: "protect key", Err: err}
	}
	defer buf.Destroy()
	var made bool
	var opErr error
	if err := buf.WithBytes(func(rec []byte) error {
		rec[0] = wrappingKeyFormat
		if _, err := io.ReadFull(p.keyring.random, rec[1:]); err != nil {
			opErr = &CryptoError{Op: "generate key", Err: err}
			return nil
		}
		written, err := put(ctx, WrappingKeyStoreKey, rec)
		if err != nil {
			opErr = &StoreError{TenantID: p.tenantID, Op: "write", Err: err}
			return nil
		}
		if made = written; made {
			opErr = use(rec[1:])
		}
		return nil
	}); err != nil {
		return false, &CryptoError{Op: "read key", Err: err}
	}
	return made, opErr
}

// provider resolves a wrapping provider for one tenant's record.
func (k *Keyring) provider(tenantID, id string) (keywrap.Provider, error) {
	if id == TenantProviderID {
		return &tenantProvider{keyring: k, tenantID: tenantID}, nil
	}
	return keywrap.Lookup(k.keyWrap, id)
}

// keyRef is the reference a new wrapping of tenantID's key records. A tenant
// has one wrapping key of its own, so there it is always the tenant ID.
func (k *Keyring) keyRef(tenantID string) string {
	if k.providerID == TenantProviderID {
		return tenantID
	}
	return k.keyRefFunc(tenantID)
}

// wrapCallError renders a failed Wrap or Unwrap. The tenant's own provider
// fails on the keyring's store, and those errors are the keyring's own; every
// other failure is *KeyWrapFailedError.
func wrapCallError(err error, tenantID, providerID string, version uint64) error {
	if providerID == TenantProviderID {
		switch err.(type) {
		case *KeyringUnavailableError, *StoreError, *CorruptKeyringError, *ConcurrentUpdateError, *CryptoError:
			return err
		}
	}
	return &KeyWrapFailedError{TenantID: tenantID, Version: version, Err: err}
}

// refuseTenantProvider refuses a registry or an extra provider that claims
// the built-in provider's ID, so the name in a record has one meaning.
func (k *Keyring) refuseTenantProvider() error {
	if (k.keyWrapExtra != nil && k.keyWrapExtra.ProviderID() == TenantProviderID) ||
		slices.Contains(k.keyWrap.ListAvailable(), TenantProviderID) {
		return &keywrap.ProviderAlreadyRegisteredError{ID: TenantProviderID}
	}
	return nil
}
