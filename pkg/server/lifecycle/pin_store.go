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

package lifecycle

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// sealPINKeyPrefix namespaces the PIN records inside the node-local seal
// store, beside the wrapped root key and the holder roster.
const sealPINKeyPrefix = "__pin/"

// sealPINStore adapts the node-local seal store to pin.Storage. The seal
// store is the plaintext store beneath the barrier, readable while sealed,
// which is where the PINs must live: the SO PIN authorizes operations the
// sealed node has to serve. The records are Argon2id (PBKDF2 under FIPS)
// hashes, never the PINs.
type sealPINStore struct {
	backend seal.StorageBackend
}

// Compile-time interface check.
var _ pin.Storage = sealPINStore{}

// Get returns the record under key, or pin.ErrNotFound when there is none.
func (s sealPINStore) Get(ctx context.Context, key string) ([]byte, error) {
	k := sealPINKeyPrefix + key
	ok, err := s.backend.Exists(ctx, k)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, pin.ErrNotFound
	}
	return s.backend.Get(ctx, k)
}

// Put writes the record under key.
func (s sealPINStore) Put(ctx context.Context, key string, value []byte) error {
	return s.backend.Put(ctx, sealPINKeyPrefix+key, value)
}

// Delete removes the record under key.
func (s sealPINStore) Delete(ctx context.Context, key string) error {
	return s.backend.Delete(ctx, sealPINKeyPrefix+key)
}

// NewSealStorePINBackend returns the node's software PIN backend, persisted
// in the node-local seal store. Every composer that does not inject a PIN
// backend of its own (a hardware one, say) wires this one, so the SO and
// User PINs have exactly one home per node: barrier initialization and the
// initialization ceremony both provision into it through pin.Provision.
//
// The backend is returned decorated with the node's SO PIN lockout
// (pin.NewLockoutBackend), installed here because this is where the node's
// backend is chosen, before the composer hands it to lifecycle (Infra) and to
// the server (server.WithPINBackend): both receive this one decorated
// instance, so every SO PIN check on the node counts against one counter.
//
// opts configure the lockout (pin.WithLockoutClock); this is where the node's
// one decoration is made, so it is where they take effect.
func NewSealStorePINBackend(backend seal.StorageBackend, opts ...pin.LockoutOption) (pin.PINBackend, error) {
	if backend == nil {
		return nil, &NilSealStoreError{}
	}
	software, err := pin.NewSoftwareBackend(sealPINStore{backend: backend}, pin.AutoDetectHashConfig())
	if err != nil {
		return nil, err
	}
	return pin.NewLockoutBackend(software, opts...), nil
}
