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

package pin

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// soKnownGoodStorageKeyPrefix prefixes the storage key of the node SO PIN
// lockout's known-good set (see auth.SOPINLockout): so-pin-known-good/{key}.
const soKnownGoodStorageKeyPrefix = "so-pin-known-good/"

var _ auth.SOPINKnownGoodStore = (*SoftwareBackend)(nil)

// LoadKnownGood implements auth.SOPINKnownGoodStore over the backend's
// storage, so the SO PIN lockout decorator (NewLockoutBackend) keeps a
// Security Officer's exemption from the aggregate cap across a restart. A
// backend with no storage persists nothing and loads an empty set.
func (b *SoftwareBackend) LoadKnownGood(ctx context.Context, key string) ([]string, error) {
	if b.store == nil {
		return nil, nil
	}
	data, err := b.store.Get(ctx, soKnownGoodStorageKeyPrefix+key)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var principals []string
	if err := json.Unmarshal(data, &principals); err != nil {
		return nil, &KnownGoodCodecError{Err: err}
	}
	return principals, nil
}

// SaveKnownGood implements auth.SOPINKnownGoodStore.
func (b *SoftwareBackend) SaveKnownGood(ctx context.Context, key string, digests []string) error {
	if b.store == nil {
		return nil
	}
	data, err := json.Marshal(digests)
	if err != nil {
		return &KnownGoodCodecError{Err: err}
	}
	return b.store.Put(ctx, soKnownGoodStorageKeyPrefix+key, data)
}

// KnownGoodCodecError is returned when a persisted known-good set cannot be
// encoded or decoded.
type KnownGoodCodecError struct {
	Err error
}

// Error returns a human-readable description.
func (e *KnownGoodCodecError) Error() string {
	return "pin: SO PIN known-good set: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *KnownGoodCodecError) Unwrap() error { return e.Err }
