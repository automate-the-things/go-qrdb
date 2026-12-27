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

package auth

import (
	"context"
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// soKnownGoodPrefix is the KV key prefix for each tenant's SO PIN known-good
// digests (see SOPINLockout). Full key: __sys:so-pin-known-good/{tenantID}.
const soKnownGoodPrefix = "__sys:so-pin-known-good/"

// soKnownGoodStore persists the tenant SO PIN lockout's known-good sets in
// the authenticator's KV store, beside the SO PIN commitments, so a Security
// Officer keeps its exemption from the aggregate cap across a restart.
type soKnownGoodStore struct {
	store kvstore.KVStore
}

var _ SOPINKnownGoodStore = soKnownGoodStore{}

// LoadKnownGood reads tenantID's known-good digests; none is an empty set.
func (s soKnownGoodStore) LoadKnownGood(ctx context.Context, tenantID string) ([]string, error) {
	data, err := s.store.Get(ctx, soKnownGoodPrefix+tenantID)
	if err != nil {
		return nil, &OperationError{Op: "known-good get", Cause: err}
	}
	if len(data) == 0 {
		return nil, nil
	}
	var principals []string
	if err := json.Unmarshal(data, &principals); err != nil {
		return nil, &OperationError{Op: "known-good decode", Cause: err}
	}
	return principals, nil
}

// SaveKnownGood replaces tenantID's known-good digests.
func (s soKnownGoodStore) SaveKnownGood(ctx context.Context, tenantID string, digests []string) error {
	data, err := json.Marshal(digests)
	if err != nil {
		return &OperationError{Op: "known-good encode", Cause: err}
	}
	if err := s.store.Put(ctx, soKnownGoodPrefix+tenantID, data); err != nil {
		return &OperationError{Op: "known-good put", Cause: err}
	}
	return nil
}
