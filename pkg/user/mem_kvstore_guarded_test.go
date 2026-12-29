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

package user

import (
	"bytes"
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// memKVStore's MultiGuardedBatchKVStore capability, split into its own file
// so the plain/atomic double in store_test.go stays focused. It reuses
// atomicMu — checking one or more keys and writing several needs the same
// single-step atomicity the three AtomicKVStore verbs already share, for
// the same reason: a Load-then-Store-many here would reproduce the exact
// race go-qrdb#555's atomic CreateUser/CreateRole path exists to close, and
// the concurrency tests would then pass against broken code.
var _ kvstore.MultiGuardedBatchKVStore = (*memKVStore)(nil)

// PutAllIfUnchanged implements kvstore.GuardedBatchKVStore in terms of
// PutAllIfAllUnchanged, exactly as the production adapters do.
func (m *memKVStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return m.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

// PutAllIfAllUnchanged implements kvstore.MultiGuardedBatchKVStore.
//
// Guards are evaluated on EXISTENCE first, exactly as the production
// encoding (pkg/server/lifecycle's guardCompares, behind
// ExecuteGuardedBatch) does: a nil Guard.Value requires the key to be
// absent, and a non-nil one requires it to be present AND hold exactly that
// value. bytes.Equal(nil, []byte{}) is true in Go, so value equality alone
// would confuse an absent key with an empty stored value in both directions
// — the empty-vs-absent hole go-qrdb#555's review found in the adapters. A
// double that got this wrong would make that regression invisible here.
func (m *memKVStore) PutAllIfAllUnchanged(_ context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if m.beforeBatch != nil {
		m.beforeBatch()
	}
	// A user update that also writes a certificate binding's factor commits the
	// record here instead of by CompareAndSwap, so beforeCAS covers it too.
	for _, g := range guards {
		if m.beforeCAS != nil && g.Value != nil {
			m.beforeCAS(g.Key)
		}
	}
	if m.batchErr != nil {
		if err := m.batchErr(); err != nil {
			return false, err
		}
	}
	m.atomicMu.Lock()
	defer m.atomicMu.Unlock()
	for _, g := range guards {
		v, exists := m.data.Load(g.Key)
		if g.Value == nil {
			if exists {
				return false, nil
			}
			continue
		}
		if !exists || !bytes.Equal(v.([]byte), g.Value) {
			return false, nil
		}
	}
	for _, w := range writes {
		if w.Delete {
			m.data.Delete(w.Key)
			continue
		}
		m.data.Store(w.Key, append([]byte(nil), w.Value...))
	}
	return true, nil
}
