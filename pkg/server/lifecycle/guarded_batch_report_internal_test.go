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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// silentCredStore serves the credential store verbs but cannot report a
// guarded batch.
type silentCredStore struct{ credentials.Store }

// TestSealGatedStore_ReportsTheInnerStore: the seal gate reports what the
// credential store under it reports.
func TestSealGatedStore_ReportsTheInnerStore(t *testing.T) {
	gate := gateTestBarrier(t, "system-pass")
	inner := gateTestBarrier(t, "data-pass")
	if !kvstore.HasGuardedBatch(sealGatedStore{Store: inner, barrier: gate}) {
		t.Fatal("gate over a batching barrier reports no guarded batch")
	}
	if kvstore.HasGuardedBatch(sealGatedStore{Store: silentCredStore{inner}, barrier: gate}) {
		t.Fatal("gate over a store that cannot report reports a guarded batch")
	}
}

// TestRaftStores_ReportTheTransactionPath: the replicated seal backend and
// the raft home store report a guarded batch only with a transaction service,
// whose Execute commits the guards and writes in one proposal; the home store
// then builds a credential store.
func TestRaftStores_ReportTheTransactionPath(t *testing.T) {
	tx := &mockTransactionServicer{}
	if kvstore.HasGuardedBatch(kvSealBackend{tx: nil}) {
		t.Fatal("seal backend without a transaction service reports a guarded batch")
	}
	if !kvstore.HasGuardedBatch(kvSealBackend{tx: tx}) {
		t.Fatal("seal backend with a transaction service reports no guarded batch")
	}
	home, err := NewGuardedKVStoreAdapter(&mockKVServicer{}, nil, tx)
	if err != nil {
		t.Fatalf("NewGuardedKVStoreAdapter: %v", err)
	}
	if !kvstore.HasGuardedBatch(home) {
		t.Fatal("raft home store reports no guarded batch")
	}
	if _, err := credentials.NewKVStore(home); err != nil {
		t.Fatalf("NewKVStore over the raft home store: %v", err)
	}
	if kvstore.HasGuardedBatch(&guardedKVStoreAdapter{kvStoreAdapter: &kvStoreAdapter{}}) {
		t.Fatal("raft home store without a transaction service reports a guarded batch")
	}
}
