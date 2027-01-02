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
	"errors"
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

// TestNewCatalogStore_NumbersInOneGuardedBatch pins the round 5 P1 (earlier
// 2 and 3) of go-qrdb#923: the database catalog's production system store
// is the guarded adapter, so a catalog create takes the numbered batch and
// never the two-write path; without a transaction service it is refused.
func TestNewCatalogStore_NumbersInOneGuardedBatch(t *testing.T) {
	store, err := newCatalogStore(&mockKVServicer{}, nil, &mockTransactionServicer{})
	if err != nil {
		t.Fatalf("newCatalogStore: %v", err)
	}
	if _, ok := store.(kvstore.MultiGuardedBatchKVStore); !ok {
		t.Fatalf("catalog store %T has no multi-key guarded batch", store)
	}
	if !kvstore.HasGuardedBatch(store) {
		t.Fatal("catalog store reports no guarded batch")
	}
	if _, err := newCatalogStore(&mockKVServicer{}, nil, nil); !errors.Is(err, ErrTransactionServiceRequired) {
		t.Fatalf("newCatalogStore without a transaction service = %v, want ErrTransactionServiceRequired", err)
	}
}
