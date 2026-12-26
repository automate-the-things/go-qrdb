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

// White-box companion to tenant_kvstore_test.go: exercises the concrete
// *tenantBarrierKVStore type directly, where tenant_kvstore_test.go drives it
// only through the exported TenantBarrier surface.

package seal

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// --------------------------------------------------------------------------
// tenant_kvstore.go: Delete, Scan, List, RegisterEntityIndexes,
// QueryIndex, ScanIndex, QueryCompoundIndex, ScanCompoundIndex — all 0%
// --------------------------------------------------------------------------

// newInitializedKVStore returns the concrete *tenantBarrierKVStore backed by
// a fresh, initialized TenantBarrier for use in tenant_kvstore coverage tests.
func newInitializedKVStore(t *testing.T) (*tenantBarrierKVStore, *TenantBarrier) {
	t.Helper()
	backend := NewMemoryBackend()
	tb, err := NewTenantBarrier("tkv", testLogger(), backend, BarrierConfig{}, testSoftwareStrategy(t))
	if err != nil {
		t.Fatalf("NewTenantBarrier: %v", err)
	}
	ctx := context.Background()
	if err := tb.Initialize(ctx, MustCredentials(context.Background(), []byte("pw"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	kv, err := NewTenantBarrierKVStore(tb)
	if err != nil {
		t.Fatalf("NewTenantBarrierKVStore: %v", err)
	}
	return kv.(*tenantBarrierKVStore), tb
}

func TestTenantBarrierKVStore_Delete(t *testing.T) {
	parallelUnderFIPS(t)
	store, _ := newInitializedKVStore(t)
	ctx := context.Background()

	if err := store.Put(ctx, "del-key", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	if err := store.Delete(ctx, "del-key"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	// Key must be gone now (Get returns nil,nil per kvstore contract).
	got, err := store.Get(ctx, "del-key")
	if err != nil {
		t.Fatalf("Get after Delete: %v", err)
	}
	if got != nil {
		t.Errorf("expected nil after Delete, got %q", got)
	}
}

func TestTenantBarrierKVStore_Scan(t *testing.T) {
	parallelUnderFIPS(t)
	store, _ := newInitializedKVStore(t)
	ctx := context.Background()

	_ = store.Put(ctx, "pfx/a", []byte("va"))
	_ = store.Put(ctx, "pfx/b", []byte("vb"))
	_ = store.Put(ctx, "other/c", []byte("vc"))

	result := make(map[string][]byte)
	if err := store.Scan(ctx, "pfx/", func(key string, value []byte) error {
		result[key] = value
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(result) != 2 {
		t.Errorf("Scan: expected 2 entries, got %d", len(result))
	}
}

func TestTenantBarrierKVStore_List(t *testing.T) {
	parallelUnderFIPS(t)
	store, _ := newInitializedKVStore(t)
	ctx := context.Background()

	_ = store.Put(ctx, "list/a", []byte("v1"))
	_ = store.Put(ctx, "list/b", []byte("v2"))
	_ = store.Put(ctx, "other/c", []byte("v3"))

	keys, err := store.List(ctx, "list/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) != 2 {
		t.Errorf("List: expected 2 keys, got %d: %v", len(keys), keys)
	}
}

// TestTenantBarrierKVStore_RegisterEntityIndexes_Refuses pins the typed
// refusal that replaced a silent no-op.
//
// These five tests previously asserted the OPPOSITE — (nil, nil) — and
// passing was the whole problem: they codified "answers every index query
// with an empty result and no error" as the intended contract, so the defect
// had a green test defending it. Asserting the error is what makes the empty
// answer unreachable.
func TestTenantBarrierKVStore_RegisterEntityIndexes_Refuses(t *testing.T) {
	parallelUnderFIPS(t)
	store, _ := newInitializedKVStore(t)
	err := store.RegisterEntityIndexes("entity", []kvstore.EntityIndex{})
	if !errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("RegisterEntityIndexes = %v; want kvstore.ErrIndexUnsupported", err)
	}
}

func TestTenantBarrierKVStore_QueryIndex_Refuses(t *testing.T) {
	parallelUnderFIPS(t)
	store, _ := newInitializedKVStore(t)
	result, err := store.QueryIndex(context.Background(), "idx", []byte("key"))
	if !errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("QueryIndex error = %v; want kvstore.ErrIndexUnsupported", err)
	}
	if result != nil {
		t.Errorf("QueryIndex returned %v alongside a refusal; a refused query carries no results", result)
	}
}

func TestTenantBarrierKVStore_ScanIndex_Refuses(t *testing.T) {
	parallelUnderFIPS(t)
	store, _ := newInitializedKVStore(t)
	result, err := store.ScanIndex(context.Background(), "idx", []byte("lo"), []byte("hi"))
	if !errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("ScanIndex error = %v; want kvstore.ErrIndexUnsupported", err)
	}
	if result != nil {
		t.Errorf("ScanIndex returned %v alongside a refusal; a refused query carries no results", result)
	}
}

func TestTenantBarrierKVStore_QueryCompoundIndex_Refuses(t *testing.T) {
	parallelUnderFIPS(t)
	store, _ := newInitializedKVStore(t)
	result, err := store.QueryCompoundIndex(context.Background(), "idx", [][]byte{[]byte("k")})
	if !errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("QueryCompoundIndex error = %v; want kvstore.ErrIndexUnsupported", err)
	}
	if result != nil {
		t.Errorf("QueryCompoundIndex returned %v alongside a refusal; a refused query carries no results", result)
	}
}

func TestTenantBarrierKVStore_ScanCompoundIndex_Refuses(t *testing.T) {
	parallelUnderFIPS(t)
	store, _ := newInitializedKVStore(t)
	result, err := store.ScanCompoundIndex(context.Background(), "idx", [][]byte{[]byte("k")}, []byte("lo"), []byte("hi"))
	if !errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("ScanCompoundIndex error = %v; want kvstore.ErrIndexUnsupported", err)
	}
	if result != nil {
		t.Errorf("ScanCompoundIndex returned %v alongside a refusal; a refused query carries no results", result)
	}
}

// TestTenantBarrierKVStore_HomeStoreHoldsGuardedBatches composes a
// standalone tenant home store the way tenant.LocalHomes does — a namespace
// over the tenant barrier's KV store, over a batching engine — and proves it
// offers and honours the guarded batch the tenant CA is written with.
func TestTenantBarrierKVStore_HomeStoreHoldsGuardedBatches(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	tb, err := NewTenantBarrier("acme", testLogger(), NewStorageAdapter(memory.NewStorage()), BarrierConfig{}, testSoftwareStrategy(t))
	if err != nil {
		t.Fatalf("NewTenantBarrier: %v", err)
	}
	if err := tb.Initialize(ctx, MustCredentials(ctx, []byte("pw"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	kv, err := NewTenantBarrierKVStore(tb)
	if err != nil {
		t.Fatalf("NewTenantBarrierKVStore: %v", err)
	}
	home, err := kvstore.NewNamespacedKVStore(kv, "__home/")
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	guarded, ok := home.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		t.Fatal("a standalone home store does not offer guarded batches")
	}
	if capable, err := kvstore.ProbeGuardedBatch(ctx, guarded); err != nil || !capable {
		t.Fatalf("ProbeGuardedBatch = (%v, %v), want (true, nil)", capable, err)
	}

	writes := []kvstore.KV{{Key: "ca/key", Value: []byte("k")}, {Key: "ca/cert", Value: []byte("c")}}
	applied, err := guarded.PutAllIfUnchanged(ctx, "ca/key", nil, writes)
	if err != nil || !applied {
		t.Fatalf("PutAllIfUnchanged = (%v, %v), want (true, nil)", applied, err)
	}
	for _, w := range writes {
		if got, _ := home.Get(ctx, w.Key); string(got) != string(w.Value) {
			t.Errorf("%s = %q, want %q", w.Key, got, w.Value)
		}
	}
	applied, err = guarded.PutAllIfUnchanged(ctx, "ca/key", nil, writes)
	if err != nil || applied {
		t.Fatalf("second create: PutAllIfUnchanged = (%v, %v), want (false, nil)", applied, err)
	}
	applied, err = guarded.PutAllIfUnchanged(ctx, "ca/key", []byte("k"), []kvstore.KV{{Key: "ca/cert", Delete: true}})
	if err != nil || !applied {
		t.Fatalf("guarded delete: PutAllIfUnchanged = (%v, %v), want (true, nil)", applied, err)
	}
	if got, _ := home.Get(ctx, "ca/cert"); got != nil {
		t.Errorf("ca/cert = %q, want deleted", got)
	}
}

func TestTenantBarrierKVStore_PutAllIfAllUnchanged_RefusesEmptyKeys(t *testing.T) {
	parallelUnderFIPS(t)
	store, _ := newInitializedKVStore(t)
	ctx := context.Background()
	var emptyKey *kvstore.EmptyKeyError

	_, err := store.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: "g"}, {Key: ""}}, nil)
	if !errors.As(err, &emptyKey) || emptyKey.Field != "guard" || emptyKey.Index != 1 {
		t.Errorf("empty guard: err = %v, want EmptyKeyError{guard 1}", err)
	}
	_, err = store.PutAllIfAllUnchanged(ctx, nil, []kvstore.KV{{Key: ""}})
	if !errors.As(err, &emptyKey) || emptyKey.Field != "write" || emptyKey.Index != 0 {
		t.Errorf("empty write: err = %v, want EmptyKeyError{write 0}", err)
	}
}

func TestTenantBarrierKVStore_PutAllIfAllUnchanged_RefusesWhileSealed(t *testing.T) {
	parallelUnderFIPS(t)
	store, tb := newInitializedKVStore(t)
	if err := tb.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	_, err := store.PutAllIfUnchanged(context.Background(), "g", nil, []kvstore.KV{{Key: "k", Value: []byte("v")}})
	if !errors.Is(err, ErrSealed) {
		t.Fatalf("err = %v, want ErrSealed", err)
	}
}
