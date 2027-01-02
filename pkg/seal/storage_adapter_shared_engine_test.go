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

package seal

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// sharedBatchingEngine is an engine that commits batches and is shared
// between processes (storage.Exclusive): the adapter's writeMu cannot keep
// the other process out between a guard check and the batch commit.
type sharedBatchingEngine struct {
	*memory.MemoryStorage
}

func (sharedBatchingEngine) Exclusive(func(storage.ReadWriter) error) error {
	return errors.New("sharedBatchingEngine: Exclusive not used")
}

// TestStorageAdapter_SharedEngineIsNotGuardedBatchCapable: an adapter over a
// shared engine (the file engine, or any storage.Exclusive engine that
// batches) reports no guarded batch, refuses PutAllIfAllUnchanged with the
// typed error and writes nothing; the barrier and tenant layers over it
// report the same. Engines owned by one process (memory, pebble) report true.
func TestStorageAdapter_SharedEngineIsNotGuardedBatchCapable(t *testing.T) {
	parallelUnderFIPS(t)
	fdb, err := file.New(t.TempDir())
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	t.Cleanup(func() { _ = fdb.Close() })
	pdb, err := pebble.New(&pebble.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("pebble.New: %v", err)
	}
	t.Cleanup(func() { _ = pdb.Close() })

	var _ storage.Exclusive = fdb
	var _ batchingStorage = fdb
	shared := sharedBatchingEngine{memory.NewStorage()}
	var _ batchingStorage = shared

	cases := []struct {
		name   string
		engine LegacyStorage
		want   bool
	}{
		{"file engine", fdb, false},
		{"shared batching engine", shared, false},
		{"memory engine", memory.NewStorage(), true},
		{"pebble engine", pdb, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			adapter := NewStorageAdapter(tc.engine)
			if got := HasGuardedBatch(adapter); got != tc.want {
				t.Fatalf("StorageAdapter.HasGuardedBatch = %v, want %v", got, tc.want)
			}

			// Standalone construction: the barrier wrapped for one tenant
			// (the volume registry's path).
			b := newBarrierOver(t, adapter)
			kv, err := NewTenantBarrierKVStore(WrapTenantBarrier("t1", b))
			if err != nil {
				t.Fatalf("NewTenantBarrierKVStore: %v", err)
			}
			if got := HasGuardedBatch(kv); got != tc.want {
				t.Fatalf("tenant KV store HasGuardedBatch = %v, want %v", got, tc.want)
			}
			// Shared-base construction: the namespaced tenant barrier.
			tb, err := NewTenantBarrier("t2", testLogger(), adapter, BarrierConfig{RootKeyPath: "test/root-key"}, testSoftwareStrategy(t))
			if err != nil {
				t.Fatalf("NewTenantBarrier: %v", err)
			}
			if got := tb.HasGuardedBatch(); got != tc.want {
				t.Fatalf("namespaced TenantBarrier.HasGuardedBatch = %v, want %v", got, tc.want)
			}

			// The batch does what the report says.
			batch := adapter.(*StorageAdapter)
			applied, err := batch.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: "guarded"}}, []kvstore.KV{{Key: "guarded", Value: []byte("v")}})
			if !tc.want {
				var typed *kvstore.GuardedBatchUnsupportedError
				if !errors.As(err, &typed) || !errors.Is(err, ErrGuardedBatchUnsupported) {
					t.Fatalf("PutAllIfAllUnchanged err = %v, want *kvstore.GuardedBatchUnsupportedError(ErrGuardedBatchUnsupported)", err)
				}
				if applied {
					t.Fatal("refused batch reported applied")
				}
				if exists, err := tc.engine.Exists([]byte("guarded")); err != nil || exists {
					t.Fatalf("refused batch wrote: exists=%v err=%v", exists, err)
				}
				return
			}
			if err != nil || !applied {
				t.Fatalf("PutAllIfAllUnchanged = %v, %v; want applied", applied, err)
			}
		})
	}
}
