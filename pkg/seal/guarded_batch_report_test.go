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
)

// noBatchBackend is a StorageBackend without PutAllIfAllUnchanged: the
// embedded interface promotes only StorageBackend's methods.
type noBatchBackend struct{ StorageBackend }

// noBatchLegacy is a LegacyStorage engine without batches.
type noBatchLegacy struct{ LegacyStorage }

func newBarrierOver(t *testing.T, base StorageBackend) *StorageBarrier {
	t.Helper()
	b, err := NewStorageBarrier(testLogger(), base, BarrierConfig{RootKeyPath: "test/root-key"}, testSoftwareStrategy(t))
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(context.Background(), MustCredentials(context.Background(), []byte("pw"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return b
}

// TestHasRootKey_ReportsTheRecord: the answer follows the root key record
// whether the barrier is open or sealed, and a store that cannot be read is an
// error, never "no key".
func TestHasRootKey_ReportsTheRecord(t *testing.T) {
	ctx := context.Background()
	config := BarrierConfig{RootKeyPath: "test/root-key"}
	has := func(b *StorageBarrier, want bool) {
		t.Helper()
		if got, err := HasRootKey(ctx, b); err != nil || got != want {
			t.Fatalf("HasRootKey = %v, %v; want %v", got, err, want)
		}
	}

	empty, err := NewStorageBarrier(testLogger(), NewMemoryBackend(), config, testSoftwareStrategy(t))
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	has(empty, false)

	keyed := newBarrierOver(t, NewMemoryBackend())
	has(keyed, true)
	if err := keyed.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	has(keyed, true)

	errRead := errors.New("store unread")
	unread, err := NewStorageBarrier(testLogger(), &failingGetBackend{StorageBackend: NewMemoryBackend(), err: errRead}, config, testSoftwareStrategy(t))
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if got, err := HasRootKey(ctx, unread); got || !errors.Is(err, errRead) {
		t.Fatalf("HasRootKey over an unread store = %v, %v; want the read failure", got, err)
	}
}

// TestHasGuardedBatch_ReportsTheBackend: every layer from the engine to the
// tenant KV store reports what the backend under it can do, so a barrier
// over a backend without the batch says so before any write.
func TestHasGuardedBatch_ReportsTheBackend(t *testing.T) {
	parallelUnderFIPS(t)
	cases := []struct {
		name string
		base StorageBackend
		want bool
	}{
		{"memory backend", NewMemoryBackend(), true},
		{"backend without a batch", noBatchBackend{NewMemoryBackend()}, false},
		{"adapter over an engine without batches", NewStorageAdapter(noBatchLegacy{}), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasGuardedBatch(tc.base); got != tc.want {
				t.Fatalf("backend HasGuardedBatch = %v, want %v", got, tc.want)
			}
			if tc.name == "adapter over an engine without batches" {
				return // the barrier's Initialize needs a working engine
			}
			b := newBarrierOver(t, tc.base)
			if got := b.HasGuardedBatch(); got != tc.want {
				t.Fatalf("StorageBarrier.HasGuardedBatch = %v, want %v", got, tc.want)
			}
			tb := WrapTenantBarrier("t1", b)
			if got := tb.HasGuardedBatch(); got != tc.want {
				t.Fatalf("TenantBarrier.HasGuardedBatch = %v, want %v", got, tc.want)
			}
			kv, err := NewTenantBarrierKVStore(tb)
			if err != nil {
				t.Fatalf("NewTenantBarrierKVStore: %v", err)
			}
			if got := HasGuardedBatch(kv); got != tc.want {
				t.Fatalf("tenant KV store HasGuardedBatch = %v, want %v", got, tc.want)
			}
			if tc.want {
				return
			}
			// The report matches what the batch does.
			_, err = b.PutAllIfAllUnchanged(context.Background(), nil, []kvstore.KV{{Key: "k", Value: []byte("v")}})
			if !errors.Is(err, ErrGuardedBatchUnsupported) {
				t.Fatalf("PutAllIfAllUnchanged err = %v, want ErrGuardedBatchUnsupported", err)
			}
		})
	}
}

// TestHasGuardedBatch_NamespacedTenantBarrier: NewTenantBarrier's
// namespaced backend forwards its base's report.
func TestHasGuardedBatch_NamespacedTenantBarrier(t *testing.T) {
	for _, tc := range []struct {
		name string
		base StorageBackend
		want bool
	}{
		{"memory backend", NewMemoryBackend(), true},
		{"backend without a batch", noBatchBackend{NewMemoryBackend()}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := NewNamespacedBackend("t1/", tc.base).HasGuardedBatch(); got != tc.want {
				t.Fatalf("NamespacedBackend.HasGuardedBatch = %v, want %v", got, tc.want)
			}
			tb, err := NewTenantBarrier("t1", testLogger(), tc.base, BarrierConfig{RootKeyPath: "test/root-key"}, testSoftwareStrategy(t))
			if err != nil {
				t.Fatalf("NewTenantBarrier: %v", err)
			}
			if got := tb.HasGuardedBatch(); got != tc.want {
				t.Fatalf("TenantBarrier.HasGuardedBatch = %v, want %v", got, tc.want)
			}
		})
	}
}
