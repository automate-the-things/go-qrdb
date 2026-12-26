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

package credentials_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// noBatchBackend is a seal backend without a guarded batch.
type noBatchBackend struct{ seal.StorageBackend }

// tenantKV builds the tenant barrier KV store a credential store is built on,
// over base: a StorageBarrier, wrapped as a TenantBarrier, as a kvstore.
func tenantKV(t *testing.T, base seal.StorageBackend) kvstore.KVStore {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("test-master-password"))
	require.NoError(t, err)
	b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), base, seal.BarrierConfig{RootKeyPath: "test/root-key"}, strategy)
	require.NoError(t, err)
	require.NoError(t, b.Initialize(ctx, seal.MustCredentials(ctx, []byte("pw"))))
	kv, err := seal.NewTenantBarrierKVStore(seal.WrapTenantBarrier("t1", b))
	require.NoError(t, err)
	return kv
}

// TestNewKVStore_RefusesBarrierWithoutGuardedBatch: a barrier always offers
// PutAllIfAllUnchanged by type, so construction asks it whether its backend
// can apply one, and refuses the store when it cannot.
func TestNewKVStore_RefusesBarrierWithoutGuardedBatch(t *testing.T) {
	_, err := credentials.NewKVStore(tenantKV(t, noBatchBackend{seal.NewMemoryBackend()}))
	require.ErrorIs(t, err, credentials.ErrStoreNotAtomic)

	mem := memory.NewStorage()
	t.Cleanup(func() { _ = mem.Close() })
	noBatchDB := database.NewBackendStorageAdapter(noBatchDBBackend{database.NewStandaloneBackend(mem)})
	_, err = credentials.NewKVStore(tenantKV(t, noBatchDB))
	require.ErrorIs(t, err, credentials.ErrStoreNotAtomic)
}

// noBatchDBBackend is a database backend without a guarded batch.
type noBatchDBBackend struct{ database.Backend }

// TestNewKVStore_AcceptsBarrierWithGuardedBatch: a barrier over the memory
// backend, over pebble, or over the database adapter on a batching backend
// is accepted, and its guarded batch writes.
func TestNewKVStore_AcceptsBarrierWithGuardedBatch(t *testing.T) {
	mem := memory.NewStorage()
	t.Cleanup(func() { _ = mem.Close() })
	peb, err := pebble.New(pebble.TestConfig(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = peb.Close() })

	for name, base := range map[string]seal.StorageBackend{
		"memory backend":            seal.NewMemoryBackend(),
		"pebble":                    seal.NewStorageAdapter(peb),
		"database adapter (memory)": database.NewBackendStorageAdapter(database.NewStandaloneBackend(mem)),
	} {
		t.Run(name, func(t *testing.T) {
			kv := tenantKV(t, base)
			_, err := credentials.NewKVStore(kv)
			require.NoError(t, err)
			guarded, ok := kv.(kvstore.MultiGuardedBatchKVStore)
			require.True(t, ok)
			applied, err := guarded.PutAllIfAllUnchanged(context.Background(),
				[]kvstore.Guard{{Key: "meta"}},
				[]kvstore.KV{{Key: "meta", Value: []byte("m")}, {Key: "cur", Value: []byte("v")}})
			require.NoError(t, err)
			require.True(t, applied)
			got, err := kv.Get(context.Background(), "cur")
			require.NoError(t, err)
			require.Equal(t, []byte("v"), got)
		})
	}
}
