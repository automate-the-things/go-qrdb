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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// TestNewKVStore_NamespacedWrapperPassesOnTheReport: a namespaced wrapper
// over a barrier whose backend has no guarded batch reports so, and the
// credential store is refused at construction; the same wrapper over pebble
// is accepted and its guarded batch writes.
func TestNewKVStore_NamespacedWrapperPassesOnTheReport(t *testing.T) {
	refused, err := kvstore.NewNamespacedKVStore(tenantKV(t, noBatchBackend{seal.NewMemoryBackend()}), "home/")
	require.NoError(t, err)
	_, err = credentials.NewKVStore(refused)
	require.ErrorIs(t, err, credentials.ErrStoreNotAtomic)

	peb, err := pebble.New(pebble.TestConfig(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = peb.Close() })
	kv, err := kvstore.NewNamespacedKVStore(tenantKV(t, seal.NewStorageAdapter(peb)), "home/")
	require.NoError(t, err)
	_, err = credentials.NewKVStore(kv)
	require.NoError(t, err)

	guarded, ok := kv.(kvstore.MultiGuardedBatchKVStore)
	require.True(t, ok)
	ctx := context.Background()
	applied, err := guarded.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: "a"}}, []kvstore.KV{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}})
	require.NoError(t, err)
	require.True(t, applied)
	got, err := kv.Get(ctx, "b")
	require.NoError(t, err)
	require.Equal(t, []byte("2"), got)
}

// TestNewKVStore_RefusesASharedFileEngine: a tenant barrier over the file
// engine (shared between processes, so its guard check cannot share the
// engine's commit lock) is refused at construction, directly and through the
// namespaced wrapper.
func TestNewKVStore_RefusesASharedFileEngine(t *testing.T) {
	fdb, err := file.New(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = fdb.Close() })
	kv := tenantKV(t, seal.NewStorageAdapter(fdb))
	_, err = credentials.NewKVStore(kv)
	require.ErrorIs(t, err, credentials.ErrStoreNotAtomic)

	ns, err := kvstore.NewNamespacedKVStore(kv, "home/")
	require.NoError(t, err)
	_, err = credentials.NewKVStore(ns)
	require.ErrorIs(t, err, credentials.ErrStoreNotAtomic)
}

// guardedAtomicKV is every verb NewKVStore asks for by type (the conditional
// writes and the guarded batch) without the guarded-batch report.
type guardedAtomicKV interface {
	kvstore.AtomicKVStore
	kvstore.MultiGuardedBatchKVStore
}

// noReportStore offers every verb a credential store needs by type but
// cannot report whether its guarded batch works: the embedded interface
// promotes only guardedAtomicKV's methods, so HasGuardedBatch is hidden.
type noReportStore struct {
	guardedAtomicKV
}

// TestNewKVStore_RefusesAStoreThatCannotReport: offering every atomic verb
// by type is not enough; a store that does not report its guarded batch is
// refused by the report check, not trusted. The inner store is accepted on
// its own, so the refusal comes from the hidden report alone.
func TestNewKVStore_RefusesAStoreThatCannotReport(t *testing.T) {
	inner, ok := tenantKV(t, seal.NewMemoryBackend()).(guardedAtomicKV)
	require.True(t, ok, "the tenant barrier store offers every atomic verb")
	_, err := credentials.NewKVStore(inner)
	require.NoError(t, err, "the reporting store is accepted")

	_, reports := any(noReportStore{inner}).(kvstore.GuardedBatchReporter)
	require.False(t, reports, "noReportStore must hide the report")
	_, err = credentials.NewKVStore(noReportStore{inner})
	require.ErrorIs(t, err, credentials.ErrStoreNotAtomic)
}
