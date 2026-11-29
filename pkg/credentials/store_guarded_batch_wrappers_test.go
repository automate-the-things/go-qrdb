package credentials_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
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

// noReportStore offers the guarded batch by type but cannot report it.
type noReportStore struct {
	kvstore.MultiGuardedBatchKVStore
}

// TestNewKVStore_RefusesAStoreThatCannotReport: offering PutAllIfAllUnchanged
// is not enough; a store that does not report is refused, not trusted.
func TestNewKVStore_RefusesAStoreThatCannotReport(t *testing.T) {
	inner := tenantKV(t, seal.NewMemoryBackend()).(kvstore.MultiGuardedBatchKVStore)
	_, err := credentials.NewKVStore(noReportStore{inner})
	require.ErrorIs(t, err, credentials.ErrStoreNotAtomic)
}
