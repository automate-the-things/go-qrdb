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

package credentials

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// tenantRecordingBackend is a local backend that records the tenant of
// every Open.
type tenantRecordingBackend struct {
	localBackend
	mu      sync.Mutex
	tenants []string
}

func (b *tenantRecordingBackend) Open(tenant string, local Store) (Store, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tenants = append(b.tenants, tenant)
	return local, nil
}

// TestForTenant_RefusesSystemTenant: the system tenant's service is the
// node-wide one, never one ForTenant derives.
func TestForTenant_RefusesSystemTenant(t *testing.T) {
	parent := newBarrierService(t)
	for _, id := range []string{"", tenantid.System} {
		svc, err := parent.ForTenant(context.Background(), id, newHomeStore(t), newLegacyBarrier(t))
		require.ErrorIs(t, err, ErrForTenantSystem, "tenant %q", id)
		assert.Nil(t, svc)
	}
}

// TestBackendOpen_GetsTheTenantID: the system service opens its store
// under the system tenant, and a service ForTenant derives opens the
// tenant's home store under the tenant's id.
func TestBackendOpen_GetsTheTenantID(t *testing.T) {
	rec := &tenantRecordingBackend{}
	parent, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, newHomeStore(t), testLogger(), withBackend(rec))
	require.NoError(t, err)
	_, err = parent.ForTenant(context.Background(), "tenant-a", newHomeStore(t), newLegacyBarrier(t))
	require.NoError(t, err)
	assert.Equal(t, []string{tenantid.System, "tenant-a"}, rec.tenants)
}

// listFailStore fails every List.
type listFailStore struct{ Store }

var errNamespaceListFault = errors.New("list fault")

func (listFailStore) List(context.Context, string) ([]string, error) {
	return nil, errNamespaceListFault
}

// TestNamespacedStore_RefusesBadArguments: a nil store and a namespace
// that is empty or holds a "/" are refused.
func TestNamespacedStore_RefusesBadArguments(t *testing.T) {
	_, err := NamespacedStore(nil, "a")
	require.ErrorIs(t, err, ErrNilStore)
	for _, ns := range []string{"", "a/b"} {
		_, err := NamespacedStore(newHomeStore(t), ns)
		var bad *InvalidNamespaceError
		require.ErrorAs(t, err, &bad, "namespace %q", ns)
		assert.Equal(t, ns, bad.Namespace)
		assert.Contains(t, err.Error(), `is empty or holds a "/"`)
	}
}

// TestNamespacedStore_KeepsNamespacesApart: two namespaces over one store
// write, read, list, swap and delete the same key without seeing each
// other's record.
func TestNamespacedStore_KeepsNamespacesApart(t *testing.T) {
	ctx := context.Background()
	shared := newHomeStore(t)
	a, err := NamespacedStore(shared, "tenant-a")
	require.NoError(t, err)
	b, err := NamespacedStore(shared, "tenant-b")
	require.NoError(t, err)

	require.NoError(t, a.Put(ctx, "k", []byte("a1")))
	_, err = b.Get(ctx, "k")
	require.ErrorIs(t, err, seal.ErrSecretNotFound)
	ok, err := b.PutIfAbsent(ctx, "k", []byte("b1"))
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = a.CompareAndSwap(ctx, "k", []byte("b1"), []byte("x"))
	require.NoError(t, err)
	assert.False(t, ok, "a swap guarded by the other namespace's value")
	ok, err = a.CompareAndSwap(ctx, "k", []byte("a1"), []byte("a2"))
	require.NoError(t, err)
	assert.True(t, ok)

	ok, err = b.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: "k", Value: []byte("b1")}},
		[]kvstore.KV{{Key: "k", Value: []byte("b2")}, {Key: "j", Value: []byte("bj")}})
	require.NoError(t, err)
	require.True(t, ok)

	got, err := a.Get(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, "a2", string(got))
	got, err = b.Get(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, "b2", string(got))

	keys, err := a.List(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"k"}, keys)
	keys, err = b.List(ctx, "")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"k", "j"}, keys)

	require.NoError(t, a.Delete(ctx, "k"))
	_, err = a.Get(ctx, "k")
	require.ErrorIs(t, err, seal.ErrSecretNotFound)
	got, err = b.Get(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, "b2", string(got))

	failing, err := NamespacedStore(listFailStore{shared}, "tenant-a")
	require.NoError(t, err)
	_, err = failing.List(ctx, "")
	require.ErrorIs(t, err, errNamespaceListFault)
}
