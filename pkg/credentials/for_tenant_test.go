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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// newHomeStore returns a Store over a fresh in-memory atomic KV, the shape of
// a tenant's home store.
func newHomeStore(t *testing.T) Store {
	t.Helper()
	home, err := NewKVStore(kvstoretest.NewGuardedMemoryStore())
	require.NoError(t, err)
	return home
}

// newLegacyBarrier returns a tenant barrier closed at cleanup.
func newLegacyBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	barrier := newTestBarrier(t)
	t.Cleanup(func() { _ = barrier.Close() })
	return barrier
}

func TestForTenant_SharesAuditLogger(t *testing.T) {
	parent, al := newAuditManualService(t)

	derived, err := parent.ForTenant(context.Background(), "tenant-a", newHomeStore(t), newLegacyBarrier(t))
	require.NoError(t, err)
	require.NotSame(t, parent, derived)
	assert.Equal(t, StrategyBarrier, derived.Strategy())

	require.NoError(t, derived.StoreCredential(auditCtx(), "tenant-key", []byte("v")))

	ev, ok := al.findByAction("store")
	require.True(t, ok, "expected the derived store's audit event on the parent's logger")
	assert.Equal(t, "credential:tenant-key", ev.Resource)
}

func TestForTenant_IsolatedFromParent(t *testing.T) {
	parent := newBarrierService(t)

	derived, err := parent.ForTenant(context.Background(), "tenant-a", newHomeStore(t), newLegacyBarrier(t))
	require.NoError(t, err)
	ctx := auditCtx()
	require.NoError(t, derived.StoreCredential(ctx, "tenant-only", []byte("secret")))

	buf, err := derived.RetrieveCredentialBuffer(ctx, "tenant-only")
	require.NoError(t, err)
	equal, err := buf.EqualBytes([]byte("secret"))
	require.NoError(t, err)
	assert.True(t, equal)
	buf.Destroy()

	_, err = parent.RetrieveCredentialBuffer(ctx, "tenant-only")
	assert.ErrorIs(t, err, ErrCredentialNotFound,
		"the parent store must not see the derived store's credential")
}

// TestForTenant_HomeStoreSharedAcrossNodes is the cross-node case: two nodes'
// services over one replicated home store, each with its own node-local
// barrier, read the same policy and value.
func TestForTenant_HomeStoreSharedAcrossNodes(t *testing.T) {
	home := newHomeStore(t)
	ctx := auditCtx()

	nodeA, err := newBarrierService(t).ForTenant(context.Background(), "tenant-a", home, newLegacyBarrier(t))
	require.NoError(t, err)
	nodeB, err := newBarrierService(t).ForTenant(context.Background(), "tenant-a", home, newLegacyBarrier(t))
	require.NoError(t, err)

	require.NoError(t, nodeA.StoreCredential(ctx, "shared", []byte("v1")))
	policy := RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 2}
	require.NoError(t, nodeA.SetRotationPolicy(ctx, "shared", policy))

	got, err := nodeB.RotationPolicy(ctx, "shared")
	require.NoError(t, err)
	assert.Equal(t, policy, got, "a policy set on node A must be the record node B reads")

	buf, err := nodeB.RetrieveCredentialBuffer(ctx, "shared")
	require.NoError(t, err)
	equal, err := buf.EqualBytes([]byte("v1"))
	require.NoError(t, err)
	assert.True(t, equal)
	buf.Destroy()
}

func TestForTenant_NilHome(t *testing.T) {
	parent := newBarrierService(t)
	derived, err := parent.ForTenant(context.Background(), "tenant-a", nil, newLegacyBarrier(t))
	assert.ErrorIs(t, err, ErrNilStore)
	assert.Nil(t, derived)
}

func TestForTenant_NilBarrier(t *testing.T) {
	parent := newBarrierService(t)
	derived, err := parent.ForTenant(context.Background(), "tenant-a", newHomeStore(t), nil)
	assert.ErrorIs(t, err, ErrNilBarrier)
	assert.Nil(t, derived)
}

// plainKV serves no conditional writes.
type plainKV struct{ kvstore.KVStore }

func TestNewKVStore_RefusesNilAndNonAtomic(t *testing.T) {
	_, err := NewKVStore(nil)
	assert.ErrorIs(t, err, ErrNilStore)

	_, err = NewKVStore(plainKV{kvstore.NewMemoryKVStore()})
	assert.ErrorIs(t, err, ErrStoreNotAtomic)

	// Conditional writes alone are not enough: a rotation commits its
	// records in one guarded batch.
	_, err = NewKVStore(kvstore.NewMemoryKVStore())
	assert.ErrorIs(t, err, ErrStoreNotAtomic)
}

func TestNewKVStore_MissingKeyIsSecretNotFound(t *testing.T) {
	kv := kvstoretest.NewGuardedMemoryStore()
	store, err := NewKVStore(kv)
	require.NoError(t, err)
	ctx := context.Background()

	_, err = store.Get(ctx, "absent")
	assert.ErrorIs(t, err, seal.ErrSecretNotFound)

	require.NoError(t, kv.Put(ctx, "present", []byte("v")))
	got, err := store.Get(ctx, "present")
	require.NoError(t, err)
	assert.Equal(t, []byte("v"), got)
}

// A read that fails is reported as that failure, not as a missing key, so a
// caller never takes an unreadable record for an absent one.
func TestNewKVStore_FailedReadIsNotSecretNotFound(t *testing.T) {
	kv := kvstoretest.NewGuardedMemoryStore()
	store, err := NewKVStore(kv)
	require.NoError(t, err)
	require.NoError(t, kv.Put(context.Background(), "present", []byte("v")))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	got, err := store.Get(ctx, "present")
	require.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, seal.ErrSecretNotFound)
	assert.Nil(t, got)
}

// writeCountingStore counts the writes a home store receives and, while
// armed, refuses the first one with errInjected.
type writeCountingStore struct {
	Store
	writes atomic.Int64
	armed  atomic.Bool
}

func (w *writeCountingStore) write() error {
	w.writes.Add(1)
	if w.armed.CompareAndSwap(true, false) {
		return errInjected
	}
	return nil
}

func (w *writeCountingStore) Put(ctx context.Context, key string, value []byte) error {
	if err := w.write(); err != nil {
		return err
	}
	return w.Store.Put(ctx, key, value)
}

func (w *writeCountingStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := w.write(); err != nil {
		return false, err
	}
	return w.Store.PutIfAbsent(ctx, key, value)
}

func (w *writeCountingStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if err := w.write(); err != nil {
		return false, err
	}
	return w.Store.PutAllIfAllUnchanged(ctx, guards, writes)
}

func (w *writeCountingStore) Delete(ctx context.Context, key string) error {
	if err := w.write(); err != nil {
		return err
	}
	return w.Store.Delete(ctx, key)
}

func requireTenantValue(t *testing.T, svc *CredentialService, name, want string) {
	t.Helper()
	buf, err := svc.RetrieveCredentialBuffer(auditCtx(), name)
	require.NoError(t, err)
	defer buf.Destroy()
	equal, err := buf.EqualBytes([]byte(want))
	require.NoError(t, err)
	assert.True(t, equal, "credential %q must resolve to %q", name, want)
}

// A tenant barrier's legacy records migrate into the tenant's home store
// on the first ForTenant call; a second call for the same barrier writes
// nothing to the home store.
func TestForTenant_MigratesLegacyOnceIntoHome(t *testing.T) {
	home := &writeCountingStore{Store: newHomeStore(t)}
	legacy := newLegacyBarrier(t)
	writeLegacy(t, legacy, "tenant-db", "v2", "v1", nil)
	parent := newBarrierService(t)

	first, err := parent.ForTenant(context.Background(), "tenant-a", home, legacy)
	require.NoError(t, err)
	require.Positive(t, home.writes.Load(), "the first call must migrate into the home store")
	requireTenantValue(t, first, "tenant-db", "v2")

	before := home.writes.Load()
	second, err := parent.ForTenant(context.Background(), "tenant-a", home, legacy)
	require.NoError(t, err)
	assert.Equal(t, before, home.writes.Load(), "a second ForTenant for the same barrier must migrate nothing")
	requireTenantValue(t, second, "tenant-db", "v2")
}

// A tenant migration that fails refuses the derived service, and the next
// ForTenant call migrates the barrier and serves its credentials.
func TestForTenant_FailedMigrationRefusedThenRetrySucceeds(t *testing.T) {
	home := &writeCountingStore{Store: newHomeStore(t)}
	home.armed.Store(true)
	legacy := newLegacyBarrier(t)
	writeLegacy(t, legacy, "tenant-db", "v2", "v1", nil)
	parent := newBarrierService(t)

	svc, err := parent.ForTenant(context.Background(), "tenant-a", home, legacy)
	require.ErrorIs(t, err, errInjected, "a failed tenant migration must refuse the derived service")
	assert.Nil(t, svc)

	svc, err = parent.ForTenant(context.Background(), "tenant-a", home, legacy)
	require.NoError(t, err, "the retry must migrate the barrier")
	requireTenantValue(t, svc, "tenant-db", "v2")
}
