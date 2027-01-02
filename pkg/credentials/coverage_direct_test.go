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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// reportingStore is a Store that reports a fixed guarded-batch capability.
type reportingStore struct {
	Store
	guarded bool
}

func (r reportingStore) HasGuardedBatch() bool { return r.guarded }

var _ kvstore.GuardedBatchReporter = reportingStore{}

// A bound store reports the guarded batch of the store it holds, and none
// while it holds no store.
func TestBoundStore_HasGuardedBatchForwards(t *testing.T) {
	require.False(t, newBoundStore(nil).HasGuardedBatch(), "an unbound store has no guarded batch")
	require.True(t, newBoundStore(reportingStore{Store: newHomeStore(t), guarded: true}).HasGuardedBatch())
	require.False(t, newBoundStore(reportingStore{Store: newHomeStore(t), guarded: false}).HasGuardedBatch())

	b := newBoundStore(nil)
	require.NoError(t, b.bind(reportingStore{Store: newHomeStore(t), guarded: true}))
	require.True(t, b.HasGuardedBatch(), "a store bound later is the one asked")
}

// HoldsRecords is true once any layout prefix, or the move marker, holds a
// key, and reports a List failure rather than a false "empty".
func TestHoldsRecords(t *testing.T) {
	ctx := context.Background()

	empty := newHomeStore(t)
	held, err := HoldsRecords(ctx, empty)
	require.NoError(t, err)
	require.False(t, held, "an empty store holds no records")

	for _, key := range []string{
		credentialPrefix + "db",
		VersionKeyPrefix + "db/1",
		LayoutMovedPrefix + "db",
	} {
		t.Run(key, func(t *testing.T) {
			st := newHomeStore(t)
			require.NoError(t, st.Put(ctx, key, []byte("x")))
			held, err := HoldsRecords(ctx, st)
			require.NoError(t, err)
			require.True(t, held, "a store with %q holds records", key)
		})
	}

	faulty := &faultyStore{Store: newHomeStore(t), op: "list", key: credentialPrefix}
	held, err = HoldsRecords(ctx, faulty)
	require.ErrorIs(t, err, errInjected)
	require.False(t, held)
}

// failingBarriers is a TenantBarriers whose lookup fails with err.
type failingBarriers struct{ err error }

func (f failingBarriers) GetTenant(string) (*seal.TenantBarrier, error) { return nil, f.err }

// nilHomes is a tenant.HomeStoreSource that returns no store and no error.
type nilHomes struct{}

func (nilHomes) EnsureHome(context.Context, string) error { return nil }

func (nilHomes) HomeStore(context.Context, string) (kvstore.KVStore, error) { return nil, nil }

// TenantStore refuses a missing system service, passes through a barrier
// lookup failure other than "not found", and wraps a home store it cannot
// serve credentials from in a TenantHomeStoreError.
func TestTenantStore_DirectRefusals(t *testing.T) {
	ctx := context.Background()
	logger := testLogger()

	t.Run("nil system service", func(t *testing.T) {
		st, err := TenantStore(ctx, failingBarriers{}, nilHomes{}, nil, "acme")
		require.Nil(t, st)
		require.ErrorIs(t, err, ErrNilStore)
	})

	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("sys-pass"))
	require.NoError(t, err)
	sysBarrier, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "system/root"}, strategy)
	require.NoError(t, err)
	require.NoError(t, sysBarrier.Initialize(ctx, seal.MustCredentials(ctx, []byte("sys-pass"))))
	system, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, sysBarrier, logger)
	require.NoError(t, err)

	t.Run("barrier lookup failure", func(t *testing.T) {
		cause := errors.New("registry unavailable")
		st, err := TenantStore(ctx, failingBarriers{err: cause}, nilHomes{}, system, "acme")
		require.Nil(t, st)
		require.ErrorIs(t, err, cause)
		require.NotErrorIs(t, err, ErrNoTenantBarrier)
	})

	t.Run("home store not usable", func(t *testing.T) {
		registry, err := seal.NewBarrierRegistry(logger, sysBarrier)
		require.NoError(t, err)
		ts, err := seal.NewSoftwareStrategy(ctx, []byte("acme-pass"))
		require.NoError(t, err)
		tb, err := registry.RegisterTenant(ctx, "acme", seal.NewMemoryBackend(), seal.BarrierConfig{}, ts)
		require.NoError(t, err)
		require.NoError(t, tb.Barrier().Initialize(ctx, seal.MustCredentials(ctx, []byte("acme-pass"))))

		st, err := TenantStore(ctx, registry, nilHomes{}, system, "acme")
		require.Nil(t, st)
		var homeErr *TenantHomeStoreError
		require.ErrorAs(t, err, &homeErr)
		require.Equal(t, "acme", homeErr.TenantID)
		require.ErrorIs(t, err, ErrNilStore)
		require.Contains(t, err.Error(), `"acme"`)
		require.Contains(t, err.Error(), ErrNilStore.Error())
	})
}

// newCancellingManualService returns a manual-strategy service whose
// operations are admitted and then find ctx cancelled, so the step that
// seals the value into an enclave is the first to see the cancellation.
func newCancellingManualService(t *testing.T) (*CredentialService, context.Context) {
	t.Helper()
	svc, err := NewCredentialService(&Config{Strategy: StrategyManual}, nil, testLogger())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	svc.testHooks.afterAdmit = cancel
	return svc, ctx
}

// manualHolds reports whether the manual store holds a value for name.
func manualHolds(svc *CredentialService, name string) bool {
	svc.mu.RLock()
	defer svc.mu.RUnlock()
	_, ok := svc.manualCreds[name]
	return ok
}

// A manual store, submit or rotation whose ctx ends before the value is
// sealed fails with the cancellation and stores nothing.
func TestManual_SealFailureStoresNothing(t *testing.T) {
	t.Run("store", func(t *testing.T) {
		svc, ctx := newCancellingManualService(t)
		err := svc.StoreCredential(ctx, "db", []byte("secret"))
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, manualHolds(svc, "db"))
	})

	t.Run("submit", func(t *testing.T) {
		svc, err := NewCredentialService(&Config{Strategy: StrategyManual}, nil, testLogger())
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err = svc.SubmitCredential(ctx, "db", []byte("secret"))
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, manualHolds(svc, "db"))
		// The refused submit did not take the name: a later one succeeds.
		require.NoError(t, svc.SubmitCredential(context.Background(), "db", []byte("secret")))
		require.True(t, manualHolds(svc, "db"))
	})

	t.Run("rotate creating version 1", func(t *testing.T) {
		svc, ctx := newCancellingManualService(t)
		res, err := svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("secret")})
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, res)
		require.False(t, manualHolds(svc, "db"))
	})
}
