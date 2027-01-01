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

package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// emptyKeys are the two forms of an unseal without a key.
var emptyKeys = map[string][]byte{"nil": nil, "empty": {}}

// newSealedTenant creates tenant "acme", initializes its barrier with strategy
// and passphrase, stores one value and seals the barrier.
func newSealedTenant(t *testing.T, strategy seal.StrategyID, passphrase []byte) (*TenantService, *seal.TenantBarrier) {
	t.Helper()
	svc, reg := newTestService(t)
	_, err := svc.CreateTenant(context.Background(), "acme", "Acme", "", testFirstAdmin())
	require.NoError(t, err)
	ctx := WithTenantID(context.Background(), "acme")
	_, err = svc.TenantBarrierInitWithStrategy(ctx, "acme", passphrase, 0, 0, strategy, nil)
	require.NoError(t, err)
	tb, err := reg.GetTenant("acme")
	require.NoError(t, err)
	require.NoError(t, tb.Barrier().Put(ctx, "k", []byte("v")))
	require.NoError(t, svc.TenantBarrierSeal(ctx, "acme"))
	require.True(t, tb.IsSealed())
	return svc, tb
}

// TestTenantBarrierUnseal_NoneWithoutKey: a sealed none barrier opens without
// a key and serves what it held, as it does with a key it has no use for.
func TestTenantBarrierUnseal_NoneWithoutKey(t *testing.T) {
	keys := map[string][]byte{"unused": []byte("unused")}
	for name, key := range emptyKeys {
		keys[name] = key
	}
	for name, key := range keys {
		t.Run(name, func(t *testing.T) {
			svc, tb := newSealedTenant(t, seal.StrategyNone, nil)
			ctx := WithTenantID(context.Background(), "acme")

			require.NoError(t, svc.TenantBarrierUnseal(ctx, "acme", key))
			require.False(t, tb.IsSealed())
			got, err := tb.Barrier().Get(ctx, "k")
			require.NoError(t, err)
			require.Equal(t, []byte("v"), got)
		})
	}
}

// TestTenantBarrierUnseal_NoneWithoutKeyAfterRestart: a barrier not unsealed
// since the restart is recognized by its persisted root key record.
func TestTenantBarrierUnseal_NoneWithoutKeyAfterRestart(t *testing.T) {
	f := newProviderUnsealFixture(t, seal.NewNoneStrategy())
	require.True(t, f.barrier(t).IsSealed())

	require.NoError(t, f.svc.TenantBarrierUnseal(WithTenantID(context.Background(), "acme"), "acme", nil))
	require.False(t, f.barrier(t).IsSealed())
}

// TestTenantBarrierUnseal_PassphraseWithoutKeyRefused: a passphrase barrier
// refuses an unseal without a key and stays sealed.
func TestTenantBarrierUnseal_PassphraseWithoutKeyRefused(t *testing.T) {
	passphrase := []byte("tenant-passphrase")
	svc, tb := newSealedTenant(t, seal.StrategyPassphrase, passphrase)
	ctx := WithTenantID(context.Background(), "acme")
	for name, key := range emptyKeys {
		require.ErrorIs(t, svc.TenantBarrierUnseal(ctx, "acme", key), ErrEmptyPassphrase, name)
		require.True(t, tb.IsSealed(), name)
	}
	require.NoError(t, svc.TenantBarrierUnseal(ctx, "acme", []byte("tenant-passphrase")))
}

// TestTenantBarrierUnseal_NoneWithoutKeyOtherCallerRefused: only the tenant
// itself opens its none barrier.
func TestTenantBarrierUnseal_NoneWithoutKeyOtherCallerRefused(t *testing.T) {
	svc, tb := newSealedTenant(t, seal.StrategyNone, nil)
	callers := map[string]context.Context{
		"another tenant": WithTenantID(context.Background(), "attacker"),
		"no tenant":      context.Background(),
	}
	for name, ctx := range callers {
		var scope *TenantScopeError
		require.ErrorAs(t, svc.TenantBarrierUnseal(ctx, "acme", nil), &scope, name)
		require.Equal(t, "acme", scope.TargetTenantID, name)
		require.True(t, tb.IsSealed(), name)
	}
}

// TestTenantBarrierUnseal_NoneWithoutKeyUnknownTenantRefused: a tenant with no
// metadata is not found, even where a none barrier is registered under its ID.
func TestTenantBarrierUnseal_NoneWithoutKeyUnknownTenantRefused(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := WithTenantID(context.Background(), "ghost")
	require.ErrorIs(t, svc.TenantBarrierUnseal(ctx, "ghost", nil), ErrTenantNotFound)

	base := seal.NewMemoryBackend()
	require.NoError(t, base.Put(ctx, "ghost/tenant/ghost/root-key", []byte(`{"strategy":"none"}`)))
	registerColdBarrier(t, svc, "ghost", base)
	st, err := svc.registry.TenantStatus("ghost")
	require.NoError(t, err)
	require.Equal(t, seal.StrategyNone, st.Strategy, "the registered barrier is recorded as none")
	require.ErrorIs(t, svc.TenantBarrierUnseal(ctx, "ghost", nil), ErrTenantNotFound)
}

// TestTenantBarrierUnseal_WithoutKeyRefusedUnlessRecordedNone: a barrier
// recorded under any other strategy, and one whose strategy is missing or
// cannot be read, refuses an unseal without a key.
func TestTenantBarrierUnseal_WithoutKeyRefusedUnlessRecordedNone(t *testing.T) {
	cases := map[string]struct {
		record     string
		readErr    error
		unreadable bool // the status reports the record's read error
	}{
		"shamir":           {record: `{"strategy":"` + string(seal.StrategyShamir) + `"}`},
		"platform":         {record: `{"strategy":"` + string(seal.StrategySystemBarrier) + `"}`},
		"provider":         {record: `{"strategy":"` + string(keyStatusStrategy) + `"}`},
		"unknown strategy": {record: `{"strategy":"no-such-strategy"}`},
		"no strategy":      {record: `{}`, unreadable: true},
		"corrupt record":   {record: `not json`, unreadable: true},
		"not initialized":  {},
		"read failure":     {record: `{"strategy":"none"}`, readErr: errors.New("root key store down"), unreadable: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			svc, _, _ := newMarkerService(t)
			ctx := WithTenantID(context.Background(), "acme")
			base := &rootKeyFaultStore{MemoryBackend: seal.NewMemoryBackend(), readErr: tc.readErr}
			if tc.record != "" {
				require.NoError(t, base.Put(ctx, "acme/tenant/acme/root-key", []byte(tc.record)))
			}
			if tc.unreadable {
				registerBarrierOver(t, svc, "acme", base)
				_, err := svc.registry.TenantStatus("acme")
				require.Error(t, err, "the status reports the unreadable record")
			} else {
				registerColdBarrier(t, svc, "acme", base)
			}

			require.ErrorIs(t, svc.TenantBarrierUnseal(ctx, "acme", nil), ErrEmptyPassphrase)
			tb, err := svc.registry.GetTenant("acme")
			require.NoError(t, err)
			require.True(t, tb.IsSealed())
		})
	}
}
