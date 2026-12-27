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

package service

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func credentialKeyVerbs(t *testing.T, svc CredentialServicer) CredentialKeyServicer {
	t.Helper()
	ks, err := CredentialKeys(svc)
	require.NoError(t, err)
	return ks
}

// Both verbs reach the system store and every tenant's, and a rewrap makes
// each store's wrapping anew while its credentials stay readable.
func TestCredentialKeys_CoverEveryStore(t *testing.T) {
	kek, err := credentials.NewSoftwareKeyWrapper(bytes.Repeat([]byte{7}, 32))
	require.NoError(t, err)
	f := newTenantCredentialFixture(t, credentials.WithKeyWrapper(kek), credentials.WithReplicaID(3))
	ks := credentialKeyVerbs(t, f.svc)

	st, err := ks.CredentialKeyStatus(f.system)
	require.NoError(t, err)
	require.Empty(t, st, "no store has a data key yet")

	for _, ctx := range []context.Context{f.system, f.acme, f.globex} {
		require.NoError(t, f.svc.CredentialStore(ctx, "db", []byte("value")))
	}
	before, err := ks.CredentialKeyStatus(f.system)
	require.NoError(t, err)
	require.Len(t, before, 3)

	require.NoError(t, ks.RewrapCredentialKey(f.system))
	after, err := ks.CredentialKeyStatus(f.system)
	require.NoError(t, err)
	require.Len(t, after, 3)
	tenants := make([]string, 0, len(after))
	for i, w := range after {
		tenants = append(tenants, w.TenantID)
		assert.Equal(t, uint64(3), w.ReplicaID)
		assert.Equal(t, kek.Name(), w.Wrapper)
		assert.True(t, w.CreatedAt.After(before[i].CreatedAt), "%s was not wrapped again", w.TenantID)
	}
	assert.Equal(t, []string{"", "acme", "globex"}, tenants, "the system store has no tenant")
	for _, ctx := range []context.Context{f.system, f.acme, f.globex} {
		got, err := retrieveBytesFrom(ctx, f.svc, "db")
		require.NoError(t, err)
		assert.Equal(t, []byte("value"), got)
	}
}

// A tenant is refused both verbs, whatever its own store holds.
func TestCredentialKeys_RefuseATenant(t *testing.T) {
	f := newTenantCredentialFixture(t)
	ks := credentialKeyVerbs(t, f.svc)
	require.NoError(t, f.svc.CredentialStore(f.acme, "db", []byte("value")))

	var refused *tenant.PlatformOperatorRequiredError
	require.ErrorAs(t, ks.RewrapCredentialKey(f.acme), &refused)
	assert.Equal(t, "acme", refused.IdentityTenantID)
	st, err := ks.CredentialKeyStatus(f.acme)
	require.ErrorAs(t, err, &refused)
	assert.Nil(t, st)
}

// A sealed tenant is reported by name and the other stores are still done.
func TestCredentialKeys_ReportASealedTenant(t *testing.T) {
	f := newTenantCredentialFixture(t)
	ks := credentialKeyVerbs(t, f.svc)
	for _, ctx := range []context.Context{f.system, f.acme, f.globex} {
		require.NoError(t, f.svc.CredentialStore(ctx, "db", []byte("value")))
	}
	before, err := ks.CredentialKeyStatus(f.system)
	require.NoError(t, err)
	acme, err := f.registry.GetTenant("acme")
	require.NoError(t, err)
	require.NoError(t, acme.Seal())

	err = ks.RewrapCredentialKey(f.system)
	var sealed *BarrierSealedError
	require.ErrorAs(t, err, &sealed)
	assert.Contains(t, err.Error(), `"acme"`)
	_, err = ks.CredentialKeyStatus(f.system)
	require.ErrorAs(t, err, &sealed)

	core := f.svc.(*CredentialService)
	globex, err := core.store(f.globex)
	require.NoError(t, err)
	st, err := globex.CredentialKeyStatus(f.globex)
	require.NoError(t, err)
	require.Len(t, st, 1)
	assert.True(t, st[0].CreatedAt.After(before[2].CreatedAt), "globex was not wrapped again")
}

// The key delivered to another member is that of the store named, and a store
// that cannot be opened delivers none.
func TestDataKeyForMember_OfTheStoreNamed(t *testing.T) {
	f := newTenantCredentialFixture(t)
	core := f.svc.(*CredentialService)
	for _, ctx := range []context.Context{f.system, f.acme} {
		require.NoError(t, f.svc.CredentialStore(ctx, "db", []byte("value")))
	}
	system, err := core.DataKeyForMember(f.system, "system", "node-2")
	require.NoError(t, err)
	require.Len(t, system, 32)
	acme, err := core.DataKeyForMember(f.system, "acme", "node-2")
	require.NoError(t, err)
	require.Len(t, acme, 32)
	assert.NotEqual(t, system, acme)

	_, err = core.DataKeyForMember(f.system, "globex", "node-2")
	require.ErrorIs(t, err, credentials.ErrDataKeyMissing)
	_, err = core.DataKeyForMember(f.system, "nobody", "node-2")
	require.ErrorIs(t, err, credentials.ErrNoTenantBarrier)

	tb, err := f.registry.GetTenant("acme")
	require.NoError(t, err)
	require.NoError(t, tb.Seal())
	_, err = core.DataKeyForMember(f.system, "acme", "node-2")
	var sealed *BarrierSealedError
	require.ErrorAs(t, err, &sealed)
}

// The manual strategy keeps no data key; a servicer without the verbs
// answers the same.
func TestCredentialKeys_ManualStrategy(t *testing.T) {
	manual, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyManual}, nil, testLogger())
	require.NoError(t, err)
	ks := credentialKeyVerbs(t, NewCredentialService(manual))
	require.ErrorIs(t, ks.RewrapCredentialKey(context.Background()), credentials.ErrStrategyNotSupported)
	_, err = ks.CredentialKeyStatus(context.Background())
	require.ErrorIs(t, err, credentials.ErrStrategyNotSupported)

	_, err = CredentialKeys(struct{ CredentialServicer }{})
	require.ErrorIs(t, err, credentials.ErrStrategyNotSupported)
}
