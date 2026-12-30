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

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// Until the sealed format is active cluster-wide the service writes the
// plaintext format an older member reads, creates no data key, and a history
// copy made by such a rotation stays readable once the format is active.
func TestKeyWrap_SealedFormatWaitsForTheGate(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	legacy := sealedMagic + " legacy plaintext an older member wrote"
	require.NoError(t, mem.Put(ctx, credentialPrefix+"legacy", []byte(legacy)))
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger())
	require.NoError(t, err)
	var active atomic.Bool
	svc.SetSealedFormatGate(active.Load)
	assert.Equal(t, legacy, retrieveString(t, svc, "legacy"), "a magic-prefixed legacy value reads before activation")

	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("first-secret")))
	_, err = svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("second-secret"), GracePeriod: time.Hour})
	require.NoError(t, err)

	for key, want := range map[string]string{credentialPrefix + "db": "second-secret", versionKey("db", 1): "first-secret"} {
		raw, err := mem.Get(ctx, key)
		require.NoError(t, err, key)
		assert.False(t, isSealed(raw), "%s is written in the old format before activation", key)
		assert.Equal(t, want, string(raw), key)
	}
	_, err = mem.Get(ctx, keyringDataKey)
	require.ErrorIs(t, err, seal.ErrSecretNotFound, "no data key is created before activation")

	active.Store(true)

	assert.Equal(t, "second-secret", retrieveString(t, svc, "db"))
	old, err := bufferString(svc.RetrieveCredentialVersionBuffer(ctx, "db", 1))
	require.NoError(t, err)
	assert.Equal(t, "first-secret", old, "the old-format history copy is readable after activation")

	_, err = svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("third-secret"), GracePeriod: time.Hour})
	require.NoError(t, err)
	for _, key := range []string{credentialPrefix + "db", versionKey("db", 2)} {
		raw, err := mem.Get(ctx, key)
		require.NoError(t, err, key)
		assert.True(t, isSealed(raw), "%s is sealed after activation", key)
	}
	assert.Equal(t, "third-secret", retrieveString(t, svc, "db"))
	assert.Equal(t, legacy, retrieveString(t, svc, "legacy"), "a magic-prefixed legacy value reads after activation")
	for v, want := range map[uint64]string{1: "first-secret", 2: "second-secret"} {
		got, err := bufferString(svc.RetrieveCredentialVersionBuffer(ctx, "db", v))
		require.NoError(t, err)
		assert.Equal(t, want, got, "version %d", v)
	}
}

// A service ForTenant derives shares the system service's gate, set before
// or after the derivation, and a nil gate writes the sealed format at once.
func TestKeyWrap_SealedFormatGateReachesTenantServices(t *testing.T) {
	ctx := context.Background()
	system, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, seal.NewMemoryBackend(), testLogger())
	require.NoError(t, err)
	home := seal.NewMemoryBackend()
	tenant, err := system.ForTenant(ctx, "tenant-a", home, newLegacyBarrier(t))
	require.NoError(t, err)

	system.SetSealedFormatGate(func() bool { return false })
	require.NoError(t, tenant.StoreCredential(ctx, "db", []byte("plain")))
	raw, err := home.Get(ctx, credentialPrefix+"db")
	require.NoError(t, err)
	assert.False(t, isSealed(raw), "the tenant service follows the gate set on the system service")

	system.SetSealedFormatGate(nil)
	require.NoError(t, tenant.StoreCredential(ctx, "api", []byte("sealed")))
	raw, err = home.Get(ctx, credentialPrefix+"api")
	require.NoError(t, err)
	assert.True(t, isSealed(raw), "a nil gate writes the sealed format")
	assert.Equal(t, "plain", retrieveString(t, tenant, "db"))
	assert.Equal(t, "sealed", retrieveString(t, tenant, "api"))
}
