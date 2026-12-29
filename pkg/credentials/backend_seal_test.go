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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// sealableLocal is a bound local store that reports a seal state, as the
// seal barrier and the data plane's seal-gated store do.
type sealableLocal struct {
	credentials.Store
	sealed *atomic.Bool
}

func (s sealableLocal) IsSealed() bool { return s.sealed.Load() }

// sealOnGetStore seals the node once a read of the remote store returns,
// standing in for a seal that lands while the read is in flight.
type sealOnGetStore struct {
	credentials.Store
	armed  *atomic.Bool
	sealed *atomic.Bool
}

func (s sealOnGetStore) Get(ctx context.Context, key string) ([]byte, error) {
	b, err := s.Store.Get(ctx, key)
	if s.armed.Load() {
		s.sealed.Store(true)
	}
	return b, err
}

// TestFakeRemote_SealGatesRemoteStore: a remote backend's store keeps the
// bound store's seal check. A sealed node returns no value and writes
// nothing, and a seal landing while a read is in flight withholds the
// bytes the remote store returned.
func TestFakeRemote_SealGatesRemoteStore(t *testing.T) {
	ctx := context.Background()
	var sealed, armed atomic.Bool
	remote, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	require.NoError(t, err)
	deployment := t.Name()
	fakeDeployments.Store(deployment, sealOnGetStore{Store: remote, armed: &armed, sealed: &sealed})
	t.Cleanup(func() { fakeDeployments.Delete(deployment) })

	svc, err := credentials.NewCredentialService(&credentials.Config{
		Strategy:       credentials.StrategyBarrier,
		Backend:        fakeRemoteName,
		BackendOptions: map[string]string{"deployment": deployment},
	}, sealableLocal{Store: newMemoryStore(t), sealed: &sealed}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "api-key", []byte("v1")))

	t.Run("sealed before the read", func(t *testing.T) {
		sealed.Store(true)
		t.Cleanup(func() { sealed.Store(false) })
		got, err := svc.ReadCredential(ctx, "api-key", 0)
		require.ErrorIs(t, err, seal.ErrSealed)
		assert.Nil(t, got)
		require.ErrorIs(t, svc.StoreCredential(ctx, "other", []byte("x")), seal.ErrSealed)
		keys, err := remote.List(ctx, "")
		require.NoError(t, err)
		for _, k := range keys {
			assert.NotContains(t, k, "other", "a sealed node writes nothing to the remote store")
		}
	})

	t.Run("sealed during the read", func(t *testing.T) {
		armed.Store(true)
		t.Cleanup(func() { armed.Store(false); sealed.Store(false) })
		got, err := svc.ReadCredential(ctx, "api-key", 0)
		require.ErrorIs(t, err, seal.ErrSealed)
		assert.Nil(t, got)
	})

	t.Run("unsealed again", func(t *testing.T) {
		got, err := svc.ReadCredential(ctx, "api-key", 0)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), got.Version)
	})
}
