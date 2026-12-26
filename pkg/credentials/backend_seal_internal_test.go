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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

type atomicSeal struct{ sealed *atomic.Bool }

func (a atomicSeal) IsSealed() bool { return a.sealed.Load() }

// sealOnListStore seals the node once a List of the store returns.
type sealOnListStore struct {
	Store
	sealed *atomic.Bool
}

func (s sealOnListStore) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := s.Store.List(ctx, prefix)
	s.sealed.Store(true)
	return keys, err
}

// TestSealCheckedStore_EveryVerbHonorsTheSeal: every verb of a remote
// backend's store is refused with seal.ErrSealed while the node is sealed
// and reaches the opened store once it is unsealed; a List that a seal
// overtakes returns no keys.
func TestSealCheckedStore_EveryVerbHonorsTheSeal(t *testing.T) {
	ctx := context.Background()
	var sealed atomic.Bool
	inner := memStore(t)
	st := sealCheckedStore{Store: inner, gate: atomicSeal{&sealed}}
	writes := []kvstore.KV{{Key: "batch", Value: []byte("b")}}

	t.Run("sealed", func(t *testing.T) {
		sealed.Store(true)
		t.Cleanup(func() { sealed.Store(false) })
		require.ErrorIs(t, st.Put(ctx, "k", []byte("v")), seal.ErrSealed)
		require.ErrorIs(t, st.Delete(ctx, "k"), seal.ErrSealed)
		keys, err := st.List(ctx, "")
		require.ErrorIs(t, err, seal.ErrSealed)
		assert.Nil(t, keys)
		ok, err := st.PutIfAbsent(ctx, "k", []byte("v"))
		require.ErrorIs(t, err, seal.ErrSealed)
		assert.False(t, ok)
		ok, err = st.CompareAndSwap(ctx, "k", nil, []byte("v"))
		require.ErrorIs(t, err, seal.ErrSealed)
		assert.False(t, ok)
		ok, err = st.PutAllIfAllUnchanged(ctx, nil, writes)
		require.ErrorIs(t, err, seal.ErrSealed)
		assert.False(t, ok)
		held, err := holdsKey(ctx, inner, "k")
		require.NoError(t, err)
		assert.False(t, held, "a sealed node writes nothing")
	})

	t.Run("unsealed", func(t *testing.T) {
		ok, err := st.PutIfAbsent(ctx, "k", []byte("v1"))
		require.NoError(t, err)
		assert.True(t, ok)
		ok, err = st.CompareAndSwap(ctx, "k", []byte("v1"), []byte("v2"))
		require.NoError(t, err)
		assert.True(t, ok)
		require.NoError(t, st.Put(ctx, "p", []byte("x")))
		ok, err = st.PutAllIfAllUnchanged(ctx, nil, writes)
		require.NoError(t, err)
		assert.True(t, ok)
		keys, err := st.List(ctx, "")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"k", "p", "batch"}, keys)
		require.NoError(t, st.Delete(ctx, "p"))
		assert.Equal(t, kvstore.HasGuardedBatch(inner), st.HasGuardedBatch())
	})

	t.Run("sealed during the list", func(t *testing.T) {
		t.Cleanup(func() { sealed.Store(false) })
		racing := sealCheckedStore{Store: sealOnListStore{Store: inner, sealed: &sealed}, gate: atomicSeal{&sealed}}
		keys, err := racing.List(ctx, "")
		require.ErrorIs(t, err, seal.ErrSealed)
		assert.Nil(t, keys)
	})
}
