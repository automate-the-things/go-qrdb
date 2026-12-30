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

package kvstore

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// eraserOnlyStore records the erasing swaps that reach it and answers them
// with err.
type eraserOnlyStore struct {
	AtomicKVStore
	keys []string
	err  error
}

func (s *eraserOnlyStore) SwapErasingHistory(_ context.Context, key string, _, _ []byte) (bool, error) {
	s.keys = append(s.keys, key)
	return s.err == nil, s.err
}

func TestErrHistoryEraseUnsupported_IsNotApplied(t *testing.T) {
	require.ErrorIs(t, ErrHistoryEraseUnsupported, ErrNotApplied)
	require.NotErrorIs(t, ErrNotApplied, ErrHistoryEraseUnsupported)
	require.NotErrorIs(t, ErrHistoryEraseUnsupported, ErrAtomicWriteUnsupported)
	require.EqualError(t, ErrHistoryEraseUnsupported, "kvstore: store cannot remove a record's earlier revisions")
}

// A store without the capability is refused, bare or behind a namespace, and
// its record is left as it was.
func TestSwapErasingHistory_RefusesAStoreWithoutTheCapability(t *testing.T) {
	ctx := context.Background()
	ns, inner := newAtomicOnlyNamespace(t)
	require.NoError(t, ns.Put(ctx, "k", []byte("v1")))

	for name, tc := range map[string]struct {
		store KVStore
		key   string
	}{
		"bare":       {atomicOnlyStore{AtomicKVStore: inner}, "acme/system/k"},
		"namespaced": {ns, "k"},
	} {
		swapped, err := SwapErasingHistory(ctx, tc.store, tc.key, []byte("v1"), []byte("v2"))
		require.ErrorIs(t, err, ErrHistoryEraseUnsupported, name)
		require.False(t, swapped, name)
	}
	got, err := inner.Get(ctx, "acme/system/k")
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), got)
}

func TestSwapErasingHistory_MemoryStoreSwapsOnTheExpectedValueOnly(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryKVStore()
	require.NoError(t, store.Put(ctx, "k", []byte("v1")))

	swapped, err := SwapErasingHistory(ctx, store, "k", []byte("stale"), []byte("v2"))
	require.NoError(t, err)
	require.False(t, swapped)
	got, err := store.Get(ctx, "k")
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), got)

	swapped, err = SwapErasingHistory(ctx, store, "k", []byte("v1"), []byte("v2"))
	require.NoError(t, err)
	require.True(t, swapped)
	got, err = store.Get(ctx, "k")
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got)
}

// failingSwapStore is a memory store whose own CompareAndSwap fails.
type failingSwapStore struct {
	*MemoryKVStore
	err error
}

func (s failingSwapStore) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, s.err
}

// A type that embeds the memory store swaps through its own CompareAndSwap.
func TestSwapErasingHistory_WrapperOfAMemoryStoreUsesItsOwnSwap(t *testing.T) {
	ctx := context.Background()
	store := failingSwapStore{MemoryKVStore: NewMemoryKVStore(), err: context.DeadlineExceeded}
	require.NoError(t, store.Put(ctx, "k", []byte("v1")))

	swapped, err := SwapErasingHistory(ctx, store, "k", []byte("v1"), []byte("v2"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, swapped)
	got, err := store.Get(ctx, "k")
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), got)
}

// Every namespaced form -- over an atomic store and over one that also takes
// guarded batches -- confines the key and hands back the inner store's answer.
func TestSwapErasingHistory_NamespacedStoreConfinesTheKey(t *testing.T) {
	ctx := context.Background()

	guarded, err := NewNamespacedKVStore(&probeAnswerStore{MemoryKVStore: NewMemoryKVStore()}, "acme/system/")
	require.NoError(t, err)
	require.Implements(t, (*MultiGuardedBatchKVStore)(nil), guarded)
	require.NoError(t, guarded.Put(ctx, "k", []byte("v1")))
	swapped, err := SwapErasingHistory(ctx, guarded, "k", []byte("v1"), []byte("v2"))
	require.NoError(t, err)
	require.True(t, swapped)

	inner := &eraserOnlyStore{AtomicKVStore: NewMemoryKVStore()}
	atomic, err := NewNamespacedKVStore(inner, "acme/system/")
	require.NoError(t, err)
	swapped, err = SwapErasingHistory(ctx, atomic, "k", nil, []byte("v2"))
	require.NoError(t, err)
	require.True(t, swapped)
	require.Equal(t, []string{"acme/system/k"}, inner.keys)

	inner.err = context.DeadlineExceeded
	swapped, err = SwapErasingHistory(ctx, atomic, "k", nil, []byte("v2"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, swapped)
}
