// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
