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

package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// erasingKV is a KV service with the erasing swap.
type erasingKV struct {
	*mockKVServicer
	kvstore.HistoryEraser
}

func TestKVServiceAdapter_SwapErasingHistory(t *testing.T) {
	ctx := context.Background()

	store := kvstore.NewMemoryKVStore()
	require.NoError(t, store.Put(ctx, "k", []byte("v1")))
	adapter := newKVServiceAdapter(erasingKV{&mockKVServicer{}, store}, nil, nil)
	swapped, err := kvstore.SwapErasingHistory(ctx, adapter, "k", []byte("v1"), []byte("v2"))
	require.NoError(t, err)
	require.True(t, swapped)
	got, err := store.Get(ctx, "k")
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got)

	// A service without the capability refuses; it never falls back to a
	// swap that leaves the earlier revisions behind.
	plain := &mockKVServicer{compareAndSwapFn: func(context.Context, string, []byte, []byte) (bool, error) {
		t.Error("the refused erasing swap ran a plain one")
		return true, nil
	}}
	swapped, err = kvstore.SwapErasingHistory(ctx, newKVServiceAdapter(plain, nil, nil), "k", []byte("v1"), []byte("v2"))
	require.ErrorIs(t, err, kvstore.ErrHistoryEraseUnsupported)
	require.False(t, swapped)
}
