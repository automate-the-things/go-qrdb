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
