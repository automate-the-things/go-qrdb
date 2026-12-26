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

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

func TestKVServiceAdapter_SwapErasingHistory(t *testing.T) {
	const key = "acme/__sys:dek/keys/orders"
	ctx := context.Background()

	host := backend.NewLocalBackend(engine.NewKVEngine(memory.NewStorage()))
	t.Cleanup(func() { _ = host.Close() })
	adapter := newKVServiceAdapter(service.NewKVService(host, 0), nil, nil)
	require.NoError(t, adapter.Put(ctx, key, []byte("v1")))
	swapped, err := kvstore.SwapErasingHistory(ctx, adapter, key, []byte("v1"), []byte("v2"))
	require.NoError(t, err)
	require.True(t, swapped)
	got, err := adapter.Get(ctx, key)
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), got)

	// The command takes the record of a named data key only, so this refusal
	// shows that the adapter sent it and not a plain compare-and-swap.
	require.NoError(t, adapter.Put(ctx, "k", []byte("v1")))
	_, err = kvstore.SwapErasingHistory(ctx, adapter, "k", []byte("v1"), []byte("v2"))
	require.ErrorContains(t, err, "the key is not the record of a named key")

	// A service without the capability refuses; it never falls back to a
	// swap that leaves the earlier revisions behind.
	plain := &mockKVServicer{compareAndSwapFn: func(context.Context, string, []byte, []byte) (bool, error) {
		t.Error("the refused erasing swap ran a plain one")
		return true, nil
	}}
	swapped, err = kvstore.SwapErasingHistory(ctx, newKVServiceAdapter(plain, nil, nil), key, []byte("v1"), []byte("v2"))
	require.ErrorIs(t, err, kvstore.ErrHistoryEraseUnsupported)
	require.False(t, swapped)
}
