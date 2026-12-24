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

package database

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestDropFencedHook_RunsBetweenFenceAndReclaim pins that, over a shared
// store, the drop-fenced hook sees the database fenced and not yet reclaimed.
func TestDropFencedHook_RunsBetweenFenceAndReclaim(t *testing.T) {
	mgr, spy := newReclaimManager(t, "reports")
	var names []string
	mgr.SetDropFencedHook(func(_ context.Context, _ string, name string) {
		spy.mu.Lock()
		defer spy.mu.Unlock()
		spy.events = append(spy.events, "fenced-hook")
		names = append(names, name)
	})
	spy.mu.Lock()
	spy.events = nil // drop only what Create recorded
	spy.mu.Unlock()

	require.NoError(t, mgr.Drop(context.Background(), "reports"))

	spy.mu.Lock()
	defer spy.mu.Unlock()
	require.Equal(t, []string{"fence", "fenced-hook", "reclaim"}, spy.events)
	require.Equal(t, []string{"reports"}, names)
}

// TestDropFencedHook_RunsWithoutSharedStore pins that a drop with no
// keyspace reclaimer still calls the hook once.
func TestDropFencedHook_RunsWithoutSharedStore(t *testing.T) {
	mgr := newCatalogManager(nil, t.TempDir())
	_, err := mgr.Create(DatabaseConfig{Name: "reports", Backend: BackendMemory})
	require.NoError(t, err)
	var names []string
	mgr.SetDropFencedHook(func(_ context.Context, _ string, name string) {
		names = append(names, name)
	})

	require.NoError(t, mgr.Drop(context.Background(), "reports"))
	require.Equal(t, []string{"reports"}, names)
}

// TestDropFencedHook_NilRemoves pins that installing nil removes the hook.
func TestDropFencedHook_NilRemoves(t *testing.T) {
	mgr, spy := newReclaimManager(t, "reports")
	called := false
	mgr.SetDropFencedHook(func(context.Context, string, string) { called = true })
	mgr.SetDropFencedHook(nil)

	require.NoError(t, mgr.Drop(context.Background(), "reports"))
	require.False(t, called)
	spy.mu.Lock()
	defer spy.mu.Unlock()
	require.Contains(t, spy.events, "reclaim")
}
