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

package node_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// An embedder that imports nothing of pkg/ tells the refusal of a
// barrier-isolated tenant on a node without a usable volume pool from an
// internal fault. sdk.ErrPoolNotConfigured matches the create on a node with
// no pool configured, on one whose configured pools did not open and on one
// whose open pools no longer resolve, and the change of a tenant to barrier
// on that last node; there the refusal is a *sdk.PoolsUnresolvedError, which
// names the pools.
func TestBarrierTenant_NoVolumePoolMatchedBySDKNames(t *testing.T) {
	ctx := context.Background()

	t.Run("create, no pool configured", func(t *testing.T) {
		n := bootPoolNode(t, nil)
		_, err := n.Services().Tenant.CreateTenant(ctx, "acme", "Acme", sdk.TenantIsolationBarrier, noFirstAdmin())
		require.ErrorIs(t, err, sdk.ErrPoolNotConfigured)
	})

	t.Run("create, configured pool does not resolve", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "missing")
		n := bootPoolNode(t, []sdk.DaemonVolumePoolConfig{{Name: "default", Path: missing}})
		_, err := n.Services().Tenant.CreateTenant(ctx, "acme", "Acme", sdk.TenantIsolationBarrier, noFirstAdmin())
		require.ErrorIs(t, err, sdk.ErrPoolNotConfigured)
	})

	t.Run("create, open pool no longer resolves", func(t *testing.T) {
		poolDir := filepath.Join(t.TempDir(), "pool")
		require.NoError(t, os.Mkdir(poolDir, 0o700))
		n := bootPoolNode(t, []sdk.DaemonVolumePoolConfig{{Name: "default", Path: poolDir}})
		require.NoError(t, os.Rename(poolDir, poolDir+"-gone"))

		_, err := n.Services().Tenant.CreateTenant(ctx, "acme", "Acme", sdk.TenantIsolationBarrier, noFirstAdmin())
		require.ErrorIs(t, err, sdk.ErrPoolNotConfigured)
		var unresolved *sdk.PoolsUnresolvedError
		require.ErrorAs(t, err, &unresolved)
		require.Equal(t, []string{"default"}, unresolved.Pools)
	})

	t.Run("change to barrier, open pool no longer resolves", func(t *testing.T) {
		poolDir := filepath.Join(t.TempDir(), "pool")
		require.NoError(t, os.Mkdir(poolDir, 0o700))
		n := bootPoolNode(t, []sdk.DaemonVolumePoolConfig{{Name: "default", Path: poolDir}})
		_, err := n.Services().Tenant.CreateTenant(ctx, "acme", "Acme", sdk.TenantIsolationPrefix, noFirstAdmin())
		require.NoError(t, err)
		require.NoError(t, os.Rename(poolDir, poolDir+"-gone"))

		_, err = n.Services().Tenant.UpdateTenant(ctx, "acme", sdk.TenantPatch{IsolationType: sdk.TenantIsolationBarrier})
		require.ErrorIs(t, err, sdk.ErrPoolNotConfigured)
		var unresolved *sdk.PoolsUnresolvedError
		require.ErrorAs(t, err, &unresolved)
		require.Equal(t, []string{"default"}, unresolved.Pools)
	})
}

// bootPoolNode boots an embedded standalone node with the seal on, the given
// volume pools and no listener.
func bootPoolNode(t *testing.T, pools []sdk.DaemonVolumePoolConfig) *node.Node {
	t.Helper()
	cfg := sdk.DefaultDaemonConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = "memory"
	cfg.Databases = []sdk.DaemonDatabaseConfig{{Name: "default", Backend: "memory"}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Storage.VolumePools = pools
	n, err := node.NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// noFirstAdmin satisfies CreateTenant's first-admin requirement with a binder
// that binds no principal: these tests are not about the first admin.
func noFirstAdmin() sdk.CreateTenantOption {
	return sdk.WithFirstAdmin(sdk.FirstAdminBinderFunc(func(context.Context, *sdk.ServiceTenantInfo) error { return nil }))
}
