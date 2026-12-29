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

//go:build !integration

package embedded_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// loginTenant is the tenant whose accounts the login tests use.
const loginTenant = "tenant-a"

// forEachLoginNode runs test against a real node with authentication on, once
// standalone and once as a cluster of one member, so a property of the login
// path is shown over both stores. No listener is bound: a test drives the node
// in process.
func forEachLoginNode(t *testing.T, test func(t *testing.T, n *node.Node)) {
	t.Helper()
	for name, start := range map[string]func(*testing.T) *node.Node{
		"standalone": startStandaloneLoginNode,
		"raft":       startRaftLoginNode,
	} {
		t.Run(name, func(t *testing.T) { test(t, start(t)) })
	}
}

func startStandaloneLoginNode(t *testing.T) *node.Node {
	t.Helper()
	cfg := loginNodeConfig(t, database.BackendMemory)
	cfg.Storage.Backend = string(database.BackendMemory)

	n, err := node.NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, n.Close()) })
	return n
}

func startRaftLoginNode(t *testing.T) *node.Node {
	t.Helper()
	cfg := loginNodeConfig(t, database.BackendPebble)
	// The host config requires an address; a cluster of one member binds none.
	cfg.Raft.RaftAddress = "127.0.0.1:63921"
	cfg.Raft.ReplicaID = 1
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Storage.VolumePools = []qrdbconfig.VolumePoolConfig{{Name: "default", Path: t.TempDir()}}

	n, err := node.NewClusteredNode(context.Background(), cfg,
		map[uint64]string{cfg.Raft.ReplicaID: cfg.Raft.RaftAddress}, nil, node.WithNoSyncWrites())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, n.Close()) })
	return n
}

// loginNodeConfig is the default configuration, which has authentication on,
// with one database on backend and every listener off.
func loginNodeConfig(t *testing.T, backend database.BackendType) *qrdbconfig.Config {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(backend)}}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	return cfg
}

// createLoginAccount creates an account of loginTenant and returns its id with
// the context its factors are written under.
func createLoginAccount(t *testing.T, n *node.Node, username string) (context.Context, uint64) {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), loginTenant)
	u, err := n.Services().User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true,
		Username:             username,
		TenantID:             loginTenant,
	})
	require.NoError(t, err)
	require.NotZero(t, u.ID)
	return ctx, u.ID
}
