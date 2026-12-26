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

package sdk_test

import (
	"context"
	"io"
	"log/slog"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// An embedder composes a tenant service with the tenant-undo feature from
// sdk/go names alone, over the barrier registry of an embedded node: a
// created tenant is undone, and its ID is created again once the one serving
// node on the roster has acknowledged the cleanup.
func TestTenantUndo_ComposedFromSDKNames(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := sdk.DefaultDaemonConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = "memory"
	cfg.Databases = []sdk.DaemonDatabaseConfig{{Name: "default", Backend: "memory"}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Storage.VolumePools = []sdk.DaemonVolumePoolConfig{{Name: "default", Path: t.TempDir()}}
	n, err := node.NewStandaloneNode(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })

	const nodeID = "node-a"
	var roster sdk.TenantUndoCleanupRoster = func(context.Context) ([]string, error) {
		return []string{nodeID}, nil
	}
	svc, err := sdk.NewServiceTenantService(sdk.NewMemoryBackend(), n.BarrierRegistry(), logger,
		sdk.WithTenantNodeID(nodeID),
		sdk.WithTenantUndoGate(func() error { return nil }),
		sdk.WithTenantUndoCleanupRoster(roster),
	)
	if err != nil {
		t.Fatalf("NewServiceTenantService: %v", err)
	}

	// The test is not about the first admin: a binder that binds no
	// principal satisfies CreateTenant's first-admin requirement.
	noFirstAdmin := sdk.WithFirstAdmin(sdk.FirstAdminBinderFunc(func(context.Context, *sdk.ServiceTenantInfo) error { return nil }))
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", sdk.TenantIsolationPrefix, noFirstAdmin); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := svc.UndoCreateTenant(ctx, "acme"); err != nil {
		t.Fatalf("UndoCreateTenant: %v", err)
	}
	info, err := svc.CreateTenant(ctx, "acme", "Acme Again", sdk.TenantIsolationPrefix, noFirstAdmin)
	if err != nil {
		t.Fatalf("CreateTenant after undo: %v", err)
	}
	if info.Name != "Acme Again" {
		t.Fatalf("recreated tenant name = %q, want %q", info.Name, "Acme Again")
	}
}
