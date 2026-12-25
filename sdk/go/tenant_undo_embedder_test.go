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
