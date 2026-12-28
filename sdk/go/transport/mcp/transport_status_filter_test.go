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

package mcp

import (
	"context"
	"errors"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTransport_ListTenants_OlderServerIgnoresStatus is the rolling-upgrade
// case. The double is a base-version server: its qrdb_tenant_list tool
// predates the status argument, drops it and answers every tenant. A
// filtered list must fail with *CapabilityUnsupportedError and no tenants;
// an unfiltered list still succeeds.
func TestTransport_ListTenants_OlderServerIgnoresStatus(t *testing.T) {
	srv := mcpserver.NewMCPServer("older-tenant-list", "0")
	srv.AddTool(mcp.NewTool("qrdb_tenant_list"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText(`[{"id":"t-active","name":"a","status":"active"},` +
			`{"id":"t-suspended","name":"s","status":"suspended"}]`), nil
	})
	tr, err := NewInProcess(srv)
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = tr.Close() }()

	resp, err := tr.ListTenants(context.Background(), &transport.ListTenantsRequest{Status: transport.TenantStatusSuspended})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || resp != nil {
		t.Fatalf("ListTenants(status=suspended) on an older server = %+v, %v; want nil, CapabilityUnsupportedError", resp, err)
	}

	resp, err = tr.ListTenants(context.Background(), nil)
	if err != nil || len(resp.Tenants) != 2 {
		t.Fatalf("unfiltered ListTenants on an older server = %+v, %v; want 2 tenants", resp, err)
	}
}
