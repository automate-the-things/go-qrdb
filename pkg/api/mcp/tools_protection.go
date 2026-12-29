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
	"encoding/json"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
)

const (
	tenantProtectionReportTool     = "qrdb_tenant_protection_report"
	volumePoolProtectionReportTool = "qrdb_volume_pool_protection_report"
)

// tenantProtectionTools returns the MCP tool registration of a tenant's
// protection report. It is gated as qrdb_tenant_barrier_status is: a sealed
// barrier is one of the states it reports, so its handler runs authorize.
func tenantProtectionTools(r *protection.Reporter, authorize tenantScopeAuthorizer) []serverTool {
	return []serverTool{{
		Tool: mcp.NewTool(tenantProtectionReportTool,
			mcp.WithDescription("Report how a tenant's store is protected on the answering node: its barrier's strategy, key reference and custody, its Raft log and its credential store. A value the node does not know is left out."),
			mcp.WithString("tenant_id", mcp.Required(), mcp.Description("The tenant whose store is reported.")),
		),
		Perm:    permission.IdentityGated,
		Handler: handleTenantProtectionReport(r, authorize),
	}}
}

// volumePoolProtectionTools returns the MCP tool registration of a volume
// pool's protection report, for a node with volume pools.
func volumePoolProtectionTools(r *protection.Reporter) []serverTool {
	return []serverTool{{
		Tool: mcp.NewTool(volumePoolProtectionReportTool,
			mcp.WithDescription("Report how a volume pool's volumes are protected on the answering node: whether they are encrypted, the cipher, and the key that opens them. A value the node does not know is left out."),
			mcp.WithString("pool", mcp.Required(), mcp.Description("The pool name.")),
		),
		Perm:    permission.VolumePoolRead,
		Handler: handleVolumePoolProtectionReport(r),
	}}
}

func handleTenantProtectionReport(r *protection.Reporter, authorize tenantScopeAuthorizer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		tenantID := mcp.ParseString(req, "tenant_id", "")
		if tenantID == "" {
			return mcp.NewToolResultError("tenant_id is required"), nil
		}
		if err := authorize(ctx, tenantID, permission.TenantBarrierStatus); err != nil {
			return authzToolError(err), nil
		}
		report, err := r.TenantStore(ctx, tenantID)
		if err != nil {
			return nil, &ToolError{Tool: tenantProtectionReportTool, Err: err}
		}
		return protectionReportResult(tenantProtectionReportTool, report)
	}
}

func handleVolumePoolProtectionReport(r *protection.Reporter) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		pool := mcp.ParseString(req, "pool", "")
		if pool == "" {
			return mcp.NewToolResultError("pool is required"), nil
		}
		report, err := r.VolumePool(ctx, pool)
		if err != nil {
			return nil, &ToolError{Tool: volumePoolProtectionReportTool, Err: err}
		}
		return protectionReportResult(volumePoolProtectionReportTool, report)
	}
}

func protectionReportResult(tool string, report *protection.Report) (*mcp.CallToolResult, error) {
	data, err := json.Marshal(report)
	if err != nil {
		return nil, &ToolError{Tool: tool, Err: err}
	}
	return mcp.NewToolResultText(string(data)), nil
}
