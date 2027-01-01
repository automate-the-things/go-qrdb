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
	"encoding/json"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// leaseTools returns the MCP tool registrations for lease operations.
func leaseTools(leaseSvc service.LeaseServicer) []serverTool {
	return []serverTool{
		{
			Tool:    toolLeaseGrant(),
			Perm:    permission.LeaseGrant,
			Handler: handleLeaseGrant(leaseSvc),
		},
		{
			Tool:    toolLeaseRevoke(),
			Perm:    permission.LeaseRevoke,
			Handler: handleLeaseRevoke(leaseSvc),
		},
		{
			Tool:    toolLeaseKeepAlive(),
			Perm:    permission.LeaseKeepAlive,
			Handler: handleLeaseKeepAlive(leaseSvc),
		},
		{
			Tool:    toolLeaseTTL(),
			Perm:    permission.LeaseTTL,
			Handler: handleLeaseTTL(leaseSvc),
		},
		{
			Tool:    toolLeaseList(),
			Perm:    permission.LeaseList,
			Handler: handleLeaseList(leaseSvc),
		},
	}
}

// toolLeaseGrant defines the qrdb_lease_grant tool schema.
func toolLeaseGrant() mcp.Tool {
	return mcp.NewTool("qrdb_lease_grant",
		mcp.WithDescription("Create a new lease with the specified TTL in seconds. Keys attached to the lease are automatically deleted when it expires."),
		mcp.WithNumber("ttl",
			mcp.Required(),
			mcp.Description("Time-to-live in seconds for the lease."),
		),
	)
}

// handleLeaseGrant returns a tool handler that delegates to
// leaseSvc.Grant.
func handleLeaseGrant(leaseSvc service.LeaseServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		leaseSvc, rerr := resolveLease(ctx, leaseSvc)
		if rerr != nil {
			return nil, rerr
		}
		ttl := mcp.ParseInt64(req, "ttl", 0)
		if ttl <= 0 {
			return mcp.NewToolResultError("ttl must be greater than 0"), nil
		}

		lease, err := leaseSvc.Grant(ctx, ttl)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_lease_grant", Err: err}
		}

		data, jsonErr := json.Marshal(lease)
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_lease_grant", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolLeaseRevoke defines the qrdb_lease_revoke tool schema.
func toolLeaseRevoke() mcp.Tool {
	return mcp.NewTool("qrdb_lease_revoke",
		mcp.WithDescription("Immediately expire a lease and delete all keys attached to it."),
		mcp.WithNumber("lease_id",
			mcp.Required(),
			mcp.Description("The lease ID to revoke."),
		),
	)
}

// handleLeaseRevoke returns a tool handler that delegates to
// leaseSvc.Revoke.
func handleLeaseRevoke(leaseSvc service.LeaseServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		leaseSvc, rerr := resolveLease(ctx, leaseSvc)
		if rerr != nil {
			return nil, rerr
		}
		leaseID := mcp.ParseInt64(req, "lease_id", 0)
		if leaseID == 0 {
			return mcp.NewToolResultError("lease_id is required"), nil
		}

		if err := leaseSvc.Revoke(ctx, leaseID); err != nil {
			return nil, &ToolError{Tool: "qrdb_lease_revoke", Err: err}
		}

		return mcp.NewToolResultText("ok"), nil
	}
}

// toolLeaseKeepAlive defines the qrdb_lease_keepalive tool schema.
func toolLeaseKeepAlive() mcp.Tool {
	return mcp.NewTool("qrdb_lease_keepalive",
		mcp.WithDescription("Reset the TTL on an existing lease, preventing it from expiring."),
		mcp.WithNumber("lease_id",
			mcp.Required(),
			mcp.Description("The lease ID to keep alive."),
		),
	)
}

// handleLeaseKeepAlive returns a tool handler that delegates to
// leaseSvc.KeepAlive.
func handleLeaseKeepAlive(leaseSvc service.LeaseServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		leaseSvc, rerr := resolveLease(ctx, leaseSvc)
		if rerr != nil {
			return nil, rerr
		}
		leaseID := mcp.ParseInt64(req, "lease_id", 0)
		if leaseID == 0 {
			return mcp.NewToolResultError("lease_id is required"), nil
		}

		lease, err := leaseSvc.KeepAlive(ctx, leaseID)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_lease_keepalive", Err: err}
		}

		data, jsonErr := json.Marshal(lease)
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_lease_keepalive", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolLeaseTTL defines the qrdb_lease_ttl tool schema.
func toolLeaseTTL() mcp.Tool {
	return mcp.NewTool("qrdb_lease_ttl",
		mcp.WithDescription("Return the current state of a lease including its remaining TTL and attached keys."),
		mcp.WithNumber("lease_id",
			mcp.Required(),
			mcp.Description("The lease ID to query."),
		),
	)
}

// handleLeaseTTL returns a tool handler that delegates to
// leaseSvc.TimeToLive.
func handleLeaseTTL(leaseSvc service.LeaseServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		leaseSvc, rerr := resolveLease(ctx, leaseSvc)
		if rerr != nil {
			return nil, rerr
		}
		leaseID := mcp.ParseInt64(req, "lease_id", 0)
		if leaseID == 0 {
			return mcp.NewToolResultError("lease_id is required"), nil
		}

		lease, err := leaseSvc.TimeToLive(ctx, leaseID)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_lease_ttl", Err: err}
		}

		data, jsonErr := json.Marshal(lease)
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_lease_ttl", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolLeaseList defines the qrdb_lease_list tool schema.
func toolLeaseList() mcp.Tool {
	return mcp.NewTool("qrdb_lease_list",
		mcp.WithDescription("Return all active leases."),
	)
}

// handleLeaseList returns a tool handler that delegates to
// leaseSvc.Leases.
func handleLeaseList(leaseSvc service.LeaseServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		leaseSvc, rerr := resolveLease(ctx, leaseSvc)
		if rerr != nil {
			return nil, rerr
		}
		leases, err := leaseSvc.Leases(ctx)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_lease_list", Err: err}
		}

		data, jsonErr := json.Marshal(leases)
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_lease_list", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}
