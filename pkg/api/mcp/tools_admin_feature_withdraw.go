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

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// toolFeatureWithdrawName is the MCP name of the cluster-feature withdrawal
// tool.
const toolFeatureWithdrawName = "qrdb_feature_withdraw"

// toolFeatureWithdraw defines the qrdb_feature_withdraw tool schema.
func toolFeatureWithdraw() mcp.Tool {
	return mcp.NewTool(toolFeatureWithdrawName,
		mcp.WithDescription("Withdraw a cluster feature's activation on this node's system-shard replica, before the activation commits, and return the feature's decision record. A committed activation is refused. System tenant only."),
		mcp.WithString("feature",
			mcp.Required(),
			mcp.Description("The gated cluster feature to withdraw, e.g. \"upgrade-probe\"."),
		),
	)
}

// handleFeatureWithdraw returns a tool handler that delegates to the admin
// service's FeatureWithdrawer capability. A service without it is refused
// with FeatureWithdrawUnsupportedError.
func handleFeatureWithdraw(adminSvc service.AdminServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		name := mcp.ParseString(req, "feature", "")
		if name == "" {
			return mcp.NewToolResultError("feature is required"), nil
		}
		withdrawer, ok := adminSvc.(service.FeatureWithdrawer)
		if !ok {
			return nil, &ToolError{Tool: toolFeatureWithdrawName, Err: &service.FeatureWithdrawUnsupportedError{}}
		}
		withdrawal, err := withdrawer.WithdrawFeature(ctx, feature.Feature(name))
		if err != nil {
			return nil, &ToolError{Tool: toolFeatureWithdrawName, Err: err}
		}
		data, err := json.Marshal(withdrawal)
		if err != nil {
			return nil, &ToolError{Tool: toolFeatureWithdrawName, Err: err}
		}
		return mcp.NewToolResultText(string(data)), nil
	}
}
