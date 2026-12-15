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
