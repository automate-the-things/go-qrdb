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

	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
)

const (
	toolNameTenantSetPlacementPolicy = "qrdb_tenant_set_placement_policy"
	toolNameTenantGetPlacementPolicy = "qrdb_tenant_get_placement_policy"
)

// placementPolicyTools returns the tools that set and read a tenant's signed
// placement policy.
func placementPolicyTools(svc placementpolicy.Servicer, mw *authmw.AuthMiddleware) []serverTool {
	return []serverTool{
		{Tool: toolTenantSetPlacementPolicy(), Perm: permission.TenantsUpdate, Handler: handleTenantSetPlacementPolicy(svc, mw)},
		{Tool: toolTenantGetPlacementPolicy(), Perm: permission.TenantsRead, Handler: handleTenantGetPlacementPolicy(svc, mw)},
	}
}

// tenantPlacementPolicyResult is the answer of both tools: the tenant's
// current signed policy as its JSON, or found false.
type tenantPlacementPolicyResult struct {
	TenantID string          `json:"tenant_id"`
	Found    bool            `json:"found"`
	Policy   json.RawMessage `json:"policy,omitempty"`
}

// toolTenantSetPlacementPolicy defines the qrdb_tenant_set_placement_policy
// tool schema.
func toolTenantSetPlacementPolicy() mcp.Tool {
	return mcp.NewTool(toolNameTenantSetPlacementPolicy,
		mcp.WithDescription("Record a tenant's signed placement policy: the nodes that may serve it. Epoch 1 is claimed once; a later epoch replaces the current one only when it is the next. The policy must be signed by the tenant's own signer."),
		mcp.WithString("policy",
			mcp.Required(),
			mcp.Description("The signed placement policy, as JSON; its tenant field names the tenant."),
		),
	)
}

// handleTenantSetPlacementPolicy records the policy the call carries
// (tenants:update on the tenant it names).
func handleTenantSetPlacementPolicy(svc placementpolicy.Servicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if svc == nil {
			return nil, &ToolError{Tool: toolNameTenantSetPlacementPolicy, Err: &ServiceNotConfiguredError{Service: "placement policy"}}
		}
		raw := mcp.ParseString(req, "policy", "")
		if raw == "" {
			return mcp.NewToolResultError("policy is required"), nil
		}
		p, err := placementpolicy.Parse([]byte(raw))
		if err != nil {
			return nil, &ToolError{Tool: toolNameTenantSetPlacementPolicy, Err: err}
		}
		if refusal := tenantTargetRefusal(ctx, toolNameTenantSetPlacementPolicy, mw, p.Tenant, permission.TenantsUpdate); refusal != nil {
			return refusal, nil
		}
		stored, err := svc.Set(ctx, p)
		if err != nil {
			return nil, &ToolError{Tool: toolNameTenantSetPlacementPolicy, Err: err}
		}
		return placementPolicyResult(toolNameTenantSetPlacementPolicy, stored.Tenant, stored, true)
	}
}

// toolTenantGetPlacementPolicy defines the qrdb_tenant_get_placement_policy
// tool schema.
func toolTenantGetPlacementPolicy() mcp.Tool {
	return mcp.NewTool(toolNameTenantGetPlacementPolicy,
		mcp.WithDescription("Read a tenant's current signed placement policy; found is false when it has none."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID."),
		),
	)
}

// handleTenantGetPlacementPolicy reads a tenant's policy (tenants:read on
// the tenant).
func handleTenantGetPlacementPolicy(svc placementpolicy.Servicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if svc == nil {
			return nil, &ToolError{Tool: toolNameTenantGetPlacementPolicy, Err: &ServiceNotConfiguredError{Service: "placement policy"}}
		}
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		if refusal := tenantTargetRefusal(ctx, toolNameTenantGetPlacementPolicy, mw, id, permission.TenantsRead); refusal != nil {
			return refusal, nil
		}
		p, found, err := svc.Get(ctx, id)
		if err != nil {
			return nil, &ToolError{Tool: toolNameTenantGetPlacementPolicy, Err: err}
		}
		return placementPolicyResult(toolNameTenantGetPlacementPolicy, id, p, found)
	}
}

// placementPolicyResult renders p as its signer sent it, or found false.
func placementPolicyResult(tool, id string, p placementpolicy.Policy, found bool) (*mcp.CallToolResult, error) {
	out := tenantPlacementPolicyResult{TenantID: id}
	if found {
		raw, err := p.Marshal()
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		out.Found, out.Policy = true, raw
	}
	data, err := json.Marshal(out)
	if err != nil {
		return nil, &ToolError{Tool: tool, Err: err}
	}
	return mcp.NewToolResultText(string(data)), nil
}
