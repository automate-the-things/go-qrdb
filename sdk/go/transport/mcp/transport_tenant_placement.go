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
	"errors"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// mcpTenantPlacementPolicy mirrors the JSON both placement-policy tools
// answer with: the policy is the JSON object itself.
type mcpTenantPlacementPolicy struct {
	TenantID string          `json:"tenant_id"`
	Found    bool            `json:"found"`
	Policy   json.RawMessage `json:"policy,omitempty"`
}

// SetTenantPlacementPolicy records req's signed placement policy
// (qrdb_tenant_set_placement_policy).
func (t *Transport) SetTenantPlacementPolicy(ctx context.Context, req *transport.SetTenantPlacementPolicyRequest) (*transport.TenantPlacementPolicy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := req.Validate(); err != nil {
		return nil, &transport.RequestError{Method: "SetTenantPlacementPolicy", Err: err}
	}
	return t.callPlacementPolicy(ctx, "SetTenantPlacementPolicy", "qrdb_tenant_set_placement_policy", req.TenantID, map[string]any{"policy": string(req.Policy)})
}

// GetTenantPlacementPolicy reads tenantID's current signed placement policy
// (qrdb_tenant_get_placement_policy).
func (t *Transport) GetTenantPlacementPolicy(ctx context.Context, tenantID string) (*transport.TenantPlacementPolicy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.callPlacementPolicy(ctx, "GetTenantPlacementPolicy", "qrdb_tenant_get_placement_policy", tenantID, map[string]any{"id": tenantID})
}

func (t *Transport) callPlacementPolicy(ctx context.Context, method, tool, tenantID string, args map[string]any) (*transport.TenantPlacementPolicy, error) {
	text, err := t.callTool(ctx, tool, args)
	if err != nil {
		// A *transport.RequestError from callTool carries the status, the
		// typed refusal and the retry delay; a second wrapper would hide
		// them from errors.As.
		if reqErr := (*transport.RequestError)(nil); errors.As(err, &reqErr) {
			return nil, err
		}
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	var out mcpTenantPlacementPolicy
	if jsonErr := json.Unmarshal([]byte(text), &out); jsonErr != nil {
		return nil, &transport.RequestError{Method: method, Err: &jsonDecodeError{Err: jsonErr}}
	}
	res := &transport.TenantPlacementPolicy{TenantID: tenantID, Found: out.Found}
	if out.Found {
		res.Policy = []byte(out.Policy)
	}
	return res, nil
}
