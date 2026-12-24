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

package transport

import "encoding/json"

// SetTenantPlacementPolicyRequest carries a tenant's signed placement policy
// (SetTenantPlacementPolicy).
type SetTenantPlacementPolicyRequest struct {
	// TenantID is the tenant the policy places; it must be the policy's own
	// tenant.
	TenantID string `json:"tenant_id"`
	// Policy is the signed policy, the JSON of the server's placement
	// policy (sdk.PlacementPolicy), as its signer produced it.
	Policy []byte `json:"policy"`
}

// TenantPlacementPolicy is a tenant's current signed placement policy; Found
// is false, and Policy empty, when the tenant has none and keeps the
// cluster's default placement.
type TenantPlacementPolicy struct {
	TenantID string `json:"tenant_id"`
	Found    bool   `json:"found"`
	// Policy is the signed policy as JSON.
	Policy []byte `json:"policy,omitempty"`
}

// PlacementPolicyRequestError is a SetTenantPlacementPolicyRequest the
// client refuses before sending it: Field names what is missing or
// unreadable.
type PlacementPolicyRequestError struct {
	Field string
}

func (e *PlacementPolicyRequestError) Error() string {
	return "placement policy request: " + e.Field + " is missing or unreadable"
}

// Validate refuses a request every transport would refuse alike: no tenant,
// no policy, a policy that is not JSON, or one naming another tenant
// (*PlacementPolicyTenantMismatchError).
func (r *SetTenantPlacementPolicyRequest) Validate() error {
	if r == nil {
		return &NilRequestError{}
	}
	if r.TenantID == "" {
		return &PlacementPolicyRequestError{Field: "tenant_id"}
	}
	if len(r.Policy) == 0 {
		return &PlacementPolicyRequestError{Field: "policy"}
	}
	var named struct {
		Tenant string `json:"tenant"`
	}
	if err := json.Unmarshal(r.Policy, &named); err != nil {
		return &PlacementPolicyRequestError{Field: "policy"}
	}
	if named.Tenant != r.TenantID {
		return &PlacementPolicyTenantMismatchError{Tenant: r.TenantID, Policy: named.Tenant}
	}
	return nil
}
