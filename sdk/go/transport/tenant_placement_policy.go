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
