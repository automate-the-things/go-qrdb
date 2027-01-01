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

package rest

import (
	"encoding/json"
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
)

// setTenantPlacementPolicyRequest is the JSON payload of
// PUT /v1/tenants/{id}/placement-policy: the signed policy, the JSON of
// placementpolicy.Policy, base64 in the body.
type setTenantPlacementPolicyRequest struct {
	Policy []byte `json:"policy"`
}

// tenantPlacementPolicyResponse is the answer of both placement-policy
// routes: the tenant's current signed policy, or found false.
type tenantPlacementPolicyResponse struct {
	TenantID string `json:"tenant_id"`
	Found    bool   `json:"found"`
	Policy   []byte `json:"policy,omitempty"`
}

// handleSetTenantPlacementPolicy handles PUT /v1/tenants/{id}/placement-policy
// -- records the tenant's signed placement policy (tenants:update on the
// target). The policy must name the tenant of the path.
func (s *Server) handleSetTenantPlacementPolicy(w http.ResponseWriter, r *http.Request, id string) {
	if s.placementPolicies == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "placement policy"})
		return
	}
	var req setTenantPlacementPolicyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	if len(req.Policy) == 0 {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "policy"})
		return
	}
	p, err := placementpolicy.Parse(req.Policy)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	if p.Tenant != id {
		err := &placementpolicy.TenantMismatchError{Tenant: id, Policy: p.Tenant}
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	ctx := r.Context()
	if !s.authorizeTenantTarget(ctx, w, id, permission.TenantsUpdate) {
		return
	}
	stored, err := s.placementPolicies.Set(ctx, p)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writePlacementPolicy(w, id, stored, true)
}

// handleGetTenantPlacementPolicy handles GET /v1/tenants/{id}/placement-policy
// -- the tenant's current signed placement policy (tenants:read on the
// target).
func (s *Server) handleGetTenantPlacementPolicy(w http.ResponseWriter, r *http.Request, id string) {
	if s.placementPolicies == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "placement policy"})
		return
	}
	ctx := r.Context()
	if !s.authorizeTenantTarget(ctx, w, id, permission.TenantsRead) {
		return
	}
	p, found, err := s.placementPolicies.Get(ctx, id)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writePlacementPolicy(w, id, p, found)
}

// writePlacementPolicy renders p as its signer sent it, or found false.
func writePlacementPolicy(w http.ResponseWriter, id string, p placementpolicy.Policy, found bool) {
	resp := tenantPlacementPolicyResponse{TenantID: id}
	if found {
		raw, err := p.Marshal()
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		resp.Found, resp.Policy = true, raw
	}
	writeJSON(w, resp)
}
