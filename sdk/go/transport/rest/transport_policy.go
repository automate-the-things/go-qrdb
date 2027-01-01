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
	"context"
	"net/url"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/policycap"
)

// Compile-time interface assertion.
var _ transport.ABACPolicyClient = (*Transport)(nil)

// policyBasePath is the collection the /v1/abac/policies routes serve.
const policyBasePath = "/v1/abac/policies"

// CreateABACPolicy implements transport.ABACPolicyClient via
// POST /v1/abac/policies.
func (t *Transport) CreateABACPolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error) {
	if err := t.policyReady("CreateABACPolicy", policy == nil); err != nil {
		return nil, err
	}
	var stored abac.Policy
	if err := t.postJSONDecode(ctx, "CreateABACPolicy", policyBasePath, policy, &stored); err != nil {
		return nil, err
	}
	return &stored, nil
}

// GetABACPolicy implements transport.ABACPolicyClient via
// GET /v1/abac/policies/{name}.
func (t *Transport) GetABACPolicy(ctx context.Context, req *transport.ABACPolicyRequest) (*abac.Policy, error) {
	if err := t.policyReady("GetABACPolicy", req == nil); err != nil {
		return nil, err
	}
	var p abac.Policy
	if err := t.getJSONDecode(ctx, "GetABACPolicy", policyPath(req.Name, req.TenantID), &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// ListABACPolicies implements transport.ABACPolicyClient via
// GET /v1/abac/policies?tenant_id=&page_size=&page_token=.
func (t *Transport) ListABACPolicies(ctx context.Context, req *transport.ABACPolicyListRequest) (*transport.ABACPolicyListResponse, error) {
	if err := t.policyReady("ListABACPolicies", req == nil); err != nil {
		return nil, err
	}
	query := url.Values{}
	if req.TenantID != "" {
		query.Set("tenant_id", req.TenantID)
	}
	if req.PageSize != 0 {
		query.Set("page_size", strconv.FormatInt(int64(req.PageSize), 10))
	}
	if req.PageToken != "" {
		query.Set("page_token", req.PageToken)
	}
	path := policyBasePath
	if len(query) != 0 {
		path += "?" + query.Encode()
	}
	var resp transport.ABACPolicyListResponse
	if err := t.getJSONDecode(ctx, "ListABACPolicies", path, &resp); err != nil {
		return nil, err
	}
	if resp.Policies == nil {
		resp.Policies = []*abac.Policy{}
	}
	if err := policycap.PageServed(&resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// UpdateABACPolicy implements transport.ABACPolicyClient via
// PUT /v1/abac/policies/{name}, the name taken from metadata.name.
func (t *Transport) UpdateABACPolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error) {
	if err := t.policyReady("UpdateABACPolicy", policy == nil); err != nil {
		return nil, err
	}
	var stored abac.Policy
	if err := t.putJSONDecode(ctx, "UpdateABACPolicy", policyPath(policy.Metadata.Name, ""), policy, &stored); err != nil {
		return nil, err
	}
	return &stored, nil
}

// DeleteABACPolicy implements transport.ABACPolicyClient via
// DELETE /v1/abac/policies/{name}.
func (t *Transport) DeleteABACPolicy(ctx context.Context, req *transport.ABACPolicyRequest) error {
	if err := t.policyReady("DeleteABACPolicy", req == nil); err != nil {
		return err
	}
	return t.deleteNoContent(ctx, "DeleteABACPolicy", policyPath(req.Name, req.TenantID))
}

// policyReady refuses a call on a closed transport, then a nil request.
func (t *Transport) policyReady(method string, nilRequest bool) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if nilRequest {
		return &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	return nil
}

// policyPath is the route of one named policy, with the tenant_id query
// parameter when a tenant is named.
func policyPath(name, tenantID string) string {
	path := policyBasePath + "/" + url.PathEscape(name)
	if tenantID != "" {
		path += "?tenant_id=" + url.QueryEscape(tenantID)
	}
	return path
}
