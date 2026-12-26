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

package quic

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/policywire"
)

// Compile-time interface assertion.
var _ transport.ABACPolicyClient = (*Transport)(nil)

// ABACPolicyClient implementation: the abacpolicy.* QUIC methods, framed with
// the gRPC protobuf messages. The server handlers live in
// pkg/api/quic/handlers_policy.go.

// CreateABACPolicy stores a new policy and returns the stored document.
func (t *Transport) CreateABACPolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error) {
	return t.policyDocument(ctx, "CreateABACPolicy", "abacpolicy.Create", policy)
}

// GetABACPolicy returns one stored policy.
func (t *Transport) GetABACPolicy(ctx context.Context, req *transport.ABACPolicyRequest) (*abac.Policy, error) {
	if req == nil {
		return nil, policywire.NilRequest("GetABACPolicy")
	}
	var resp pb.ABACPolicy
	if err := t.protoCall(ctx, "abacpolicy.Get", policywire.Request(req), &resp); err != nil {
		return nil, err
	}
	return policywire.Decode("GetABACPolicy", &resp)
}

// ListABACPolicies returns one page of the tenant's policies.
func (t *Transport) ListABACPolicies(ctx context.Context, req *transport.ABACPolicyListRequest) (*transport.ABACPolicyListResponse, error) {
	if req == nil {
		return nil, policywire.NilRequest("ListABACPolicies")
	}
	var resp pb.ABACPolicyListResponse
	if err := t.protoCall(ctx, "abacpolicy.List", policywire.ListRequest(req), &resp); err != nil {
		return nil, err
	}
	return policywire.DecodeList("ListABACPolicies", &resp)
}

// UpdateABACPolicy replaces an existing policy's document.
func (t *Transport) UpdateABACPolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error) {
	return t.policyDocument(ctx, "UpdateABACPolicy", "abacpolicy.Update", policy)
}

// DeleteABACPolicy removes one policy.
func (t *Transport) DeleteABACPolicy(ctx context.Context, req *transport.ABACPolicyRequest) error {
	if req == nil {
		return policywire.NilRequest("DeleteABACPolicy")
	}
	return t.protoCall(ctx, "abacpolicy.Delete", policywire.Request(req), &emptypb.Empty{})
}

// policyDocument issues a create or update: both take and return a whole
// policy document.
func (t *Transport) policyDocument(ctx context.Context, method, quicMethod string, policy *abac.Policy) (*abac.Policy, error) {
	if policy == nil {
		return nil, policywire.NilRequest(method)
	}
	in, err := policywire.Encode(method, policy)
	if err != nil {
		return nil, err
	}
	var resp pb.ABACPolicy
	if err := t.protoCall(ctx, quicMethod, in, &resp); err != nil {
		return nil, err
	}
	return policywire.Decode(method, &resp)
}
