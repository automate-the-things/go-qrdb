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

package grpc

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/policywire"
)

// policyUnconfigured is the status for a server built without a policy
// service, rendered through the classifier like every other service error.
func policyUnconfigured() error {
	return mapServiceError(&ServiceNotConfiguredError{Service: "abac policy"})
}

// policyFromRequest converts a request's policy, refusing one whose wire
// form does not convert as an invalid policy.
func policyFromRequest(req *pb.ABACPolicy) (*abac.Policy, error) {
	p, err := policywire.FromProto(req)
	if err != nil {
		return nil, &service.PolicyInvalidError{Name: req.GetMetadata().GetName(), Reason: "decode", Err: err}
	}
	if p == nil {
		return nil, service.ErrNilRequest
	}
	return p, nil
}

// policyResponse converts a stored policy to its gRPC form.
func policyResponse(p *abac.Policy, err error) (*pb.ABACPolicy, error) {
	if err != nil {
		return nil, mapServiceError(err)
	}
	out, err := policywire.ToProto(p)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return out, nil
}

// CreateABACPolicy validates, compiles and stores a new policy.
func (s *qrdbServiceServer) CreateABACPolicy(ctx context.Context, req *pb.ABACPolicy) (*pb.ABACPolicy, error) {
	if s.policySvc == nil {
		return nil, policyUnconfigured()
	}
	p, err := policyFromRequest(req)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return policyResponse(s.policySvc.CreatePolicy(ctx, p))
}

// GetABACPolicy returns one stored policy document.
func (s *qrdbServiceServer) GetABACPolicy(ctx context.Context, req *pb.ABACPolicyRequest) (*pb.ABACPolicy, error) {
	if s.policySvc == nil {
		return nil, policyUnconfigured()
	}
	return policyResponse(s.policySvc.GetPolicy(ctx, req.GetTenantId(), req.GetName()))
}

// ListABACPolicies returns one page of the tenant's policies, sorted by
// name, with the token of the next page and the total.
func (s *qrdbServiceServer) ListABACPolicies(ctx context.Context, req *pb.ABACPolicyListRequest) (*pb.ABACPolicyListResponse, error) {
	if s.policySvc == nil {
		return nil, policyUnconfigured()
	}
	page, err := s.policySvc.ListPolicies(ctx, req.GetTenantId(), req.GetPageToken(), int(req.GetPageSize()))
	if err != nil {
		return nil, mapServiceError(err)
	}
	out, err := policywire.ListToProto(page.Policies, page.NextPageToken, page.Total)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return out, nil
}

// UpdateABACPolicy replaces an existing policy's document.
func (s *qrdbServiceServer) UpdateABACPolicy(ctx context.Context, req *pb.ABACPolicy) (*pb.ABACPolicy, error) {
	if s.policySvc == nil {
		return nil, policyUnconfigured()
	}
	p, err := policyFromRequest(req)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return policyResponse(s.policySvc.UpdatePolicy(ctx, p))
}

// DeleteABACPolicy removes one policy.
func (s *qrdbServiceServer) DeleteABACPolicy(ctx context.Context, req *pb.ABACPolicyRequest) (*emptypb.Empty, error) {
	if s.policySvc == nil {
		return nil, policyUnconfigured()
	}
	if err := s.policySvc.DeletePolicy(ctx, req.GetTenantId(), req.GetName()); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}
