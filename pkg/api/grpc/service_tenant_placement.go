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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
)

// SetTenantPlacementPolicy records the signed placement policy the request
// carries for the tenant it names, authorized as a tenant update of that
// tenant. The policy's signature, epoch and named set are checked before
// anything is written; each refusal is a typed one.
func (s *qrdbServiceServer) SetTenantPlacementPolicy(ctx context.Context, req *pb.SetTenantPlacementPolicyRequest) (*pb.TenantPlacementPolicyResponse, error) {
	if s.placementPolicies == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "placement policy"})
	}
	p, err := placementpolicy.Parse(req.GetPolicy())
	if err != nil {
		return nil, mapServiceError(err)
	}
	if err := s.authorizeTenantTarget(ctx, p.Tenant, permission.TenantsUpdate); err != nil {
		return nil, err
	}
	stored, err := s.placementPolicies.Set(ctx, p)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return placementPolicyResponse(stored, true)
}

// GetTenantPlacementPolicy returns the tenant's current placement policy, or
// found false when it has none, authorized as a read of that tenant.
func (s *qrdbServiceServer) GetTenantPlacementPolicy(ctx context.Context, req *pb.GetTenantPlacementPolicyRequest) (*pb.TenantPlacementPolicyResponse, error) {
	if s.placementPolicies == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "placement policy"})
	}
	if req.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id is required")
	}
	if err := s.authorizeTenantTarget(ctx, req.GetTenantId(), permission.TenantsRead); err != nil {
		return nil, err
	}
	p, found, err := s.placementPolicies.Get(ctx, req.GetTenantId())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return placementPolicyResponse(p, found)
}

// placementPolicyResponse renders p, the record stored, or found false.
func placementPolicyResponse(p placementpolicy.Policy, found bool) (*pb.TenantPlacementPolicyResponse, error) {
	if !found {
		return &pb.TenantPlacementPolicyResponse{}, nil
	}
	raw, err := p.Marshal()
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.TenantPlacementPolicyResponse{Found: true, Policy: raw}, nil
}
