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
