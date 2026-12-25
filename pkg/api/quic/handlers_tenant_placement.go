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

package quic

import (
	"context"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
)

// handleTenantSetPlacementPolicy handles tenant.SetPlacementPolicy: records
// the signed placement policy for the tenant it names (tenants:update on that
// tenant). The signature, epoch and named set are checked before anything is
// written.
func (s *Server) handleTenantSetPlacementPolicy(ctx context.Context, payload []byte) ([]byte, error) {
	if s.placementPolicies == nil {
		return nil, &ServiceNotConfiguredError{Service: "placement policy"}
	}
	var req pb.SetTenantPlacementPolicyRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	p, err := placementpolicy.Parse(req.GetPolicy())
	if err != nil {
		return nil, err
	}
	if err := s.authorizeTenantTarget(ctx, p.Tenant, permission.TenantsUpdate); err != nil {
		return nil, err
	}
	stored, err := s.placementPolicies.Set(ctx, p)
	if err != nil {
		return nil, err
	}
	return marshalPlacementPolicy(stored, true)
}

// handleTenantGetPlacementPolicy handles tenant.GetPlacementPolicy: the
// tenant's current signed placement policy, or found false (tenants:read on
// the tenant).
func (s *Server) handleTenantGetPlacementPolicy(ctx context.Context, payload []byte) ([]byte, error) {
	if s.placementPolicies == nil {
		return nil, &ServiceNotConfiguredError{Service: "placement policy"}
	}
	var req pb.GetTenantPlacementPolicyRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	if err := s.authorizeTenantTarget(ctx, req.GetTenantId(), permission.TenantsRead); err != nil {
		return nil, err
	}
	p, found, err := s.placementPolicies.Get(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	return marshalPlacementPolicy(p, found)
}

// marshalPlacementPolicy renders p as its signer sent it, or found false.
func marshalPlacementPolicy(p placementpolicy.Policy, found bool) ([]byte, error) {
	out := &pb.TenantPlacementPolicyResponse{}
	if found {
		raw, err := p.Marshal()
		if err != nil {
			return nil, err
		}
		out.Found, out.Policy = true, raw
	}
	resp, err := proto.Marshal(out)
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}
