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
