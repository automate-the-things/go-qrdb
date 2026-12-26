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

package unix

import (
	"context"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// SetTenantPlacementPolicy records req's signed placement policy
// (SetTenantPlacementPolicy).
func (t *Transport) SetTenantPlacementPolicy(ctx context.Context, req *transport.SetTenantPlacementPolicyRequest) (*transport.TenantPlacementPolicy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := req.Validate(); err != nil {
		return nil, &transport.RequestError{Method: "SetTenantPlacementPolicy", Err: err}
	}
	resp, err := t.client.SetTenantPlacementPolicy(ctx, &pb.SetTenantPlacementPolicyRequest{Policy: req.Policy})
	if err != nil {
		return nil, mapGRPCError("SetTenantPlacementPolicy", err)
	}
	return &transport.TenantPlacementPolicy{TenantID: req.TenantID, Found: resp.GetFound(), Policy: resp.GetPolicy()}, nil
}

// GetTenantPlacementPolicy reads tenantID's current signed placement policy
// (GetTenantPlacementPolicy).
func (t *Transport) GetTenantPlacementPolicy(ctx context.Context, tenantID string) (*transport.TenantPlacementPolicy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.GetTenantPlacementPolicy(ctx, &pb.GetTenantPlacementPolicyRequest{TenantId: tenantID})
	if err != nil {
		return nil, mapGRPCError("GetTenantPlacementPolicy", err)
	}
	return &transport.TenantPlacementPolicy{TenantID: tenantID, Found: resp.GetFound(), Policy: resp.GetPolicy()}, nil
}
