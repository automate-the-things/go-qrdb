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
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/roleconv"
)

// ReconcileBuiltInRoles converges the tenant's stored built-in roles onto the
// server build's definitions.
func (t *Transport) ReconcileBuiltInRoles(ctx context.Context, req *transport.ReconcileRolesRequest) (*transport.ReconcileRolesResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	tenantID := ""
	if req != nil {
		tenantID = req.TenantID
	}

	resp, err := t.client.ReconcileBuiltInRoles(ctx, &pb.ReconcileBuiltInRolesRequest{TenantId: tenantID})
	if err != nil {
		return nil, mapGRPCError("ReconcileBuiltInRoles", err)
	}

	return roleconv.ReconcileFromProto(resp), nil
}

// ReconcileBuiltInRolesAllTenants converges the stored built-in roles of every
// tenant on the server onto the server build's definitions. The caller must be
// a platform operator holding roles:reconcile_all.
func (t *Transport) ReconcileBuiltInRolesAllTenants(ctx context.Context) (*transport.ReconcileAllTenantsRolesResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.ReconcileBuiltInRolesAllTenants(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, mapGRPCError("ReconcileBuiltInRolesAllTenants", err)
	}

	return roleconv.AllTenantsFromProto(resp), nil
}
