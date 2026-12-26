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

// Package roleconv converts built-in role reconciliation reports from the
// protobuf messages to the transport-neutral types. The gRPC and Unix
// transports receive the same protobuf messages, so the mapping lives here
// once; the QUIC transport receives JSON and does not import it, which keeps
// it off a lean standalone embedder's import graph. It is internal: only the
// transport implementations may import it.
package roleconv

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ReconcileFromProto converts one tenant's reconciliation report. A nil
// response converts to nil.
func ReconcileFromProto(resp *pb.ReconcileBuiltInRolesResponse) *transport.ReconcileRolesResponse {
	if resp == nil {
		return nil
	}
	out := &transport.ReconcileRolesResponse{TenantID: resp.GetTenantId()}
	for _, r := range resp.GetRoles() {
		out.Roles = append(out.Roles, transport.RoleReconcileResult{
			RoleID:  r.GetRoleId(),
			Name:    r.GetName(),
			Created: r.GetCreated(),
			Added:   r.GetAdded(),
			Removed: r.GetRemoved(),
		})
	}
	return out
}

// AllTenantsFromProto converts an all-tenant reconciliation report, carrying
// every field. A nil response converts to an empty report rather than nil, so
// a caller never has to tell "nothing reconciled" from "no answer".
func AllTenantsFromProto(resp *pb.ReconcileBuiltInRolesAllTenantsResponse) *transport.ReconcileAllTenantsRolesResponse {
	out := &transport.ReconcileAllTenantsRolesResponse{}
	for _, tr := range resp.GetTenants() {
		if conv := ReconcileFromProto(tr); conv != nil {
			out.Tenants = append(out.Tenants, *conv)
		}
	}
	for _, s := range resp.GetSkipped() {
		out.Skipped = append(out.Skipped, transport.RoleReconcileSkippedTenant{
			TenantID: s.GetTenantId(),
			Reason:   s.GetReason(),
			Detail:   s.GetDetail(),
		})
	}
	for _, f := range resp.GetFailed() {
		out.Failed = append(out.Failed, transport.RoleReconcileFailedTenant{
			TenantID: f.GetTenantId(),
			Error:    f.GetError(),
		})
	}
	return out
}
