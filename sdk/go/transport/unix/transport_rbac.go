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

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertions.
var (
	_ transport.RBACProvider  = (*Transport)(nil)
	_ transport.RBACEndpoints = rbacEndpoints{}
)

// RBACClient returns the RBACClient over the server's unix-socket gRPC RPCs.
func (t *Transport) RBACClient() transport.RBACClient {
	return transport.NewRemoteRBACClient(rbacEndpoints{t: t})
}

// rbacEndpoints adapts the unix-socket gRPC transport to transport.RBACEndpoints.
type rbacEndpoints struct {
	t *Transport
}

// ResolvePermissions maps to the ResolveRolePermissions RPC.
func (e rbacEndpoints) ResolvePermissions(ctx context.Context, req *transport.ResolvePermissionsRequest) (*transport.ResolvePermissionsResponse, error) {
	return e.t.ResolvePermissions(ctx, req)
}

// ListOwnPermissions maps to the ListOwnPermissions RPC.
func (e rbacEndpoints) ListOwnPermissions(ctx context.Context) ([]transport.PermissionInfo, error) {
	if e.t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := e.t.client.ListOwnPermissions(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, mapGRPCError("ListOwnPermissions", err)
	}
	out := make([]transport.PermissionInfo, len(resp.GetPermissions()))
	for i, p := range resp.GetPermissions() {
		out[i] = transport.PermissionInfo{
			Name:     p.GetName(),
			Resource: p.GetResource(),
			Action:   p.GetAction(),
			Scope:    transport.PermissionScope(p.GetScope()),
		}
	}
	return out, nil
}

// ListPermissionCatalog calls ListPermissionCatalog (permissions:list).
func (e rbacEndpoints) ListPermissionCatalog(ctx context.Context) ([]transport.PermissionInfo, error) {
	if e.t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := e.t.client.ListPermissionCatalog(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, mapGRPCError("ListPermissionCatalog", err)
	}
	out := make([]transport.PermissionInfo, len(resp.GetPermissions()))
	for i, p := range resp.GetPermissions() {
		out[i] = transport.PermissionInfo{
			Name:     p.GetName(),
			Resource: p.GetResource(),
			Action:   p.GetAction(),
			Scope:    transport.PermissionScope(p.GetScope()),
		}
	}
	return out, nil
}

var _ transport.PermissionProvider = (*Transport)(nil)

// PermissionClient returns a PermissionClient answered from the server's
// permission catalog.
func (t *Transport) PermissionClient() transport.PermissionClient {
	return transport.NewRemotePermissionClient(rbacEndpoints{t: t})
}

// EvaluateAuthorization maps to the Authorize RPC.
func (e rbacEndpoints) EvaluateAuthorization(ctx context.Context, req *transport.AuthorizeRequest) (*transport.AuthorizeDecision, error) {
	if e.t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	in := &pb.AuthorizeRequest{Resource: req.Resource, Action: req.Action}
	if id := req.Identity; id != nil {
		in.Identity = &pb.AuthorizeIdentity{Subject: id.Subject, TenantId: id.TenantID, Roles: id.Roles}
	}
	resp, err := e.t.client.Authorize(ctx, in)
	if err != nil {
		return nil, mapGRPCError("Authorize", err)
	}
	return &transport.AuthorizeDecision{Allowed: resp.GetAllowed(), Reason: resp.GetReason()}, nil
}
