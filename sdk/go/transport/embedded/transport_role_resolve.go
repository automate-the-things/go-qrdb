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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// GetRoleByName retrieves a role by its tenant-scoped name.
func (t *Transport) GetRoleByName(ctx context.Context, req *transport.GetRoleByNameRequest) (*transport.Role, error) {
	ctx, err := t.admit(ctx, "GetRoleByName")
	if err != nil {
		return nil, err
	}
	if t.roleSvc == nil {
		return nil, &transport.NotImplementedError{Method: "GetRoleByName"}
	}
	if ctx, err = t.authorizeIdentityTenant(ctx, req.TenantID, permission.RolesRead); err != nil {
		return nil, err
	}
	if ctx, err = t.crossTenantRead(ctx, qualifiedTenant(ctx, req.TenantID), permission.RolesRead); err != nil {
		return nil, err
	}
	rl, err := t.roleSvc.GetRoleByName(ctx, qualifiedTenant(ctx, req.TenantID), req.Name)
	if err != nil {
		return nil, err
	}
	return roleToTransport(rl), nil
}

// ResolvePermissions returns the union of effective permissions for the
// given role IDs (sorted, deduplicated).
func (t *Transport) ResolvePermissions(ctx context.Context, req *transport.ResolvePermissionsRequest) (*transport.ResolvePermissionsResponse, error) {
	ctx, err := t.admit(ctx, "ResolvePermissions")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "ResolvePermissions"); err != nil {
		return nil, err
	}
	if t.roleSvc == nil {
		return nil, &transport.NotImplementedError{Method: "ResolvePermissions"}
	}
	perms, err := t.roleSvc.ResolvePermissions(ctx, req.RoleIDs)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(perms))
	for i, p := range perms {
		out[i] = p.String()
	}
	return &transport.ResolvePermissionsResponse{Permissions: out}, nil
}
