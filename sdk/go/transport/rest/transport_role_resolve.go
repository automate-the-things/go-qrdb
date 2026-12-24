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

package rest

import (
	"context"
	"net/url"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// GetRoleByName retrieves a role by its tenant-scoped name. Maps to
// GET /roles/by-name?tenant_id=&name=.
func (t *Transport) GetRoleByName(ctx context.Context, req *transport.GetRoleByNameRequest) (*transport.Role, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	q := url.Values{}
	q.Set("name", req.Name)
	if req.TenantID != "" {
		q.Set("tenant_id", req.TenantID)
	}

	var role transport.Role
	if err := t.getJSONDecode(ctx, "GetRoleByName", "/roles/by-name?"+q.Encode(), &role); err != nil {
		return nil, err
	}
	return &role, nil
}

// ResolvePermissions returns the union of effective permissions for the
// given role IDs. Maps to POST /roles/resolve-permissions.
func (t *Transport) ResolvePermissions(ctx context.Context, req *transport.ResolvePermissionsRequest) (*transport.ResolvePermissionsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	body := map[string][]string{"role_ids": req.RoleIDs}
	var resp transport.ResolvePermissionsResponse
	if err := t.postJSONDecode(ctx, "ResolvePermissions", "/roles/resolve-permissions", body, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}
