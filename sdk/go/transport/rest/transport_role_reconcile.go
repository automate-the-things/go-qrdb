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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ReconcileBuiltInRoles converges the tenant's stored built-in roles onto the
// server build's definitions. Maps to POST /roles/reconcile.
func (t *Transport) ReconcileBuiltInRoles(ctx context.Context, req *transport.ReconcileRolesRequest) (*transport.ReconcileRolesResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	body := transport.ReconcileRolesRequest{}
	if req != nil {
		body = *req
	}

	var resp transport.ReconcileRolesResponse
	if err := t.postJSONDecode(ctx, "ReconcileBuiltInRoles", "/roles/reconcile", body, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ReconcileBuiltInRolesAllTenants converges the stored built-in roles of every
// tenant on the server onto the server build's definitions. The caller must be
// a platform operator holding roles:reconcile_all.
func (t *Transport) ReconcileBuiltInRolesAllTenants(ctx context.Context) (*transport.ReconcileAllTenantsRolesResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var resp transport.ReconcileAllTenantsRolesResponse
	if err := t.postJSONDecode(ctx, "ReconcileBuiltInRolesAllTenants", "/roles/reconcile/all-tenants", struct{}{}, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}
