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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestNodeOfficerScope: the embedded transport authorizes through its
// RBACClient, the same RBAC authorizer the network transports enforce with.
// Over the REAL built-in roles, only the system tenant may register or list
// the node barrier's Security Officers; a tenant's SO, and a tenant Admin its
// own tenant granted the officer permissions, are denied. It pins the
// authorization decision an embedder asks for, not a gate: the embedded
// transport's own barrier methods run in-process for a trusted embedder and
// authorize nothing themselves.
func TestNodeOfficerScope(t *testing.T) {
	roles := authtest.BuiltInRoles(t, tenantid.System, authtest.NodeOfficerTenant)
	tr := newRBACTransport(t, roles)
	callers := authtest.NodeOfficerCallers(t, roles)
	for _, perm := range []permission.Permission{permission.SealOfficerRegister, permission.SealOfficerList} {
		for _, c := range callers {
			t.Run(string(perm)+"/"+c.Name, func(t *testing.T) {
				id := &transport.Identity{Subject: c.Identity.Subject, TenantID: c.Identity.TenantID, Roles: c.Identity.Roles}
				ctx := tenant.WithTenantID(context.Background(), id.TenantID)
				err := tr.RBACClient().Authorize(ctx, id, permission.Resource(perm), permission.Action(perm))
				if c.Admitted {
					if err != nil {
						t.Fatalf("Authorize: %v", err)
					}
					return
				}
				var denied *rbac.PermissionDeniedError
				if !errors.As(err, &denied) {
					t.Fatalf("Authorize = %T (%v), want *rbac.PermissionDeniedError", err, err)
				}
			})
		}
	}
}
