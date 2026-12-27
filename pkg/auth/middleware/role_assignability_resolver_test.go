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

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestRoleAssignment_OnlyRolesTheRealResolverCanResolve drives the gate's
// validation against the REAL built-in role store and the REAL RBAC
// authorizer. A role written onto a tenant-A user must be one RBAC resolves in
// tenant A: every tenant seeds its own built-ins, and the store resolves a
// role id only in its own tenant, so the system tenant's copy of a built-in is
// unresolvable there. Accepting it would lock the user out -- every later
// decision fails as unavailable -- so the write must be refused.
func TestRoleAssignment_OnlyRolesTheRealResolverCanResolve(t *testing.T) {
	roles := authtest.BindingRoles(t)
	acmeUser := &userTenantFixture{u: &user.User{ID: authtest.UserInBindingTenant, TenantID: authtest.BindingTenant}}
	var mw *AuthMiddleware

	tests := []struct {
		name   string
		roleID string
		ok     bool
	}{
		{name: "the tenant's own built-in", roleID: role.SystemRoleID(authtest.BindingTenant, role.RoleNameAdmin), ok: true},
		{name: "the system tenant's built-in", roleID: role.SystemRoleID(tenantid.System, role.RoleNameAdmin), ok: false},
		{name: "another tenant's built-in", roleID: role.SystemRoleID(authtest.OtherTenant, role.RoleNameAdmin), ok: false},
	}
	authz := rbac.New(roles)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// What RBAC makes of the role once it is on a tenant-A identity.
			holder := &auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant, Roles: []string{tt.roleID}}
			resolveErr := authz.Authorize(tenant.WithTenantID(context.Background(), authtest.BindingTenant), holder, "users", "read")
			var unresolvable *rbac.ResolveError
			if tt.ok == errors.As(resolveErr, &unresolvable) {
				t.Fatalf("RBAC on a holder of %s = %v; the fixture's premise does not hold", tt.roleID, resolveErr)
			}

			err := mw.AuthorizeRoleAssignmentWrite(context.Background(), acmeUser, roles, authtest.UserInBindingTenant, []string{tt.roleID}, nil)
			if tt.ok && err != nil {
				t.Fatalf("assigning %s = %v, want it accepted", tt.roleID, err)
			}
			var notAssignable *role.NotAssignableError
			if !tt.ok && !errors.As(err, &notAssignable) {
				t.Fatalf("assigning %s = %v, want *role.NotAssignableError", tt.roleID, err)
			}
		})
	}
}
