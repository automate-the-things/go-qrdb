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

package rbac

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// authorizeAgainst runs one decision with target bound into the context, the
// way AuthMiddleware.AuthorizeTenant binds it, on a fresh authorizer so the
// permission cache is cold.
func authorizeAgainst(t *testing.T, tenantIDs []string, callerTenant, target string, perm permission.Permission) error {
	t.Helper()
	a := New(authtest.BuiltInRoles(t, tenantIDs...))
	ctx := tenant.WithTenantID(context.Background(), target)
	return a.Authorize(ctx, authtest.AdminIdentity(callerTenant, "admin"), permission.Resource(perm), permission.Action(perm))
}

// TestAuthorize_ColdCacheResolvesRolesInTheIdentitysTenant: the platform
// operator's roles live in the system tenant, and the role store refuses a
// role outside the context tenant. Resolved under the TARGET's context they
// came back not-found, so the operator's first decision against another
// tenant failed.
func TestAuthorize_ColdCacheResolvesRolesInTheIdentitysTenant(t *testing.T) {
	tenants := []string{tenantid.System, "acme"}
	// TenantsRead is ScopeSelf, and the system-tenant lift was removed (owner
	// ruling, 2026-10-01): the operator's roles must still resolve correctly
	// under its OWN tenant (a *ResolveError here would mean the cold-cache
	// resolution bug is back), but the final outcome is now a scope denial,
	// not an admission.
	err := authorizeAgainst(t, tenants, tenantid.System, "acme", permission.TenantsRead)
	var denied *PermissionDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("system admin reading acme on a cold cache = %v, want *PermissionDeniedError", err)
	}
	var resolve *ResolveError
	if errors.As(err, &resolve) {
		t.Fatalf("system admin's own roles failed to resolve: %v", err)
	}
	// TenantsSetQuotas is ScopeCross, unaffected by the lift removal: it
	// never looks at the target tenant at all.
	if err := authorizeAgainst(t, tenants, tenantid.System, "acme", permission.TenantsSetQuotas); err != nil {
		t.Fatalf("system admin setting acme's quotas on a cold cache = %v, want nil", err)
	}
}

// A tenant identity targeting another tenant resolves its OWN roles and is
// then refused by the scope rule -- a permission denial, not a resolution
// failure that happened to deny.
func TestAuthorize_CrossTenantTargetIsAScopeDenialNotAResolveFailure(t *testing.T) {
	err := authorizeAgainst(t, []string{"acme", "globex"}, "acme", "globex", permission.TenantsRead)
	var denied *PermissionDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("acme admin reading globex = %v, want *PermissionDeniedError", err)
	}
	var resolve *ResolveError
	if errors.As(err, &resolve) {
		t.Fatalf("acme admin reading globex failed to resolve its own roles: %v", err)
	}
}

// TestAuthorize_ForeignTenantIdentityCannotBorrowTheSystemAdminRole: an acme
// identity whose role list names the SYSTEM tenant's Admin role ID must not
// exercise it, least of all against the system tenant itself. Roles resolve
// under the identity's own tenant, where that role does not exist; resolving
// them under the target tenant is what would have let the system tenant's
// role store answer for it.
func TestAuthorize_ForeignTenantIdentityCannotBorrowTheSystemAdminRole(t *testing.T) {
	borrower := &auth.Identity{
		Subject:  "acme-admin",
		TenantID: "acme",
		Roles:    []string{role.SystemRoleID(tenantid.System, role.RoleNameAdmin)},
	}
	for _, perm := range []permission.Permission{
		permission.TenantsRead, permission.TenantsCreate, permission.TenantsSetQuotas, permission.TenantsListCross,
	} {
		a := New(authtest.BuiltInRoles(t, tenantid.System, "acme"))
		ctx := tenant.WithTenantID(context.Background(), tenantid.System)
		if err := a.Authorize(ctx, borrower, permission.Resource(perm), permission.Action(perm)); err == nil {
			t.Errorf("acme identity holding the system Admin role ID was granted %s against system", perm)
		}
	}
}
