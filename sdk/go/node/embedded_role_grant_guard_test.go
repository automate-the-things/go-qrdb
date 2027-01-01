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

//go:build !integration

package node

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// grantGuardTenant is the tenant whose Admin writes roles in these tests.
const grantGuardTenant = "acme"

// tenantAdminContext returns a context carrying a tenant Admin of
// grantGuardTenant and one carrying the tenant's SO, each bound to that tenant
// as the auth middleware binds it, on a memory node with RBAC on, with a
// custom role holding tenants:read already in the tenant. It also returns the
// node's embedded role client and the custom role's id.
func tenantAdminContext(t *testing.T) (adminCtx, soCtx context.Context, roles transport.RoleClient, customRoleID string) {
	t.Helper()
	n := newMemoryNodeWithUser(t)
	svcNode := n.Services()
	adminRoleID := seedAdminRole(t, svcNode.Role, grantGuardTenant)
	customRoleID = seedNarrowRole(t, svcNode.Role, grantGuardTenant, "custom", permission.TenantsRead)
	adminCtx = tenant.WithTenantID(auth.WithIdentity(context.Background(), &auth.Identity{
		Subject:  "acme-admin",
		TenantID: grantGuardTenant,
		Roles:    []string{adminRoleID},
	}), grantGuardTenant)
	// Role creation is the tenant SO's act under strict separation of
	// duties (forced under FIPS 140-3), run by a separate SO principal;
	// the standard posture admits the SO as well.
	soRoleID := role.SystemRoleID(grantGuardTenant, role.RoleNameSO)
	for _, r := range role.BuiltInRoles(grantGuardTenant) {
		if r.Name != role.RoleNameSO {
			continue
		}
		_, err := svcNode.Role.CreateRole(tenant.WithTenantID(context.Background(), grantGuardTenant), &role.CreateRoleRequest{
			ID: soRoleID, Name: role.RoleNameSO, TenantID: grantGuardTenant, Permissions: r.Permissions,
		})
		if err != nil {
			t.Fatalf("seed the SO role: %v", err)
		}
	}
	soCtx = tenant.WithTenantID(auth.WithIdentity(context.Background(), &auth.Identity{
		Subject:  "acme-so",
		TenantID: grantGuardTenant,
		Roles:    []string{soRoleID},
	}), grantGuardTenant)
	return adminCtx, soCtx, n.Client().Roles(), customRoleID
}

// wantGrantExceeds fails unless err is the grant guard's refusal naming perm.
func wantGrantExceeds(t *testing.T, err error, perm permission.Permission) {
	t.Helper()
	var exceeds *role.GrantExceedsHolderError
	if !errors.As(err, &exceeds) {
		t.Fatalf("err = %v (%T), want *role.GrantExceedsHolderError", err, err)
	}
	if exceeds.Permission != perm.String() || exceeds.TenantID != grantGuardTenant {
		t.Fatalf("refusal names %s in %s, want %s in %s", exceeds.Permission, exceeds.TenantID, perm, grantGuardTenant)
	}
}

// TestEmbeddedUpdateRole_RefusesWideningPastTheCaller proves the embedded
// transport's role writes go through the grant guard buildEmbeddedOpts wires:
// a tenant Admin cannot widen a custom role to keys:sign, which Admin does not
// hold, and the role keeps the permissions it had.
func TestEmbeddedUpdateRole_RefusesWideningPastTheCaller(t *testing.T) {
	ctx, _, roles, customRoleID := tenantAdminContext(t)
	_, err := roles.UpdateRole(ctx, &transport.UpdateRoleRequest{
		ID:          customRoleID,
		Permissions: []string{string(permission.TenantsRead), string(permission.KeysSign)},
	})
	wantGrantExceeds(t, err, permission.KeysSign)

	got, err := roles.GetRole(ctx, customRoleID)
	if err != nil {
		t.Fatalf("GetRole: %v", err)
	}
	if len(got.Permissions) != 1 || got.Permissions[0] != string(permission.TenantsRead) {
		t.Fatalf("role permissions = %v after a refused update, want [%s]", got.Permissions, permission.TenantsRead)
	}
}

// TestEmbeddedCreateRole_RefusesAGrantPastTheCaller proves the tenant SO,
// whose act role creation is, cannot create a role carrying keys:sign, which
// it does not hold, over the embedded transport.
func TestEmbeddedCreateRole_RefusesAGrantPastTheCaller(t *testing.T) {
	_, ctx, roles, _ := tenantAdminContext(t)
	_, err := roles.CreateRole(ctx, &transport.CreateRoleRequest{
		Name:        "signer",
		TenantID:    grantGuardTenant,
		Permissions: []string{string(permission.KeysSign)},
	})
	wantGrantExceeds(t, err, permission.KeysSign)
}

// TestEmbeddedRoleWrites_RefuseANameThatIsNotUTF8: the embedded transport
// hands a name over as the caller's own bytes, with no encoding in between
// that would replace invalid ones, so the role store refuses them.
func TestEmbeddedRoleWrites_RefuseANameThatIsNotUTF8(t *testing.T) {
	ctx, soCtx, roles, customRoleID := tenantAdminContext(t)
	const name = "ops\xff"
	_, createErr := roles.CreateRole(soCtx, &transport.CreateRoleRequest{
		Name: name, TenantID: grantGuardTenant, Permissions: []string{string(permission.TenantsRead)},
	})
	_, updateErr := roles.UpdateRole(ctx, &transport.UpdateRoleRequest{ID: customRoleID, Name: name})
	for op, err := range map[string]error{"create": createErr, "update": updateErr} {
		var invalid *role.ValidationError
		if !errors.As(err, &invalid) || invalid.Field != "name" {
			t.Errorf("%s = %v, want a *role.ValidationError of the name", op, err)
		}
	}
	got, err := roles.GetRole(ctx, customRoleID)
	if err != nil {
		t.Fatalf("GetRole: %v", err)
	}
	if got.Name != "custom" {
		t.Errorf("role name = %q after a refused rename, want %q", got.Name, "custom")
	}
}

// TestEmbeddedRoleWrites_AdmitGrantsTheCallerHolds proves the guard admits a
// grant within the caller's own permissions: the tenant SO's on create, the
// Admin's on update.
func TestEmbeddedRoleWrites_AdmitGrantsTheCallerHolds(t *testing.T) {
	ctx, soCtx, roles, customRoleID := tenantAdminContext(t)
	held := []string{string(permission.TenantsRead), string(permission.RolesList)}
	if _, err := roles.CreateRole(soCtx, &transport.CreateRoleRequest{
		Name: "reader", TenantID: grantGuardTenant, Permissions: held,
	}); err != nil {
		t.Fatalf("CreateRole within the Admin's permissions: %v", err)
	}
	updated, err := roles.UpdateRole(ctx, &transport.UpdateRoleRequest{ID: customRoleID, Permissions: held})
	if err != nil {
		t.Fatalf("UpdateRole within the Admin's permissions: %v", err)
	}
	if len(updated.Permissions) != len(held) {
		t.Fatalf("updated permissions = %v, want %v", updated.Permissions, held)
	}
}
