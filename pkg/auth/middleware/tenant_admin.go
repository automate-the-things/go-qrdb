// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package middleware

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The tenant-administration surface is the one place where the tenant a
// request NAMES is not the tenant it runs in. Every transport's entry check
// authorizes the route's permission against the caller's own tenant, and the
// built-in Admin role holds tenants:read, tenants:update, tenants:delete and
// tenants:list in every tenant -- so without a second check a tenant-local
// Admin could read, change, delete or list ANY tenant. The decisions below are
// that second check, and they live here so the transports cannot drift apart
// on it.
//
// Creating a tenant and setting its quotas, entitlements or isolation tier
// need no second check of their own: tenants:create, tenants:set_quotas,
// tenants:set_entitlements and tenants:set_isolation are ScopeCross
// (pkg/permission/tenant_provisioning_scope.go), so the entry check itself
// admits only a system-tenant identity.

// AuthorizeTenantUpdate authorizes patch against the tenant it names.
// tenants:update covers only what a tenant may edit on itself, its display
// name, description and metadata; a patch that changes the isolation tier additionally needs
// tenants:set_isolation, a platform-operator permission. Both are re-checks
// behind the transport's tenants:update entry check (AuthorizeTenantTarget)
// and charge no further rate-limit token.
func (m *AuthMiddleware) AuthorizeTenantUpdate(ctx context.Context, tenantID string, patch tenant.TenantPatch) error {
	// tenants:update gates the display name (and a no-op/empty patch, as a
	// baseline). A pure isolation-type change needs tenants:set_isolation
	// ONLY, and a pure status change tenants:set_status ONLY: the
	// system-tenant lift tenants:update relied on for these cases was removed
	// (owner ruling, 2026-10-01), and both are platform-operator, ScopeCross
	// permissions that decide on their own without needing the self-scope
	// permission alongside them. A tenant admin holds tenants:update on its
	// own tenant, so neither may ride the baseline.
	if patch.Name != "" || patch.Description != nil || patch.Metadata != nil || (patch.IsolationType == "" && patch.Status == nil) {
		if err := m.AuthorizeTenantTarget(ctx, tenantID, permission.TenantsUpdate); err != nil {
			return err
		}
	}
	if patch.IsolationType != "" {
		if err := m.AuthorizeTenantTarget(ctx, tenantID, permission.TenantsSetIsolation); err != nil {
			return err
		}
	}
	if patch.Status != nil {
		if err := m.AuthorizeTenantTarget(ctx, tenantID, permission.TenantsSetStatus); err != nil {
			return err
		}
	}
	return nil
}

// FilterTenantList narrows tenants, the result of TenantServicer.ListTenants,
// to what the caller may enumerate. A caller holding tenants:list:cross
// against the system tenant sees every tenant; any other caller sees only its
// own tenant, because the full list discloses every tenant's configuration --
// data_root included -- to a principal with no authority over them.
//
// The tenants:list:cross check is a CAPABILITY PROBE, not an access decision:
// the request itself was already authorized (and recorded) by the entry
// check's tenants:list, and either outcome here answers it. So the probe is
// decide-only -- it charges no rate-limit token and writes no audit record.
// Recording it would log a denial for every ordinary tenant-Admin list, and
// would make a tenant Admin's list fail whenever the audit sink could not
// record that non-event.
//
// Only an RBAC refusal narrows the list. Any other failure -- an
// unauthenticated context, a sealed tenant IAM, an RBAC resolution error --
// is returned, so the caller is refused rather than silently answered.
func (m *AuthMiddleware) FilterTenantList(ctx context.Context, tenants []tenant.TenantInfo) ([]tenant.TenantInfo, error) {
	caller := auth.IdentityFromContext(ctx)
	if caller == nil {
		return nil, auth.ErrUnauthenticated
	}
	if err := m.revalidateDelegation(ctx, caller); err != nil {
		return nil, err
	}
	err := m.decide(tenant.WithTenantID(ctx, tenantid.System), caller, permission.TenantsListCross)
	if err == nil {
		return tenants, nil
	}
	if ClassifyAuthError(err) != AuthFailureUnauthorized {
		return nil, err
	}
	own := make([]tenant.TenantInfo, 0, 1)
	for i := range tenants {
		if tenants[i].ID == caller.TenantID {
			own = append(own, tenants[i])
		}
	}
	return own, nil
}

// crossTenantReadPermission maps a tenant-local IAM read permission to the
// ScopeCross permission that lets the system tenant perform the same read
// against ANOTHER tenant (#1768). Only reads and lists have an entry: there
// is no cross-tenant create, update or delete of roles or users.
var crossTenantReadPermission = map[permission.Permission]permission.Permission{
	permission.RolesRead: permission.RolesReadCross,
	permission.RolesList: permission.RolesListCross,
	permission.UsersRead: permission.UsersReadCross,
	permission.UsersList: permission.UsersListCross,
}

// AuthorizeCrossTenantRead admits a role or user read or list that names
// the target tenant targetTenantID, and returns the context the service
// call must run under.
//
// When targetTenantID is empty or the caller's own tenant, the request is
// tenant-local: ctx is returned unchanged and the entry check that already
// ran for perm stands. Otherwise the caller must hold the ScopeCross
// sibling of perm (roles:read:cross, roles:list:cross, users:read:cross,
// users:list:cross), decided against the system tenant exactly as
// tenants:read:cross is in AuthorizeTenantTarget; on success the returned
// context carries targetTenantID, so the per-tenant routing services
// resolve the target tenant's own store in standalone and raft alike. A
// refusal is audited and returned; a perm with no cross sibling is refused
// with the cross-tenant error the routing services already return.
//
// A nil middleware means auth is disabled: the context is retargeted
// unconditionally, as every other built-in tenant route admits then.
func (m *AuthMiddleware) AuthorizeCrossTenantRead(ctx context.Context, targetTenantID string, perm permission.Permission) (context.Context, error) {
	if m == nil {
		if targetTenantID == "" {
			return ctx, nil
		}
		return tenant.WithTenantID(ctx, targetTenantID), nil
	}
	identity := auth.IdentityFromContext(ctx)
	if identity == nil {
		return nil, auth.ErrUnauthenticated
	}
	if targetTenantID == "" || targetTenantID == identity.TenantID {
		return ctx, nil
	}
	cross, ok := crossTenantReadPermission[perm]
	if !ok {
		return nil, &tenant.CrossTenantDeniedError{
			IdentityTenantID:  identity.TenantID,
			RequestedTenantID: targetTenantID,
			Op:                perm.String(),
		}
	}
	if err := m.revalidateDelegation(ctx, identity); err != nil {
		if auditErr := m.auditDecision(ctx, identity, cross, err); auditErr != nil {
			return nil, auditErr
		}
		return nil, err
	}
	if err := m.decide(tenant.WithTenantID(ctx, tenantid.System), identity, cross); err != nil {
		if auditErr := m.auditDecision(tenant.WithTenantID(ctx, targetTenantID), identity, cross, err); auditErr != nil {
			return nil, auditErr
		}
		return nil, err
	}
	return tenant.WithTenantID(ctx, targetTenantID), nil
}
