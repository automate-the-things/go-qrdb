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

package permission

import "testing"

// tenantAdminBarrierPermissions are the tenant barrier operations a tenant
// Admin performs on its OWN tenant's barrier.
var tenantAdminBarrierPermissions = []Permission{
	TenantBarrierInit,
	TenantBarrierUnseal,
	TenantBarrierSeal,
	TenantBarrierStatus,
	TenantBarrierOfficerRegister,
	TenantBarrierOfficerList,
	TenantBarrierOfficerRevoke,
	TenantBarrierRekey,
}

// TestTenantBarrierStatus_AdminHoldsGrant is the regression for go-qrdb#812:
// Admin was granted init/unseal/seal but never status, so a tenant's first
// admin could read its barrier's status only through the sealed-window
// fallback. Once the barrier unsealed that fallback closed, RBAC became the
// only path, and every node refused the admin's status read.
func TestTenantBarrierStatus_AdminHoldsGrant(t *testing.T) {
	if !HasRoleGrant(RoleAdmin, TenantBarrierStatus) {
		t.Fatalf("HasRoleGrant(%q, %q): got false, want true", RoleAdmin, TenantBarrierStatus)
	}
	found := false
	for _, p := range RolePermissions(RoleAdmin) {
		if p == TenantBarrierStatus {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("RolePermissions(%q) lacks %q", RoleAdmin, TenantBarrierStatus)
	}
}

// TestTenantBarrierStatus_TenantOnlyScope pins the reach of the grant: holding
// it lets an Admin read its own tenant's barrier only, never another tenant's
// and never from the system tenant.
func TestTenantBarrierStatus_TenantOnlyScope(t *testing.T) {
	got, err := LookupScope(TenantBarrierStatus)
	if err != nil {
		t.Fatalf("LookupScope(%q): %v", TenantBarrierStatus, err)
	}
	if got != ScopeTenantOnly {
		t.Errorf("LookupScope(%q): got %s, want %s", TenantBarrierStatus, got, ScopeTenantOnly)
	}
	if IsCrossScope(TenantBarrierStatus) {
		t.Errorf("IsCrossScope(%q): got true, want false", TenantBarrierStatus)
	}
}

// TestTenantBarrierPermissions_BuiltInRoleGrants pins which built-in roles
// carry the tenant barrier operations: the tenant Admin holds every one, so
// it can read the state of a barrier it may init, unseal and seal; the
// Operator, User and Auditor roles hold none.
func TestTenantBarrierPermissions_BuiltInRoleGrants(t *testing.T) {
	for _, tc := range []struct {
		role string
		want bool
	}{
		{RoleAdmin, true},
		{RoleOperator, false},
		{RoleUser, false},
		{RoleAuditor, false},
	} {
		for _, p := range tenantAdminBarrierPermissions {
			if got := HasRoleGrant(tc.role, p); got != tc.want {
				t.Errorf("HasRoleGrant(%q, %q): got %t, want %t", tc.role, p, got, tc.want)
			}
		}
	}
}
