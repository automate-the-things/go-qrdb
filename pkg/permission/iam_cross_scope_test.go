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

// iamCrossReads are the system admin's cross-tenant reads of roles and
// users (#1768).
var iamCrossReads = []struct {
	perm     Permission
	wire     string
	resource string
	action   string
}{
	{RolesReadCross, "roles:read:cross", "roles", "read:cross"},
	{RolesListCross, "roles:list:cross", "roles", "list:cross"},
	{UsersReadCross, "users:read:cross", "users", "read:cross"},
	{UsersListCross, "users:list:cross", "users", "list:cross"},
}

// TestIAMCrossReads_AreCrossScopeAndRegistered: each of the four is
// ScopeCross (so a tenant-local holder is refused by the authorizer) and in
// the registry with the expected wire name.
func TestIAMCrossReads_AreCrossScopeAndRegistered(t *testing.T) {
	registered := make(map[Permission]bool)
	for _, p := range All() {
		registered[p] = true
	}
	for _, tc := range iamCrossReads {
		if string(tc.perm) != tc.wire {
			t.Errorf("wire name = %q, want %q", tc.perm, tc.wire)
		}
		if got := mustScope(t, tc.perm); got != ScopeCross {
			t.Errorf("LookupScope(%s) = %v, want ScopeCross", tc.perm, got)
		}
		if !IsCrossScope(tc.perm) {
			t.Errorf("IsCrossScope(%s) = false, want true", tc.perm)
		}
		if !registered[tc.perm] {
			t.Errorf("%s is not in the permission registry", tc.perm)
		}
		if got := Resource(tc.perm); got != tc.resource {
			t.Errorf("Resource(%s) = %q, want %q", tc.perm, got, tc.resource)
		}
		if got := Action(tc.perm); got != tc.action {
			t.Errorf("Action(%s) = %q, want %q", tc.perm, got, tc.action)
		}
	}
}

// TestIAMCrossReads_GrantedToSystemAdminOnly: the built-in Admin role holds
// all four, exactly like tenants:read:cross; no other built-in role does.
func TestIAMCrossReads_GrantedToSystemAdminOnly(t *testing.T) {
	for _, tc := range iamCrossReads {
		if !HasRoleGrant(RoleAdmin, tc.perm) {
			t.Errorf("%s is not granted to the built-in Admin role", tc.perm)
		}
		if HasRoleGrant(RoleAdmin, TenantsReadCross) != HasRoleGrant(RoleAdmin, tc.perm) {
			t.Errorf("%s is not granted like tenants:read:cross", tc.perm)
		}
	}
}
