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

// audit:delete names the audit-delete verb. The SO and Admin hold it; the
// Auditor, which reviews the trail, does not (FIPS 140-3 role separation).

package permission

import "testing"

func TestAuditDelete_Value(t *testing.T) {
	if AuditDelete != "audit:delete" {
		t.Fatalf("AuditDelete = %q, want %q", AuditDelete, "audit:delete")
	}
}

func TestAuditDelete_IsRegistered(t *testing.T) {
	found := false
	for _, p := range All() {
		if p == AuditDelete {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("%s is not in the permission registry", AuditDelete)
	}
}

func TestAuditDelete_IsSelfScopeGovernance(t *testing.T) {
	if got := mustScope(t, AuditDelete); got != ScopeSelf {
		t.Errorf("LookupScope(%s) = %v, want ScopeSelf", AuditDelete, got)
	}
	if got := LookupDuty(AuditDelete); got != DutyGovernance {
		t.Errorf("LookupDuty(%s) = %v, want DutyGovernance", AuditDelete, got)
	}
}

func TestAuditDelete_GrantedToSOAndAdminOnly(t *testing.T) {
	want := map[string]bool{
		RoleSO:       true,
		RoleAdmin:    true,
		RoleOperator: false,
		RoleUser:     false,
		RoleAuditor:  false,
	}
	for role, granted := range want {
		if got := HasRoleGrant(role, AuditDelete); got != granted {
			t.Errorf("HasRoleGrant(%s, %s) = %v, want %v", role, AuditDelete, got, granted)
		}
	}
}
