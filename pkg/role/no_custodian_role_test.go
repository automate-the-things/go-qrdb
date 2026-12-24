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

package role

import (
	"context"
	"testing"
)

// TestBuiltInRoles_HaveNoCustodianRole proves the build defines no custodian
// RBAC role. A key custodian is a share holder: it authenticates with its
// holder certificate and an enrolled factor, and RBAC refuses a holder
// identity everything, so an empty role in its name granted nothing and only
// suggested otherwise.
func TestBuiltInRoles_HaveNoCustodianRole(t *testing.T) {
	for _, r := range BuiltInRoles("acme") {
		if r.Name == "custodian" {
			t.Fatalf("BuiltInRoles defines a custodian role: %+v", r)
		}
	}
	if IsSystemRoleName("custodian") {
		t.Fatal("custodian is still reserved as a system role name")
	}
}

// TestReconcileBuiltInRoles_SeedsNoCustodianRole proves seeding a tenant
// creates no custodian role.
func TestReconcileBuiltInRoles_SeedsNoCustodianRole(t *testing.T) {
	ctx := context.Background()
	svc := newTestStore(t)
	if _, err := svc.ReconcileBuiltInRoles(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if r, err := svc.GetRoleByName(ctx, "acme", "custodian"); err == nil {
		t.Fatalf("seeding created a custodian role: %+v", r)
	}
}
