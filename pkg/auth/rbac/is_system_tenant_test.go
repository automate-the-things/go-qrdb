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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func TestIsSystemTenant(t *testing.T) {
	tests := []struct {
		name     string
		identity *auth.Identity
		want     bool
	}{
		{"nil identity is system-scoped", nil, true},
		{"empty TenantID resolves to system", &auth.Identity{Subject: "s", TenantID: ""}, true},
		{"literal system tenant matches", &auth.Identity{Subject: "s", TenantID: tenantid.System}, true},
		{"ordinary tenant does not match", &auth.Identity{Subject: "s", TenantID: "acme-corp"}, false},
		{"capitalized lookalike does not match", &auth.Identity{Subject: "s", TenantID: "System"}, false},
		{"trailing-space lookalike does not match", &auth.Identity{Subject: "s", TenantID: "system "}, false},
		{"suffixed lookalike does not match", &auth.Identity{Subject: "s", TenantID: "system-2"}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := IsSystemTenant(tc.identity)
			if got != tc.want {
				t.Fatalf("IsSystemTenant(%+v) = %v, want %v", tc.identity, got, tc.want)
			}
		})
	}
}

// TestIsSystemTenantDelegatesToTenantPackage proves the identity-level
// predicate never re-derives the string comparison: it must agree with
// tenantid.IsSystem for every TenantID value, since tenantid.IsSystem
// is the single source of truth.
func TestIsSystemTenantDelegatesToTenantPackage(t *testing.T) {
	ids := []string{"", tenantid.System, "acme-corp", "System", "system "}
	for _, id := range ids {
		identity := &auth.Identity{Subject: "s", TenantID: id}
		got := IsSystemTenant(identity)
		want := tenantid.IsSystem(id)
		if got != want {
			t.Fatalf("IsSystemTenant(TenantID=%q) = %v, want %v (tenantid.IsSystem)", id, got, want)
		}
	}
}
