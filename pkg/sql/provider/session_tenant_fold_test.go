//go:build qrdb_sql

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

package provider

import (
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestQRDBSessionTenantID_FoldsAbsentTenant proves the third of the boundaries
// tenantid.IsSystem's precondition depends on actually folds "".
//
// It matters more here than the name suggests: pkg/sql/privilege.principalOf
// reads this method and marks the system tenant EXEMPT from every SQL grant
// check. A session that returned "" would be handed to a caller that folds it
// again — two copies of the same rule, one of which could drift — so this
// method owns the fold and uses the canonical one.
func TestQRDBSessionTenantID_FoldsAbsentTenant(t *testing.T) {
	cases := []struct {
		name     string
		identity *auth.Identity
		want     string
	}{
		{"nil identity", nil, tenantid.System},
		{"identity with no tenant", &auth.Identity{Subject: "u"}, tenantid.System},
		{"identity in the system tenant", &auth.Identity{Subject: "u", TenantID: tenantid.System}, tenantid.System},
		{"identity in a real tenant", &auth.Identity{Subject: "u", TenantID: "acme"}, "acme"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSession(sqle.NewBaseSession(), tc.identity)
			got := s.TenantID()
			if got != tc.want {
				t.Fatalf("TenantID() = %q, want %q", got, tc.want)
			}
			if got == "" {
				t.Fatal("TenantID() returned the empty string; the SQL privilege plane would fold it a second time")
			}
			if got != tenantid.Normalize(got) {
				t.Fatalf("TenantID() = %q is not already normalized", got)
			}
		})
	}
}
