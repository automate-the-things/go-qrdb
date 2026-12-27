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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The Admin role a new tenant is seeded with authorizes roles:create and
// roles:update in that tenant, through the authorizer and the stored role,
// not only in the grant table (#1276): a data-plane principal enrolled as a
// tenant's admin creates and updates that tenant's custom roles.
func TestAuthorize_NewTenantAdminCreatesAndUpdatesRolesInItsTenant(t *testing.T) {
	for _, perm := range []permission.Permission{permission.RolesCreate, permission.RolesUpdate} {
		t.Run(string(perm), func(t *testing.T) {
			if err := authorizeAgainst(t, []string{"acme", "globex"}, "acme", "acme", perm); err != nil {
				t.Fatalf("acme admin %s in acme = %v, want allowed", perm, err)
			}
		})
	}
}

// The same Admin is denied the role writes in another tenant and in the
// system tenant, and is never granted roles:delete, which stays with the
// Security Officer.
func TestAuthorize_NewTenantAdminRoleWritesConfinedToItsTenant(t *testing.T) {
	cases := []struct {
		name   string
		target string
		perm   permission.Permission
	}{
		{"create in another tenant", "globex", permission.RolesCreate},
		{"update in another tenant", "globex", permission.RolesUpdate},
		{"create in the system tenant", tenantid.System, permission.RolesCreate},
		{"update in the system tenant", tenantid.System, permission.RolesUpdate},
		{"delete in its own tenant", "acme", permission.RolesDelete},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := authorizeAgainst(t, []string{tenantid.System, "acme", "globex"}, "acme", tc.target, tc.perm)
			var denied *PermissionDeniedError
			if !errors.As(err, &denied) {
				t.Fatalf("acme admin %s on %s = %v, want *PermissionDeniedError", tc.perm, tc.target, err)
			}
		})
	}
}
