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

package bootstrap

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestValidatePendingAdmin_BoundCredentialIsRefused pins the last two
// refusals: a record that is otherwise the pending admin but already holds a
// bound certificate is not an invitation target. Enrolled factors are not on
// the record; ensureNoActiveFactors checks them against the auth-factor store.
func TestValidatePendingAdmin_BoundCredentialIsRefused(t *testing.T) {
	const tenantID, username, adminRoleID = "acme", "admin", "role-admin"
	pending := func() *user.User {
		return &user.User{ID: 7, TenantID: tenantID, Username: username, RoleIDs: []string{adminRoleID}, Lifecycle: user.LifecyclePending}
	}
	if err := validatePendingAdmin(pending(), tenantID, username, adminRoleID); err != nil {
		t.Fatalf("control: a clean pending admin must validate, got %v", err)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*user.User)
	}{
		{name: "bound certificate", mutate: func(u *user.User) { u.CertBindings = []user.CertBinding{{}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := pending()
			tc.mutate(u)
			var pe *PendingAdminUnresolvableError
			if err := validatePendingAdmin(u, tenantID, username, adminRoleID); !errors.As(err, &pe) {
				t.Fatalf("err = %v, want *PendingAdminUnresolvableError", err)
			}
		})
	}
}
