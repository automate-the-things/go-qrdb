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

package mcp

import (
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// TestAssignRole_GoesThroughTheRoleAssignmentGate asserts qrdb_role_assign
// validates the role as every other role-assignment write does.
func TestAssignRole_GoesThroughTheRoleAssignmentGate(t *testing.T) {
	tests := []struct {
		name   string
		roleID string
		ok     bool
	}{
		{name: "the user's own tenant's role", roleID: role.SystemRoleID(authtest.BindingTenant, role.RoleNameUser), ok: true},
		{name: "another tenant's role", roleID: role.SystemRoleID(authtest.OtherTenant, role.RoleNameAdmin), ok: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			users := authtest.NewBindingUsers()
			res, err := handleRoleAssign(authtest.BindingRoles(t), users, nil)(context.Background(),
				makeReq(map[string]any{"user_id": "200", "role_id": tt.roleID}))
			if tt.ok && (err != nil || res.IsError) {
				t.Fatalf("assign = (%+v, %v), want success", res, err)
			}
			if !tt.ok {
				if got := ServiceErrorCode(err); got != wire.CodeInvalidArgument {
					t.Fatalf("code = %v (err %v), want InvalidArgument", got, err)
				}
			}
			if assigned := slices.Contains(users.User(authtest.UserInBindingTenant).RoleIDs, tt.roleID); assigned != tt.ok {
				t.Fatalf("assigned = %v, want %v", assigned, tt.ok)
			}
		})
	}
}
