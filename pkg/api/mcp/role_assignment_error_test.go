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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestRoleAssignmentRefusals_Classify asserts each refusal the
// role-assignment gate can return reaches an MCP caller with its own code,
// through the one classification every transport renders.
func TestRoleAssignmentRefusals_Classify(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want wire.Code
	}{
		{name: "role not assignable", err: &role.NotAssignableError{RoleID: "r1", TenantID: "acme"}, want: wire.CodeInvalidArgument},
		{name: "unknown role", err: &role.ReferenceError{RoleID: "r1", Err: &role.RoleNotFoundError{ID: "r1"}}, want: wire.CodeInvalidArgument},
		{name: "no role service", err: &role.ServiceRequiredError{}, want: wire.CodeUnimplemented},
		{name: "unknown target user", err: &user.UserNotFoundError{ID: 9}, want: wire.CodeNotFound},
		{name: "unauthenticated", err: auth.ErrUnauthenticated, want: wire.CodeUnauthenticated},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ServiceErrorCode(&ToolError{Tool: "qrdb_user_update", Err: tt.err}); got != tt.want {
				t.Errorf("code = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestUserTools_RoleAssignmentRefusals drives the create and update tools
// into the gate's refusals: a role the node cannot validate, and an update
// whose target user does not exist.
func TestUserTools_RoleAssignmentRefusals(t *testing.T) {
	missingUser := &mockUserService{getUserFn: func(context.Context, uint64) (*user.User, error) {
		return nil, &user.UserNotFoundError{ID: 9}
	}}

	t.Run("create names a role with no role service", func(t *testing.T) {
		_, err := handleUserCreate(&mockUserService{}, nil, nil, nil)(context.Background(),
			makeReq(map[string]any{"username": "alice", "role_ids": "r1"}))
		if got := ServiceErrorCode(err); got != wire.CodeUnimplemented {
			t.Errorf("code = %v (err %v), want Unimplemented", got, err)
		}
	})
	t.Run("update of a missing user", func(t *testing.T) {
		_, err := handleUserUpdate(missingUser, nil, nil, &mockRoleService{})(context.Background(),
			makeReq(map[string]any{"id": "9", "role_ids": "r1"}))
		var unf *user.UserNotFoundError
		if !errors.As(err, &unf) {
			t.Fatalf("handler error = %v, want *user.UserNotFoundError", err)
		}
	})
}
