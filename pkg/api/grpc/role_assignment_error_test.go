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

package grpc

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestRoleAssignmentRefusals_Classify asserts each refusal the role-assignment gate
// can return reaches the caller with its own code: a bad role reference is
// the caller's input, a missing target user is NotFound, a missing role
// service is a composition fault, and anything else is an authorization
// decision.
func TestRoleAssignmentRefusals_Classify(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{name: "role not assignable", err: &role.NotAssignableError{RoleID: "r1", TenantID: "acme"}, want: codes.InvalidArgument},
		{name: "unknown role", err: &role.ReferenceError{RoleID: "r1", Err: &role.RoleNotFoundError{ID: "r1"}}, want: codes.InvalidArgument},
		{name: "target user not found", err: &user.UserNotFoundError{ID: 7}, want: codes.NotFound},
		{name: "no role service", err: &role.ServiceRequiredError{}, want: codes.Unimplemented},
		{name: "unauthenticated", err: auth.ErrUnauthenticated, want: codes.Unauthenticated},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := status.Code(mapServiceError(tt.err)); got != tt.want {
				t.Errorf("mapServiceError() code = %v, want %v", got, tt.want)
			}
		})
	}
}
