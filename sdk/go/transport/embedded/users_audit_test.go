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

package embedded

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The Phase 3 prompt requires UserClient and RoleClient to expose enough
// surface for Phase 2 self-service registration:
//
//   - CreateUser  (with TenantID and initial RoleIDs)
//   - GrantRole   (= RoleClient.AssignRole)
//   - ListByTenant (= UserClient.ListUsers with TenantID filter)
//
// All three already exist on the existing interfaces (Phase 0 + earlier).
// These tests pin the contract so future refactors don't drift.

func TestUserAudit_CreateUser_AcceptsTenantAndRoles(t *testing.T) {
	captured := &user.CreateUserRequest{WithoutEmailLoginKey: true}
	mock := &mockUserServicer{
		createUserFn: func(_ context.Context, req *user.CreateUserRequest) (*user.User, error) {
			*captured = *req
			return testUser(), nil
		},
	}
	tr := newAuthTransport(t, WithUserService(mock), WithRoleService(tenantRoleServicer("acme")))

	_, err := tr.CreateUser(tenant.WithTenantID(context.Background(), "acme"), &transport.CreateUserRequest{WithoutEmailLoginKey: true,
		Username: "bob",
		TenantID: "acme",
		RoleIDs:  []string{"role-user", "role-admin"},
	})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	if captured.TenantID != "acme" {
		t.Errorf("expected TenantID 'acme', got %q", captured.TenantID)
	}
	if len(captured.RoleIDs) != 2 {
		t.Errorf("expected 2 RoleIDs, got %d", len(captured.RoleIDs))
	}
}

func TestUserAudit_ListUsers_FiltersByTenant(t *testing.T) {
	captured := &user.ListUsersRequest{}
	mock := &mockUserServicer{
		listUsersFn: func(_ context.Context, req *user.ListUsersRequest) (*user.ListUsersResponse, error) {
			*captured = *req
			return &user.ListUsersResponse{Users: []*user.User{testUser()}, Total: 1}, nil
		},
	}
	tr := newAuthTransport(t, WithUserService(mock))

	_, err := tr.ListUsers(context.Background(), &transport.ListUsersRequest{
		TenantID: "acme",
		Page:     2,
		PageSize: 10,
	})
	if err != nil {
		t.Fatalf("ListUsers: %v", err)
	}
	if captured.TenantID != "acme" {
		t.Errorf("expected TenantID 'acme', got %q", captured.TenantID)
	}
	if captured.Page != 2 || captured.PageSize != 10 {
		t.Errorf("expected Page=2 PageSize=10, got Page=%d PageSize=%d", captured.Page, captured.PageSize)
	}
}

func TestRoleAudit_AssignRole_AddsRoleIdempotent(t *testing.T) {
	stored := *testUser() // copy
	getFn := func(_ context.Context, _ uint64) (*user.User, error) {
		u := stored
		u.RoleIDs = append([]string(nil), stored.RoleIDs...)
		return &u, nil
	}
	updateFn := func(_ context.Context, req *user.UpdateUserRequest) (*user.User, error) {
		stored.RoleIDs = req.RoleIDs
		return &stored, nil
	}
	roleSvc := &mockRoleServicer{
		getRoleFn: func(_ context.Context, id string) (*role.Role, error) {
			r := *testRole()
			r.ID = id
			return &r, nil
		},
	}
	userSvc := &mockUserServicer{
		getUserFn:    getFn,
		updateUserFn: updateFn,
	}
	tr := newAuthTransport(t, WithUserService(userSvc), WithRoleService(roleSvc))

	if err := tr.AssignRole(context.Background(), 1001, "role-extra"); err != nil {
		t.Fatalf("AssignRole: %v", err)
	}
	if len(stored.RoleIDs) != 2 {
		t.Fatalf("expected 2 roles after Assign, got %d", len(stored.RoleIDs))
	}

	// Idempotent — second call leaves the count at 2.
	if err := tr.AssignRole(context.Background(), 1001, "role-extra"); err != nil {
		t.Fatalf("AssignRole idempotent: %v", err)
	}
	if len(stored.RoleIDs) != 2 {
		t.Errorf("expected idempotent assign, role count drifted to %d", len(stored.RoleIDs))
	}
}
