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

package sdk_test

import (
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// Compile-time: the RBAC authorizer surface crosses the SDK boundary as
// aliases of the canonical declarations, not as copies.
var (
	_ func(role.RoleServicer, ...rbac.Option) *rbac.RBACAuthorizer = sdk.NewRBACAuthorizer
	_ sdk.Authorizer                                               = (*sdk.RBACAuthorizer)(nil)
	_ rbac.Option                                                  = sdk.RBACOption(nil)
	_ func(time.Duration) rbac.Option                              = sdk.WithRBACCacheTTL
	_ func(bool) rbac.Option                                       = sdk.WithRBACStrictSeparation
	_ func(bool) bool                                              = sdk.ResolveStrictSeparation
	_ func(role.RoleServicer) rbac.Option                          = sdk.WithRBACRoleServiceFallback
	_ func(permission.ScopeResolver) rbac.Option                   = sdk.WithRBACScopeResolver
	_ *rbac.ResolveError                                           = (*sdk.RBACResolveError)(nil)
	_ error                                                        = (*sdk.RBACResolveError)(nil)
	_ role.RoleServicer                                            = sdk.RoleServicer(nil)
)

// TestSDK_RBACReexport_ConstructsTheServerAuthorizer builds the authorizer
// through the SDK alone, with every option, and checks a nil identity gets
// the server's unauthenticated answer.
func TestSDK_RBACReexport_ConstructsTheServerAuthorizer(t *testing.T) {
	authz := sdk.NewRBACAuthorizer(nil,
		sdk.WithRBACCacheTTL(time.Second),
		sdk.WithRBACStrictSeparation(true),
		sdk.WithRBACRoleServiceFallback(nil),
		sdk.WithRBACScopeResolver(nil),
	)
	if authz == nil {
		t.Fatal("NewRBACAuthorizer returned nil")
	}
	err := authz.Authorize(t.Context(), nil, "audit", "read")
	if !errors.Is(err, sdk.ErrUnauthenticated) {
		t.Fatalf("Authorize(nil identity) = %v, want ErrUnauthenticated", err)
	}
}

// TestSDK_PermissionReexport_IdentityRBACAuditRead pins each re-exported
// permission to its canonical value and to its wire name.
func TestSDK_PermissionReexport_IdentityRBACAuditRead(t *testing.T) {
	cases := []struct {
		sdkValue, pkgValue sdk.Permission
		want               string
	}{
		{sdk.PermissionUsersCreate, permission.UsersCreate, "users:create"},
		{sdk.PermissionUsersRead, permission.UsersRead, "users:read"},
		{sdk.PermissionUsersUpdate, permission.UsersUpdate, "users:update"},
		{sdk.PermissionUsersDelete, permission.UsersDelete, "users:delete"},
		{sdk.PermissionUsersList, permission.UsersList, "users:list"},
		{sdk.PermissionUsersEnable, permission.UsersEnable, "users:enable"},
		{sdk.PermissionUsersDisable, permission.UsersDisable, "users:disable"},
		{sdk.PermissionUsersGetByCertThumbprint, permission.UsersGetByCertThumbprint, "users:get_by_cert_thumbprint"},
		{sdk.PermissionUsersAddCertBinding, permission.UsersAddCertBinding, "users:add_cert_binding"},
		{sdk.PermissionUsersRemoveCertBinding, permission.UsersRemoveCertBinding, "users:remove_cert_binding"},
		{sdk.PermissionUsersInvite, permission.UsersInvite, "users:invite"},
		{sdk.PermissionRolesCreate, permission.RolesCreate, "roles:create"},
		{sdk.PermissionRolesRead, permission.RolesRead, "roles:read"},
		{sdk.PermissionRolesUpdate, permission.RolesUpdate, "roles:update"},
		{sdk.PermissionRolesDelete, permission.RolesDelete, "roles:delete"},
		{sdk.PermissionRolesList, permission.RolesList, "roles:list"},
		{sdk.PermissionRolesAssign, permission.RolesAssign, "roles:assign"},
		{sdk.PermissionRolesUnassign, permission.RolesUnassign, "roles:unassign"},
		{sdk.PermissionAuditRead, permission.AuditRead, "audit:read"},
		{sdk.PermissionAuditQuery, permission.AuditQuery, "audit:query"},
		{sdk.PermissionAuditStream, permission.AuditStream, "audit:stream"},
		{sdk.PermissionAuditDelete, permission.AuditDelete, "audit:delete"},
	}
	for _, tc := range cases {
		if tc.sdkValue != tc.pkgValue || string(tc.sdkValue) != tc.want {
			t.Errorf("sdk=%q pkg=%q, want %q", tc.sdkValue, tc.pkgValue, tc.want)
		}
		if !sdk.IsPermissionRegistered(tc.sdkValue) {
			t.Errorf("%q is not registered", tc.sdkValue)
		}
	}
}
