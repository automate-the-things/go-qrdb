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

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// usersCreatorAuthorizer returns an authorizer where acme has a custom role
// carrying users:create alone, and that role's ID.
func usersCreatorAuthorizer(t *testing.T) (*RBACAuthorizer, string) {
	t.Helper()
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme", "globex")
	id := authtest.CustomRole(t, roles, "acme", "users-creator", permission.UsersCreate)
	return New(roles), id
}

// TestAuthorize_ImpliedGrant_UsersCreateReadsCapabilities checks a role
// holding users:create alone is granted admin:capabilities in its own tenant
// (internal/impliedgrant), so the SDK can read the capability report before a
// pending-TTL create.
func TestAuthorize_ImpliedGrant_UsersCreateReadsCapabilities(t *testing.T) {
	a, roleID := usersCreatorAuthorizer(t)
	id := &auth.Identity{Subject: "dana", TenantID: "acme", Roles: []string{roleID}}
	if err := authorizeAs(a, id, "acme", permission.AdminCapabilities); err != nil {
		t.Fatalf("users-creator@acme admin:capabilities on acme: %v", err)
	}
}

// TestAuthorize_ImpliedGrant_ConfinedToOwnTenant checks the implied grant
// does not open another tenant.
func TestAuthorize_ImpliedGrant_ConfinedToOwnTenant(t *testing.T) {
	a, roleID := usersCreatorAuthorizer(t)
	id := &auth.Identity{Subject: "dana", TenantID: "acme", Roles: []string{roleID}}
	var denied *PermissionDeniedError
	if err := authorizeAs(a, id, "globex", permission.AdminCapabilities); !errors.As(err, &denied) {
		t.Fatalf("users-creator@acme admin:capabilities on globex: got %v, want *PermissionDeniedError", err)
	}
}

// TestAuthorize_ImpliedGrant_OnlyTheImpliedPermission checks the implied
// grant adds admin:capabilities alone, not other admin permissions.
func TestAuthorize_ImpliedGrant_OnlyTheImpliedPermission(t *testing.T) {
	a, roleID := usersCreatorAuthorizer(t)
	id := &auth.Identity{Subject: "dana", TenantID: "acme", Roles: []string{roleID}}
	for _, perm := range []permission.Permission{permission.UsersDelete, permission.UsersUpdate} {
		var denied *PermissionDeniedError
		if err := authorizeAs(a, id, "acme", perm); !errors.As(err, &denied) {
			t.Errorf("users-creator@acme %s on acme: got %v, want *PermissionDeniedError", perm, err)
		}
	}
}

// TestAuthorize_ImpliedGrant_ScopeTokenEarnsNothing checks a scope-only
// token carrying users:create is not granted admin:capabilities: the implied
// grant applies to role-resolved permissions only.
func TestAuthorize_ImpliedGrant_ScopeTokenEarnsNothing(t *testing.T) {
	a, _ := usersCreatorAuthorizer(t)
	id := &auth.Identity{
		Subject:          "svc",
		TenantID:         "acme",
		ScopePermissions: []string{string(permission.UsersCreate)},
	}
	if err := authorizeAs(a, id, "acme", permission.UsersCreate); err != nil {
		t.Fatalf("scope token users:create on acme: %v", err)
	}
	var denied *PermissionDeniedError
	if err := authorizeAs(a, id, "acme", permission.AdminCapabilities); !errors.As(err, &denied) {
		t.Fatalf("scope token admin:capabilities on acme: got %v, want *PermissionDeniedError", err)
	}
}
