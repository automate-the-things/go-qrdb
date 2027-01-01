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

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// iamReadPerms are the tenant-local IAM reads with a :cross sibling.
var iamReadPerms = []permission.Permission{
	permission.TenantsRead,
	permission.RolesRead, permission.RolesList,
	permission.UsersRead, permission.UsersList,
}

// The system admin holds every :cross sibling, so a read or list naming
// another tenant is admitted and the returned context carries that tenant.
func TestAuthorizeCrossTenantRead_SystemAdminRetargets(t *testing.T) {
	m := builtInMiddleware(t, WithIsolationPolicyReader(operatorAccess()))
	ctx := as(authtest.AdminIdentity(tenantid.System, "root"))
	for _, perm := range iamReadPerms {
		got, err := m.AuthorizeCrossTenantRead(ctx, "acme", perm)
		if err != nil {
			t.Fatalf("%s: system admin refused: %v", perm, err)
		}
		if tid := tenant.FromContext(got); tid != "acme" {
			t.Fatalf("%s: context tenant = %q, want acme", perm, tid)
		}
	}
}

// A tenant admin naming ANOTHER tenant is refused on every one of the four.
func TestAuthorizeCrossTenantRead_TenantAdminRefusedForOtherTenant(t *testing.T) {
	m := builtInMiddleware(t)
	ctx := as(authtest.AdminIdentity("acme", "acme-admin"))
	for _, perm := range iamReadPerms {
		if _, err := m.AuthorizeCrossTenantRead(ctx, "globex", perm); err == nil {
			t.Fatalf("%s: acme admin admitted to globex", perm)
		} else if ClassifyAuthError(err) != AuthFailureUnauthorized {
			t.Fatalf("%s: refusal = %v, want an authorization failure", perm, err)
		}
	}
}

// A tenant admin's own tenant, named or not, is unchanged: ctx comes back
// as it was and nothing is decided.
func TestAuthorizeCrossTenantRead_OwnTenantUnchanged(t *testing.T) {
	m := builtInMiddleware(t)
	ctx := as(authtest.AdminIdentity("acme", "acme-admin"))
	for _, target := range []string{"", "acme"} {
		for _, perm := range iamReadPerms {
			got, err := m.AuthorizeCrossTenantRead(ctx, target, perm)
			if err != nil {
				t.Fatalf("%s target %q: refused: %v", perm, target, err)
			}
			if got != ctx {
				t.Fatalf("%s target %q: context was replaced", perm, target)
			}
		}
	}
}

// A permission with no :cross sibling (a write) is never retargeted, even
// for the system admin: there is no cross-tenant create, update or delete.
func TestAuthorizeCrossTenantRead_WriteHasNoCrossSibling(t *testing.T) {
	m := builtInMiddleware(t)
	ctx := as(authtest.AdminIdentity(tenantid.System, "root"))
	for _, perm := range []permission.Permission{
		permission.RolesCreate, permission.RolesUpdate, permission.RolesDelete,
		permission.UsersCreate, permission.UsersUpdate, permission.UsersDelete,
	} {
		_, err := m.AuthorizeCrossTenantRead(ctx, "acme", perm)
		var denied *tenant.CrossTenantDeniedError
		if !errors.As(err, &denied) {
			t.Fatalf("%s: err = %v, want *tenant.CrossTenantDeniedError", perm, err)
		}
	}
}

func TestAuthorizeCrossTenantRead_NoIdentityAndNilMiddleware(t *testing.T) {
	m := builtInMiddleware(t)
	if _, err := m.AuthorizeCrossTenantRead(context.Background(), "acme", permission.RolesList); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("no identity: err = %v, want auth.ErrUnauthenticated", err)
	}
	var nilMW *AuthMiddleware
	ctx := context.Background()
	got, err := nilMW.AuthorizeCrossTenantRead(ctx, "acme", permission.RolesList)
	if err != nil || got != ctx {
		t.Fatalf("nil middleware: (%v, %v), want ctx unchanged and nil", got, err)
	}
}
