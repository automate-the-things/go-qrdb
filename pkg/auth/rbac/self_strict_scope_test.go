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
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ---------------------------------------------------------------------------
// ScopeSelfStrict — every tenant is its own boundary, the system tenant too
//
// The permission-package tests pin the SCOPE. These pin the AUTHORIZATION
// OUTCOME, which is the property that actually matters: escrow was ScopeSelf,
// whose system-tenant lift admitted a platform admin against every tenant, so
// an identity in the system tenant could recover ANY tenant's escrowed key
// material. That is the case below that would have passed before and must
// deny now.
// ---------------------------------------------------------------------------

// A system-tenant identity is admitted against its OWN tenant. This is the
// half ScopeTenantOnly gets wrong: it would deny the system tenant outright,
// and the system tenant legitimately escrows its own keys.
func TestAuthorize_SelfStrict_SystemIdentity_AdmittedForOwnTenant(t *testing.T) {
	svc := newMockRoleService(map[string][]permission.Permission{
		"admin": {permission.EscrowRecover},
	})
	authz := New(svc)
	sys := &auth.Identity{
		Subject:  "platform-admin",
		TenantID: tenantid.System,
		Roles:    []string{"admin"},
	}
	if err := authz.Authorize(ctxFor(tenantid.System), sys, "escrow", "recover"); err != nil {
		t.Fatalf("system identity must reach its OWN escrowed material: %v", err)
	}
}

// ...and DENIED against another tenant. Under ScopeSelf this passed.
func TestAuthorize_SelfStrict_SystemIdentity_DeniedForAnotherTenant(t *testing.T) {
	svc := newMockRoleService(map[string][]permission.Permission{
		"admin": {permission.EscrowRecover},
	})
	authz := New(svc)
	sys := &auth.Identity{
		Subject:  "platform-admin",
		TenantID: tenantid.System,
		Roles:    []string{"admin"},
	}
	err := authz.Authorize(ctxFor("acme"), sys, "escrow", "recover")
	if err == nil {
		t.Fatal("system identity must NOT recover another tenant's escrowed key material")
	}
	var denied *PermissionDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("expected *PermissionDeniedError, got %T: %v", err, err)
	}
}

// A tenant-local identity behaves as it always did: own tenant admits.
func TestAuthorize_SelfStrict_TenantIdentity_AdmittedForOwnTenant(t *testing.T) {
	svc := newMockRoleService(map[string][]permission.Permission{
		"admin": {permission.EscrowCreate},
	})
	authz := New(svc)
	id := &auth.Identity{Subject: "acme-admin", TenantID: "acme", Roles: []string{"admin"}}
	if err := authz.Authorize(ctxFor("acme"), id, "escrow", "create"); err != nil {
		t.Fatalf("tenant identity must reach its own tenant: %v", err)
	}
}

// ...and another tenant denies.
func TestAuthorize_SelfStrict_TenantIdentity_DeniedForAnotherTenant(t *testing.T) {
	svc := newMockRoleService(map[string][]permission.Permission{
		"admin": {permission.EscrowCreate},
	})
	authz := New(svc)
	id := &auth.Identity{Subject: "acme-admin", TenantID: "acme", Roles: []string{"admin"}}
	err := authz.Authorize(ctxFor("other"), id, "escrow", "create")
	if err == nil {
		t.Fatal("tenant identity must not cross into another tenant")
	}
	var denied *PermissionDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("expected *PermissionDeniedError, got %T: %v", err, err)
	}
}

// An identity with an EMPTY TenantID is system-scoped by omission
// (tenantid.IsSystem treats "" as system), so it must be confined the same
// way. This is the system identity a caller reaches without meaning to.
func TestAuthorize_SelfStrict_EmptyTenantIdentity_DeniedForAnotherTenant(t *testing.T) {
	svc := newMockRoleService(map[string][]permission.Permission{
		"admin": {permission.EscrowRecover},
	})
	authz := New(svc)
	id := &auth.Identity{Subject: "no-tenant", TenantID: "", Roles: []string{"admin"}}
	err := authz.Authorize(ctxFor("acme"), id, "escrow", "recover")
	if err == nil {
		t.Fatal("an identity with no tenant must not reach another tenant's escrowed material")
	}
	var denied *PermissionDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("expected *PermissionDeniedError, got %T: %v", err, err)
	}
}

// TestAuthorize_SelfStrict_DatabaseBarrier pins the authorization outcome for
// the database barrier permissions: a system-tenant identity reaches its own
// databases' barriers and is denied another tenant's. Under ScopeSelf the
// denied half passed.
func TestAuthorize_SelfStrict_DatabaseBarrier(t *testing.T) {
	for _, tc := range []struct {
		perm   permission.Permission
		action string
	}{
		{permission.DatabasesSeal, "seal"},
		{permission.DatabasesUnseal, "unseal"},
		{permission.DatabasesBarrierStatus, "barrier_status"},
	} {
		t.Run(tc.action, func(t *testing.T) {
			authz := New(newMockRoleService(map[string][]permission.Permission{
				"admin": {tc.perm},
			}))
			sys := &auth.Identity{
				Subject:  "platform-admin",
				TenantID: tenantid.System,
				Roles:    []string{"admin"},
			}
			if err := authz.Authorize(ctxFor(tenantid.System), sys, "databases", tc.action); err != nil {
				t.Fatalf("system identity must reach its own database barrier: %v", err)
			}
			err := authz.Authorize(ctxFor("acme"), sys, "databases", tc.action)
			var denied *PermissionDeniedError
			if !errors.As(err, &denied) {
				t.Fatalf("system identity on another tenant's database barrier: got %T: %v, want *PermissionDeniedError", err, err)
			}
		})
	}
}
