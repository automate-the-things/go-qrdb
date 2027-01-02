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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The probe permissions of this file: one reserved for a service principal of
// its own, one beside it that is not.
const (
	reservedProbe       permission.Permission = "rbac_reserved_probe:act"
	reservedProbeBeside permission.Permission = "rbac_reserved_probe:read"
	reservedProbeHolder                       = "rbac-probe-service"
)

func init() {
	permission.Register(reservedProbe, reservedProbeBeside)
	permission.RegisterScope(permission.ScopeSelf, reservedProbe, reservedProbeBeside)
	permission.ReserveFor(reservedProbeHolder, reservedProbe)
}

// authorizeProbe asks a for p as id, in id's own tenant.
func authorizeProbe(a *RBACAuthorizer, id *auth.Identity, p permission.Permission) error {
	ctx := tenant.WithTenantID(context.Background(), id.TenantID)
	return a.Authorize(ctx, id, permission.Resource(p), permission.Action(p))
}

func wantReservedDenied(t *testing.T, err error) {
	t.Helper()
	var denied *PermissionDeniedError
	if !errors.As(err, &denied) || !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("err = %v, want a *PermissionDeniedError that is auth.ErrUnauthorized", err)
	}
}

func TestAuthorize_ReservedPermissionOnlyForItsHolder(t *testing.T) {
	a := New(newMockRoleService(nil))
	both := []string{reservedProbe.String(), reservedProbeBeside.String()}

	if err := authorizeProbe(a, auth.NewServicePrincipal(reservedProbeHolder, tenantid.System, both), reservedProbe); err != nil {
		t.Fatalf("the holder is refused its permission: %v", err)
	}

	for name, id := range map[string]*auth.Identity{
		"another service principal":   auth.NewServicePrincipal("other-service", tenantid.System, both),
		"the holder's name, a tenant": auth.NewServicePrincipal(reservedProbeHolder, "acme", both),
		"a tenant service ceremony":   auth.NewTenantServiceCeremony(reservedProbeHolder, tenantid.System, both),
		"the subject without the mark": {
			Subject: auth.ServicePrincipalSubjectPrefix + reservedProbeHolder, TenantID: tenantid.System, ScopePermissions: both},
		"the mark without the subject": {
			Subject: "alice", TenantID: tenantid.System, ScopePermissions: both,
			Metadata: map[string]string{auth.ServicePrincipalMetadataKey: reservedProbeHolder}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := authorizeProbe(a, id, reservedProbeBeside); err != nil {
				t.Fatalf("precondition: refused the permission beside the reserved one: %v", err)
			}
			wantReservedDenied(t, authorizeProbe(a, id, reservedProbe))
		})
	}

	t.Run("the holder not given it by name", func(t *testing.T) {
		for _, given := range [][]string{nil, {"rbac_reserved_probe:*"}, {"*:*"}} {
			wantReservedDenied(t, authorizeProbe(a, auth.NewServicePrincipal(reservedProbeHolder, tenantid.System, given), reservedProbe))
		}
	})
	t.Run("no identity", func(t *testing.T) {
		err := a.Authorize(context.Background(), nil, permission.Resource(reservedProbe), permission.Action(reservedProbe))
		if !errors.Is(err, auth.ErrUnauthenticated) {
			t.Fatalf("err = %v, want auth.ErrUnauthenticated", err)
		}
	})
	t.Run("the holder outside the permission's scope", func(t *testing.T) {
		ctx := tenant.WithTenantID(context.Background(), "acme")
		id := auth.NewServicePrincipal(reservedProbeHolder, tenantid.System, both)
		wantReservedDenied(t, a.Authorize(ctx, id, permission.Resource(reservedProbe), permission.Action(reservedProbe)))
	})
}

func TestAuthorize_StoredRoleWithAReservedPermissionIsHarmless(t *testing.T) {
	a := New(newMockRoleService(map[string][]permission.Permission{
		"earlier": {reservedProbe, reservedProbeBeside},
		"wide":    {"*:*"},
	}))
	for name, id := range map[string]*auth.Identity{
		"a role that names it":       {Subject: "alice", TenantID: "acme", Roles: []string{"earlier"}},
		"a wildcard over it":         {Subject: "bob", TenantID: "acme", Roles: []string{"wide"}},
		"the same in the system":     {Subject: "carol", TenantID: tenantid.System, Roles: []string{"earlier"}},
		"a role binding that has it": {Subject: "dave", TenantID: "acme", RoleBindings: []auth.RoleBinding{{RoleID: "earlier", TenantID: "acme"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := authorizeProbe(a, id, reservedProbeBeside); err != nil {
				t.Fatalf("the rest of the role is refused: %v", err)
			}
			wantReservedDenied(t, authorizeProbe(a, id, reservedProbe))
		})
	}
}

func TestAuthorize_TokenScopeCarriesNoReservedPermission(t *testing.T) {
	a := New(newMockRoleService(nil))
	scope := []string{reservedProbe.String(), reservedProbeBeside.String()}
	// The middleware gives a delegated identity the permissions of its
	// delegation's scope, as done here.
	delegated := authtest.NewDelegation(t, delegation.Grant{
		Tenant: "acme", Principal: reservedProbeHolder, Scope: scope,
	}).Identity(t)
	delegated.ScopePermissions = scope
	for name, id := range map[string]*auth.Identity{
		"platform token":           {Subject: "alice", TenantID: tenantid.System, ScopePermissions: scope},
		"delegation to the holder": delegated,
	} {
		t.Run(name, func(t *testing.T) {
			if err := authorizeProbe(a, id, reservedProbeBeside); err != nil {
				t.Fatalf("the rest of the scope is refused: %v", err)
			}
			wantReservedDenied(t, authorizeProbe(a, id, reservedProbe))
		})
	}
}
