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

package role

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// The probe permissions of this file: one reserved for a service principal of
// its own, one beside it that is not.
const (
	reservedProbe       permission.Permission = "role_reserved_probe:act"
	reservedProbeBeside permission.Permission = "role_reserved_probe:read"
	reservedProbeHolder                       = "role-probe-service"
)

func init() {
	permission.Register(reservedProbe, reservedProbeBeside)
	permission.RegisterScope(permission.ScopeSelf, reservedProbe, reservedProbeBeside)
	permission.ReserveFor(reservedProbeHolder, reservedProbe)
}

func wantReserved(t *testing.T, err error) {
	t.Helper()
	var refused *ReservedPermissionError
	if !errors.As(err, &refused) {
		t.Fatalf("err = %v, want *ReservedPermissionError", err)
	}
	if refused.Permission != reservedProbe.String() || refused.Holder != reservedProbeHolder {
		t.Fatalf("refusal = %+v, want %s reserved for %s", refused, reservedProbe, reservedProbeHolder)
	}
	for _, part := range []string{refused.Permission, refused.Holder} {
		if !strings.Contains(refused.Error(), part) {
			t.Errorf("message %q does not name %q", refused.Error(), part)
		}
	}
}

// guardedStores returns a role store bare and behind the grant guard, whose
// authorizer grants the caller even the reserved permission.
func guardedStores(t *testing.T) map[string]RoleServicer {
	t.Helper()
	guarded := newTestStore(t)
	return map[string]RoleServicer{
		"store": newTestStore(t),
		"guard": NewGrantGuard(guarded, holding("acme", permission.KVGet, permission.KVPut, reservedProbe, reservedProbeBeside)),
	}
}

func TestCreateRole_RefusesAReservedPermission(t *testing.T) {
	for name, svc := range guardedStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := principal("acme")
			_, err := svc.CreateRole(ctx, &CreateRoleRequest{
				Name: "takes-it", TenantID: "acme", Permissions: []permission.Permission{permission.KVGet, reservedProbe},
			})
			wantReserved(t, err)
			if r, _ := svc.GetRoleByName(ctx, "acme", "takes-it"); r != nil {
				t.Fatal("the refused role was created")
			}
		})
	}
}

func TestUpdateRole_RefusesAReservedPermission(t *testing.T) {
	for name, svc := range guardedStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := principal("acme")
			created, err := svc.CreateRole(ctx, &CreateRoleRequest{
				Name: "editor", TenantID: "acme", Permissions: []permission.Permission{permission.KVGet},
			})
			if err != nil {
				t.Fatalf("CreateRole = %v", err)
			}
			_, err = svc.UpdateRole(ctx, &UpdateRoleRequest{
				ID: created.ID, Permissions: []permission.Permission{permission.KVGet, reservedProbe},
			})
			wantReserved(t, err)
			got, err := svc.GetRole(ctx, created.ID)
			if err != nil || !slices.Equal(got.Permissions, []permission.Permission{permission.KVGet}) {
				t.Fatalf("role after a refused update = %+v, %v", got, err)
			}
		})
	}
}

// A caller that holds all the wildcard expands to, and not the reserved
// permission, may create the role; the role does not include it.
func TestCreateRole_WildcardOverAReservedPermissionIsAcceptedWithoutIt(t *testing.T) {
	g := NewGrantGuard(newTestStore(t), holding("acme", reservedProbeBeside))
	r, err := g.CreateRole(principal("acme"), &CreateRoleRequest{
		Name: "wide", TenantID: "acme", Permissions: []permission.Permission{"role_reserved_probe:*"},
	})
	if err != nil {
		t.Fatalf("CreateRole(wildcard over a reserved permission) = %v", err)
	}
	if got := permission.ExpandAll(r.Permissions); !slices.Equal(got, []permission.Permission{reservedProbeBeside}) {
		t.Fatalf("the role expands to %v, want [%s]", got, reservedProbeBeside)
	}
}

func TestOwnerRole_HoldsNoReservedPermission(t *testing.T) {
	perms := OwnerRole("acme").Permissions
	if slices.Contains(perms, reservedProbe) {
		t.Errorf("the Owner role holds the reserved %s", reservedProbe)
	}
	if !slices.Contains(perms, reservedProbeBeside) {
		t.Errorf("the Owner role does not hold %s, which is not reserved", reservedProbeBeside)
	}
}

// A stored role that names a reserved permission, which no verb of this build
// writes, cannot be assigned: not by a caller the authorizer grants it to, nor
// where no caller or no authorizer is there to check.
func TestValidateAssignable_RefusesARoleWithAReservedPermission(t *testing.T) {
	stored := &storedRoleService{RoleServicer: newTestStore(t), stored: &Role{
		ID: "earlier", Name: "earlier", TenantID: "acme",
		Permissions: []permission.Permission{permission.KVGet, reservedProbe},
	}}
	authz := holding("acme", permission.KVGet, reservedProbe)
	wantReserved(t, ValidateAssignable(principal("acme"), stored, authz, "earlier", "acme"))
	wantReserved(t, ValidateSelfAssignable(principal("acme"), stored, authz, "earlier", "acme"))
	wantReserved(t, ValidateAssignable(context.Background(), stored, authz, "earlier", "acme"))
	wantReserved(t, ValidateAssignable(principal("acme"), stored, nil, "earlier", "acme"))
}

// storedRoleService answers GetRole with one role, as a store written by
// another build would.
type storedRoleService struct {
	RoleServicer
	stored *Role
}

func (s *storedRoleService) GetRole(context.Context, string) (*Role, error) { return s.stored, nil }
