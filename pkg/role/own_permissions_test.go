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
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// tenantRoutedResolver is a RoleServicer double that resolves a role ID in
// the CONTEXT tenant, the way routingRoleService.ResolvePermissions routes:
// grants[tenant][roleID] is what that role grants in that tenant. Every
// other RoleServicer method is the nil embedded interface and panics if
// called.
type tenantRoutedResolver struct {
	RoleServicer
	grants  map[string]map[string][]permission.Permission
	err     error
	tenants []string
}

func (r *tenantRoutedResolver) ResolvePermissions(ctx context.Context, roleIDs []string) ([]permission.Permission, error) {
	tid := tenant.FromContext(ctx)
	r.tenants = append(r.tenants, tid)
	if r.err != nil {
		return nil, r.err
	}
	var out []permission.Permission
	for _, id := range roleIDs {
		out = append(out, r.grants[tid][id]...)
	}
	return out, nil
}

func ownCtx(tenantID string, roles ...string) context.Context {
	return auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice", TenantID: tenantID, Roles: roles})
}

// TestListOwnPermissions_StrictSystemSOListsReconcileAll: the strict system
// SO lists the strict-only SO grants Authorize extends to it; the standard
// posture and a tenant SO do not (Codex P1 on #1579).
func TestListOwnPermissions_StrictSystemSOListsReconcileAll(t *testing.T) {
	sysSO := SystemRoleID(tenantid.System, RoleNameSO)
	acmeSO := SystemRoleID("acme", RoleNameSO)
	svc := &tenantRoutedResolver{grants: map[string]map[string][]permission.Permission{
		tenantid.System: {sysSO: {permission.RolesRead}},
		"acme":          {acmeSO: {permission.RolesRead}},
	}}
	names := func(ctx context.Context, strict bool) []string {
		t.Helper()
		got, err := ListOwnPermissions(ctx, svc, strict)
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, len(got))
		for i, p := range got {
			out[i] = p.Name
		}
		return out
	}
	if got, want := names(ownCtx(tenantid.System, sysSO), true), []string{"roles:read", "roles:reconcile_all"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("strict system SO lists %v, want %v", got, want)
	}
	if got, want := names(ownCtx(tenantid.System, sysSO), false), []string{"roles:read"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("standard system SO lists %v, want %v", got, want)
	}
	if got, want := names(ownCtx("acme", acmeSO), true), []string{"roles:read"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("strict acme SO lists %v, want %v", got, want)
	}
}

func names(infos []PermissionInfo) []string {
	out := make([]string, len(infos))
	for i, info := range infos {
		out[i] = info.Name
	}
	return out
}

func TestListOwnPermissions_ReturnsTheCallersOwnGrantsWithScope(t *testing.T) {
	svc := &tenantRoutedResolver{grants: map[string]map[string][]permission.Permission{
		"acme": {"reader": {permission.KVGet, permission.RolesRead}, "other": {permission.KVPut}},
	}}
	got, err := ListOwnPermissions(ownCtx("acme", "reader"), svc, false)
	if err != nil {
		t.Fatalf("ListOwnPermissions: %v", err)
	}
	if want := []string{"kv:get", "roles:read"}; !reflect.DeepEqual(names(got), want) {
		t.Fatalf("names = %v, want %v (only the caller's own role's grants, sorted)", names(got), want)
	}
	for _, info := range got {
		scope, err := permission.LookupScope(permission.Permission(info.Name))
		if err != nil {
			t.Fatalf("LookupScope(%s): %v", info.Name, err)
		}
		if info.Scope != scope.String() || info.Resource+":"+info.Action != info.Name {
			t.Errorf("info = %+v, want scope %q and resource:action matching the name", info, scope)
		}
	}
}

func TestListOwnPermissions_NeverResolvesInAnotherTenant(t *testing.T) {
	svc := &tenantRoutedResolver{grants: map[string]map[string][]permission.Permission{
		"acme":   {"r1": {permission.KVGet}},
		"globex": {"r1": {permission.KVPut, permission.KVDelete}},
	}}
	// The request targets globex; the caller is acme's. The resolve must
	// run in acme, so globex's same-id role contributes nothing.
	ctx := tenant.WithTenantID(ownCtx("acme", "r1"), "globex")
	got, err := ListOwnPermissions(ctx, svc, false)
	if err != nil {
		t.Fatalf("ListOwnPermissions: %v", err)
	}
	if want := []string{"kv:get"}; !reflect.DeepEqual(names(got), want) {
		t.Fatalf("names = %v, want %v: another tenant's grants were returned", names(got), want)
	}
	if want := []string{"acme"}; !reflect.DeepEqual(svc.tenants, want) {
		t.Fatalf("resolved in tenants %v, want %v", svc.tenants, want)
	}
}

func TestListOwnPermissions_RefusesAnUnauthenticatedCaller(t *testing.T) {
	svc := &tenantRoutedResolver{}
	cases := map[string]context.Context{
		"no identity":  context.Background(),
		"no subject":   auth.WithIdentity(context.Background(), &auth.Identity{TenantID: "acme"}),
		"no tenant id": auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice"}),
	}
	for name, ctx := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ListOwnPermissions(ctx, svc, false)
			if !errors.Is(err, auth.ErrUnauthenticated) {
				t.Fatalf("err = %v, want auth.ErrUnauthenticated", err)
			}
		})
	}
	if len(svc.tenants) != 0 {
		t.Fatalf("an unauthenticated caller reached the role service (%v)", svc.tenants)
	}
}

func TestListOwnPermissions_ExpandsWildcardGrants(t *testing.T) {
	svc := &tenantRoutedResolver{grants: map[string]map[string][]permission.Permission{
		"acme": {"kvadmin": {"kv:*", permission.KVGet}},
	}}
	got, err := ListOwnPermissions(ownCtx("acme", "kvadmin"), svc, false)
	if err != nil {
		t.Fatalf("ListOwnPermissions: %v", err)
	}
	members := permission.Expand("kv:*")
	if len(members) < 2 || len(got) != len(members) {
		t.Fatalf("got %d permissions, want the %d registered kv members (deduplicated)", len(got), len(members))
	}
	for _, info := range got {
		if info.Name == "kv:*" {
			t.Fatalf("a wildcard was projected as a permission: %+v", info)
		}
	}
}

func TestListOwnPermissions_PropagatesErrors(t *testing.T) {
	boom := errors.New("store down")
	if _, err := ListOwnPermissions(ownCtx("acme", "r"), &tenantRoutedResolver{err: boom}, false); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the resolve error", err)
	}
	var sr *ServiceRequiredError
	if _, err := ListOwnPermissions(ownCtx("acme", "r"), nil, false); !errors.As(err, &sr) {
		t.Fatalf("err = %v, want *ServiceRequiredError", err)
	}
}

func TestEffectivePermissions_DeduplicatesAndSorts(t *testing.T) {
	svc := &tenantRoutedResolver{grants: map[string]map[string][]permission.Permission{
		"acme": {"a": {permission.RolesRead, permission.KVGet}, "b": {permission.KVGet}},
	}}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	got, err := EffectivePermissions(ctx, svc, []string{"a", "b"})
	if err != nil {
		t.Fatalf("EffectivePermissions: %v", err)
	}
	if want := []permission.Permission{permission.KVGet, permission.RolesRead}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	empty, err := EffectivePermissions(ctx, svc, nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("no roles: got %v, %v; want an empty set", empty, err)
	}
}
