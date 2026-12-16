// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package role

import (
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The effective-permissions listing shows the implied grant Authorize
// extends (pkg/internal/impliedgrant), so a users:create provisioner sees it may
// read the capability report.
func TestEffectivePermissions_ListsImpliedGrants(t *testing.T) {
	svc := &tenantRoutedResolver{grants: map[string]map[string][]permission.Permission{
		"acme": {"prov": {permission.UsersCreate}, "reader": {permission.UsersRead}},
	}}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	got, err := EffectivePermissions(ctx, svc, []string{"prov"})
	if err != nil {
		t.Fatalf("EffectivePermissions: %v", err)
	}
	if want := []permission.Permission{permission.AdminCapabilities, permission.UsersCreate}; !slices.Equal(got, want) {
		t.Fatalf("users:create lists %v; want %v", got, want)
	}
	got, err = EffectivePermissions(ctx, svc, []string{"reader"})
	if err != nil {
		t.Fatalf("EffectivePermissions: %v", err)
	}
	if want := []permission.Permission{permission.UsersRead}; !slices.Equal(got, want) {
		t.Fatalf("users:read lists %v; want %v", got, want)
	}

	listed, err := ListOwnPermissions(ownCtx("acme", "prov"), svc, false)
	if err != nil {
		t.Fatalf("ListOwnPermissions: %v", err)
	}
	if !slices.ContainsFunc(listed, func(p PermissionInfo) bool { return p.Name == string(permission.AdminCapabilities) }) {
		t.Fatalf("ListOwnPermissions for users:create = %v; want admin:capabilities listed", listed)
	}
}

// A caller holding the provisioner role only through a RoleBinding in its
// own tenant lists what Authorize grants it: users:create and the
// admin:capabilities it implies (docs/SPEC.md rbac-list-own-permissions). A
// binding in another tenant is not resolved in the caller's own listing.
func TestListOwnPermissions_ResolvesOwnTenantBindings(t *testing.T) {
	svc := &tenantRoutedResolver{grants: map[string]map[string][]permission.Permission{
		"acme":  {"prov": {permission.UsersCreate}},
		"other": {"reader": {permission.UsersRead}},
	}}
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{
		Subject:  "alice",
		TenantID: "acme",
		RoleBindings: []auth.RoleBinding{
			{RoleID: "prov", TenantID: "acme"},
			{RoleID: "reader", TenantID: "other"},
		},
	})
	listed, err := ListOwnPermissions(ctx, svc, false)
	if err != nil {
		t.Fatalf("ListOwnPermissions: %v", err)
	}
	got := make([]string, len(listed))
	for i, p := range listed {
		got[i] = p.Name
	}
	if want := []string{string(permission.AdminCapabilities), string(permission.UsersCreate)}; !slices.Equal(got, want) {
		t.Fatalf("binding-only provisioner lists %v; want %v", got, want)
	}
}
