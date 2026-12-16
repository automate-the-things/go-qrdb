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

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func heldBy(perms ...permission.Permission) func(permission.Permission) bool {
	set := make(map[permission.Permission]struct{}, len(perms))
	for _, p := range perms {
		set[p] = struct{}{}
	}
	return func(p permission.Permission) bool { return permission.Granted(set, p) }
}

// users:create implies admin:capabilities, and nothing else implies
// anything: the grant is one-way and confined to that one permission.
func TestImpliedGrants(t *testing.T) {
	if got := ImpliedGrants(heldBy(permission.UsersCreate)); !slices.Equal(got, []permission.Permission{permission.AdminCapabilities}) {
		t.Fatalf("users:create implies %v; want [admin:capabilities]", got)
	}
	if got := ImpliedGrants(heldBy(permission.Permission("users:*"))); !slices.Equal(got, []permission.Permission{permission.AdminCapabilities}) {
		t.Fatalf("users:* implies %v; want [admin:capabilities]", got)
	}
	for _, held := range [][]permission.Permission{
		nil,
		{permission.AdminCapabilities},
		{permission.UsersCreate, permission.AdminCapabilities},
		{permission.UsersRead, permission.UsersDelete, permission.AdminStatus},
	} {
		if got := ImpliedGrants(heldBy(held...)); got != nil {
			t.Fatalf("%v implies %v; want nothing", held, got)
		}
	}
}

// The returned slice is the caller's: changing it does not change what the
// next call grants.
func TestImpliedGrants_ReturnsAFreshSlice(t *testing.T) {
	got := ImpliedGrants(heldBy(permission.UsersCreate))
	got[0] = permission.Permission("*:*")
	if again := ImpliedGrants(heldBy(permission.UsersCreate)); !slices.Equal(again, []permission.Permission{permission.AdminCapabilities}) {
		t.Fatalf("after the caller changed its slice, users:create implies %v", again)
	}
}

// The effective-permissions listing shows the implied grant Authorize
// extends, so a users:create provisioner sees it may read the capability
// report.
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
