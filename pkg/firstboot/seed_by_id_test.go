// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package firstboot

import (
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// idOnlyResolver finds a role by id but never by name: a primary record
// whose name index is absent (#1911).
type idOnlyResolver struct {
	byID *role.Role
}

func (r *idOnlyResolver) GetRoleByName(context.Context, string, string) (*role.Role, error) {
	return nil, &role.RoleNotFoundError{}
}

func (r *idOnlyResolver) GetRole(_ context.Context, id string) (*role.Role, error) {
	if r.byID == nil || r.byID.ID != id {
		return nil, &role.RoleNotFoundError{ID: id}
	}
	cp := *r.byID
	return &cp, nil
}

func TestBuiltInRoleAlreadySeededWithin_ByID(t *testing.T) {
	want := role.BuiltInRoles(tenantid.System)[0]

	t.Run("the same role found by id is recognised", func(t *testing.T) {
		shrinkBuiltInRoleSeedRetry(t, time.Hour, time.Hour)
		resolver := &idOnlyResolver{byID: want}
		if !BuiltInRoleAlreadySeededWithin(context.Background(), resolver, tenantid.System, want) {
			t.Fatal("expected true when the canonical record is found by id")
		}
	})

	t.Run("a different definition under the id is refused", func(t *testing.T) {
		shrinkBuiltInRoleSeedRetry(t, 30*time.Millisecond, 5*time.Millisecond)
		other := *want
		other.Permissions = nil
		resolver := &idOnlyResolver{byID: &other}
		if BuiltInRoleAlreadySeededWithin(context.Background(), resolver, tenantid.System, want) {
			t.Fatal("expected false when the record under the id differs from the seed")
		}
	})

	t.Run("a name match still decides before the id", func(t *testing.T) {
		shrinkBuiltInRoleSeedRetry(t, time.Hour, time.Hour)
		roles := &fakeRoles{}
		roles.remember(role.Role{ID: "a-different-id", Name: want.Name, TenantID: want.TenantID, Permissions: want.Permissions, System: want.System})
		if BuiltInRoleAlreadySeededWithin(context.Background(), roles, tenantid.System, want) {
			t.Fatal("expected false when the name resolves to a different id")
		}
	})
}
