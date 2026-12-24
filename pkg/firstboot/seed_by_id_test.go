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
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	testRoleNameIndexPrefix = "__sys:role_idx/name/"
	testRolePrimaryPrefix   = "__sys:roles/id/"
	testRoleTenantPrefix    = "__sys:roles/tenant/"
)

var errInjectedRead = errors.New("injected read fault")

// faultingKV is a real in-memory KV whose Get fails for keys under
// failPrefix once failPrefix is set.
type faultingKV struct {
	*kvstore.MemoryKVStore
	failPrefix string
}

func (f *faultingKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.failPrefix != "" && strings.HasPrefix(key, f.failPrefix) {
		return nil, errInjectedRead
	}
	return f.MemoryKVStore.Get(ctx, key)
}

// seededRoleStore creates want through a real role store and returns the
// store with its KV.
func seededRoleStore(t *testing.T, want *role.Role) (role.RoleServicer, *faultingKV) {
	t.Helper()
	kv := &faultingKV{MemoryKVStore: kvstore.NewMemoryKVStore()}
	roles, err := role.NewStore(kv)
	if err != nil {
		t.Fatalf("role.NewStore: %v", err)
	}
	if _, err := roles.CreateRole(context.Background(), &role.CreateRoleRequest{
		ID: want.ID, Name: want.Name, TenantID: want.TenantID, Permissions: want.Permissions,
	}); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	return roles, kv
}

// dropIndexes removes want's name and tenant index entries, leaving the
// primary record: the state an ambiguous create leaves behind (#1911).
func dropIndexes(t *testing.T, kv *faultingKV, want *role.Role) {
	t.Helper()
	ctx := context.Background()
	for _, key := range []string{
		testRoleNameIndexPrefix + want.TenantID + "/" + want.Name,
		testRoleTenantPrefix + want.TenantID + "/" + want.ID,
	} {
		if err := kv.MemoryKVStore.Delete(ctx, key); err != nil {
			t.Fatalf("Delete(%s): %v", key, err)
		}
	}
}

func TestBuiltInRoleAlreadySeededWithin_ByID(t *testing.T) {
	want := role.BuiltInRoles(tenantid.System)[0]
	ctx := context.Background()

	t.Run("a read fault on the name lookup is an error", func(t *testing.T) {
		shrinkBuiltInRoleSeedRetry(t, time.Hour, time.Hour)
		roles, kv := seededRoleStore(t, want)
		kv.failPrefix = testRoleNameIndexPrefix
		seeded, err := BuiltInRoleAlreadySeededWithin(ctx, roles, tenantid.System, want)
		if seeded || !errors.Is(err, errInjectedRead) {
			t.Fatalf("got (%v, %v), want (false, the injected read fault)", seeded, err)
		}
	})

	t.Run("a read fault on the by-id lookup is an error", func(t *testing.T) {
		shrinkBuiltInRoleSeedRetry(t, time.Hour, time.Hour)
		roles, kv := seededRoleStore(t, want)
		dropIndexes(t, kv, want)
		kv.failPrefix = testRolePrimaryPrefix
		seeded, err := BuiltInRoleAlreadySeededWithin(ctx, roles, tenantid.System, want)
		if seeded || !errors.Is(err, errInjectedRead) {
			t.Fatalf("got (%v, %v), want (false, the injected read fault)", seeded, err)
		}
	})

	t.Run("a role found by id without its indexes is repaired", func(t *testing.T) {
		shrinkBuiltInRoleSeedRetry(t, time.Hour, time.Hour)
		roles, kv := seededRoleStore(t, want)
		dropIndexes(t, kv, want)
		seeded, err := BuiltInRoleAlreadySeededWithin(ctx, roles, tenantid.System, want)
		if !seeded || err != nil {
			t.Fatalf("got (%v, %v), want (true, nil)", seeded, err)
		}
		got, err := roles.GetRoleByName(ctx, tenantid.System, want.Name)
		if err != nil || got.ID != want.ID {
			t.Fatalf("GetRoleByName after the repair = (%+v, %v), want id %s", got, err, want.ID)
		}
		tk, err := kv.Get(ctx, testRoleTenantPrefix+want.TenantID+"/"+want.ID)
		if err != nil || string(tk) != want.ID {
			t.Fatalf("tenant index after the repair = (%q, %v), want %q", tk, err, want.ID)
		}
	})

	t.Run("a name index held by another id is an error", func(t *testing.T) {
		shrinkBuiltInRoleSeedRetry(t, time.Hour, time.Hour)
		roles, kv := seededRoleStore(t, want)
		dropIndexes(t, kv, want)
		if err := kv.Put(ctx, testRoleNameIndexPrefix+want.TenantID+"/"+want.Name, []byte("another-id")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		seeded, err := BuiltInRoleAlreadySeededWithin(ctx, roles, tenantid.System, want)
		var nameExists *role.RoleNameExistsError
		if seeded || !errors.As(err, &nameExists) {
			t.Fatalf("got (%v, %v), want (false, *role.RoleNameExistsError)", seeded, err)
		}
	})

	t.Run("a different definition under the id is refused and not repaired", func(t *testing.T) {
		shrinkBuiltInRoleSeedRetry(t, 30*time.Millisecond, 5*time.Millisecond)
		roles, kv := seededRoleStore(t, want)
		dropIndexes(t, kv, want)
		other := *want
		other.Permissions = nil
		seeded, err := BuiltInRoleAlreadySeededWithin(ctx, roles, tenantid.System, &other)
		if seeded || err != nil {
			t.Fatalf("got (%v, %v), want (false, nil)", seeded, err)
		}
		var notFound *role.RoleNotFoundError
		if _, err := roles.GetRoleByName(ctx, tenantid.System, want.Name); !errors.As(err, &notFound) {
			t.Fatalf("GetRoleByName = %v, want not found: a mismatched record must not be repaired", err)
		}
	})

	t.Run("a name match still decides before the id", func(t *testing.T) {
		shrinkBuiltInRoleSeedRetry(t, time.Hour, time.Hour)
		roles := &fakeRoles{}
		roles.remember(role.Role{ID: "a-different-id", Name: want.Name, TenantID: want.TenantID, Permissions: want.Permissions, System: want.System})
		if seeded, err := BuiltInRoleAlreadySeededWithin(ctx, roles, tenantid.System, want); seeded || err != nil {
			t.Fatalf("got (%v, %v), want (false, nil) when the name resolves to a different id", seeded, err)
		}
	})
}
