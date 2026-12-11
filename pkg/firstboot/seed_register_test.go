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
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// registerSystemRoles runs first boot's role step for the system tenant,
// creating through roles and verifying a collision through resolver (nil:
// through roles itself).
func registerSystemRoles(roles role.RoleServicer, resolver role.NameResolver) (bool, error) {
	deps := Dependencies{
		Roles:        roles,
		RoleResolver: resolver,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	return RegisterBuiltInRoles(context.Background(), deps, tenantid.System, &Result{})
}

// TestRegisterBuiltInRoles_NameIndexReadFaultFails: a re-run of first boot
// whose create collides with an existing built-in role, and whose
// verification read of that role's name index then faults, fails. The fault
// is not read as "already seeded", even though the role is there by id.
func TestRegisterBuiltInRoles_NameIndexReadFaultFails(t *testing.T) {
	shrinkBuiltInRoleSeedRetry(t, 30*time.Millisecond, 5*time.Millisecond)
	want := role.BuiltInRoles(tenantid.System)[0]
	roles, kv := seededRoleStore(t, want)
	// The resolver reads the same records as roles, but its reads of the
	// name index fault: create sees the collision, the verification cannot.
	resolver, err := role.NewStore(&faultingKV{MemoryKVStore: kv.MemoryKVStore, failPrefix: testRoleNameIndexPrefix})
	if err != nil {
		t.Fatalf("role.NewStore: %v", err)
	}

	_, err = registerSystemRoles(roles, resolver)
	var regErr *RolesRegistrationError
	if !errors.As(err, &regErr) || regErr.Role != want.Name || !errors.Is(err, errInjectedRead) {
		t.Fatalf("RegisterBuiltInRoles = %v, want a *RolesRegistrationError for %s carrying the injected read fault", err, want.Name)
	}
}

// TestRegisterBuiltInRoles_RepairsRoleFoundByID: a built-in role whose
// primary record committed without its name and tenant indexes (#1911) is
// repaired by the next first boot, and HoldsSystemRole then resolves it.
func TestRegisterBuiltInRoles_RepairsRoleFoundByID(t *testing.T) {
	shrinkBuiltInRoleSeedRetry(t, time.Hour, time.Hour)
	ctx := context.Background()
	var want *role.Role
	for _, r := range role.BuiltInRoles(tenantid.System) {
		if r.Name == role.RoleNameSO {
			want = r
		}
	}
	if want == nil {
		t.Fatalf("no built-in %s role", role.RoleNameSO)
	}
	roles, kv := seededRoleStore(t, want)
	dropIndexes(t, kv, want)

	if held, err := role.HoldsSystemRole(ctx, roles, tenantid.System, []string{want.ID}, role.RoleNameSO); held || err != nil {
		t.Fatalf("HoldsSystemRole before the repair = (%v, %v), want (false, nil)", held, err)
	}

	preexisting, err := registerSystemRoles(roles, nil)
	if err != nil {
		t.Fatalf("RegisterBuiltInRoles: %v", err)
	}
	if !preexisting {
		t.Fatal("RegisterBuiltInRoles reported no preexisting role, want the repaired one counted")
	}

	held, err := role.HoldsSystemRole(ctx, roles, tenantid.System, []string{want.ID}, role.RoleNameSO)
	if !held || err != nil {
		t.Fatalf("HoldsSystemRole after the repair = (%v, %v), want (true, nil)", held, err)
	}
}
