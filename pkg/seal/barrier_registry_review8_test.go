// Copyright (c) 2025 Jeremy Hahn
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

package seal

import (
	"context"
	"errors"
	"testing"
)

// A second volume registration of a registered tenant -- one a migration
// may be running under -- is refused before the tenant's journal recovery
// runs, so it can neither delete the live migration's staging key nor swap
// its directories (#2615 review 8, finding 2).
func TestRegisterVolumeTenant_DuplicateRunsNoRecovery(t *testing.T) {
	parallelUnderFIPS(t)
	reg, _, _ := newPooledRegistryUnsealed(t)
	ctx := context.Background()
	reserveVolumeTenant(t, reg, "vol-dup")
	if _, _, err := reg.RegisterVolumeTenant(ctx, "vol-dup", true); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	calls := 0
	reg.Attach(WithMigrationRecoverer(func(context.Context, StorageBackend, string) error {
		calls++
		return nil
	}))
	if _, _, err := reg.RegisterVolumeTenant(ctx, "vol-dup", true); !errors.Is(err, ErrTenantAlreadyExists) {
		t.Fatalf("duplicate RegisterVolumeTenant = %v, want ErrTenantAlreadyExists", err)
	}
	if _, _, err := reg.ReattachVolumeTenant(ctx, "vol-dup", true); !errors.Is(err, ErrTenantAlreadyExists) {
		t.Fatalf("duplicate ReattachVolumeTenant = %v, want ErrTenantAlreadyExists", err)
	}
	if calls != 0 {
		t.Fatalf("a duplicate registration ran the journal recovery %d times over the registered tenant", calls)
	}
}

// While a registration of a tenant runs, a second one is refused without
// touching the tenant's storage.
func TestRegisterVolumeTenant_ConcurrentRegistrationRefused(t *testing.T) {
	parallelUnderFIPS(t)
	reg, _, _ := newPooledRegistryUnsealed(t)
	ctx := context.Background()
	reserveVolumeTenant(t, reg, "vol-race")
	var inner error
	reg.Attach(WithMigrationRecoverer(func(context.Context, StorageBackend, string) error {
		_, _, inner = reg.RegisterVolumeTenant(ctx, "vol-race", true)
		return nil
	}))
	if _, _, err := reg.RegisterVolumeTenant(ctx, "vol-race", true); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if !errors.Is(inner, ErrTenantAlreadyExists) {
		t.Fatalf("registration during another's recovery = %v, want ErrTenantAlreadyExists", inner)
	}
}

// Only the move's own reattach inherits the moved tenant's incarnation:
// another registration while the move holds the tenant is refused, so no
// unrelated barrier passes sameIncarnation against pre-move handles
// (#2615 review 8, finding 9).
func TestRegisterTenant_RefusedDuringMoveHold(t *testing.T) {
	parallelUnderFIPS(t)
	reg, _, _ := newPooledRegistryUnsealed(t)
	ctx := context.Background()
	reserveVolumeTenant(t, reg, "vol-move")
	_, before, err := reg.RegisterVolumeTenant(ctx, "vol-move", true)
	if err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, "vol-move", Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	if err := reg.CloseVolumeTenant(ctx, "vol-move"); err != nil {
		t.Fatalf("CloseVolumeTenant: %v", err)
	}
	var held *TenantMoveHeldError
	if tb, err := reg.RegisterTenantDefault("vol-move"); !errors.As(err, &held) {
		if tb != nil && sameIncarnation(before, tb) {
			t.Fatal("an unrelated registration during the move inherited the moved tenant's incarnation")
		}
		t.Fatalf("RegisterTenantDefault during a move hold = %v, want *TenantMoveHeldError", err)
	}
	if err := reg.ReopenVolumeTenant(ctx, "vol-move"); err != nil {
		t.Fatalf("ReopenVolumeTenant: %v", err)
	}
	after, err := reg.GetTenant("vol-move")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if !sameIncarnation(before, after) {
		t.Fatal("the move's own reattach did not keep the tenant's incarnation")
	}
}
