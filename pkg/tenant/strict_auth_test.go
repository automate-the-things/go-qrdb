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

package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func requireStrictAuthRefusal(t *testing.T, err error, op, tenantID string) {
	t.Helper()
	var refused *StrictIsolationAuthDisabledError
	if !errors.As(err, &refused) {
		t.Fatalf("err = %v; want *StrictIsolationAuthDisabledError", err)
	}
	if refused.Op != op || refused.TenantID != tenantID {
		t.Fatalf("refusal = {Op:%q TenantID:%q}; want {Op:%q TenantID:%q}", refused.Op, refused.TenantID, op, tenantID)
	}
}

func newAuthDisabledService(t *testing.T) *TenantService {
	t.Helper()
	reg := newTestBarrierRegistry(t)
	svc, err := NewTenantService(seal.NewMemoryBackend(), reg, testLogger(),
		WithVolumeAllocator(volumeAllocatorFor(t, reg)), WithAuthenticationDisabled())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	return svc
}

func newAuthDisabledKVService(t *testing.T) (*kvTenantService, *memKVStore) {
	t.Helper()
	store := newMemKVStore()
	svc, err := NewKVTenantService(store, slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	kv := svc.(*kvTenantService)
	kv.SetAuthenticationDisabled(true)
	return kv, store
}

func TestTenantService_AuthDisabled_StrictCreateRefused(t *testing.T) {
	ctx := context.Background()
	svc := newAuthDisabledService(t)
	_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithIsolationPolicy(TenantIsolationPolicyStrict), testFirstAdmin())
	requireStrictAuthRefusal(t, err, "create", "acme")
	if _, err := svc.GetTenant(ctx, "acme"); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("GetTenant after refused create = %v; want ErrTenantNotFound", err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant without the strict opt-in: %v", err)
	}
}

// TestTenantServices_AuthDisabled_InheritedStrictFloorRefused pins that, on a
// node with authentication disabled, a tenant that would INHERIT a strict
// cluster floor is refused at create and at update, as an explicitly strict
// one is: the effective policy decides, not the requested one.
func TestTenantServices_AuthDisabled_InheritedStrictFloorRefused(t *testing.T) {
	ctx := context.Background()
	t.Run("TenantService", func(t *testing.T) {
		svc, _ := newTestService(t)
		if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
			t.Fatalf("SetClusterIsolationPolicy(strict): %v", err)
		}
		if _, err := svc.CreateTenant(ctx, "inheritor", "Inheritor", IsolationPrefix, testFirstAdmin()); err != nil {
			t.Fatalf("CreateTenant with authentication enabled: %v", err)
		}
		svc.SetAuthenticationDisabled(true)
		_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
		requireStrictAuthRefusal(t, err, "create", "acme")
		if _, err := svc.GetTenant(ctx, "acme"); !errors.Is(err, ErrTenantNotFound) {
			t.Fatalf("GetTenant after refused create = %v; want ErrTenantNotFound", err)
		}
		desc := "changed"
		_, err = svc.UpdateTenant(ctx, "inheritor", TenantPatch{Description: &desc})
		requireStrictAuthRefusal(t, err, "update", "inheritor")
	})
	t.Run("kvTenantService", func(t *testing.T) {
		svc, store := newAuthDisabledKVService(t)
		if err := store.Put(ctx, clusterIsolationPolicyKey, []byte(ClusterIsolationPolicyStrict)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
		requireStrictAuthRefusal(t, err, "create", "acme")
		if _, err := svc.GetTenant(ctx, "acme"); !errors.Is(err, ErrTenantNotFound) {
			t.Fatalf("GetTenant after refused create = %v; want ErrTenantNotFound", err)
		}
	})
	t.Run("unreadable floor", func(t *testing.T) {
		svc, store := newAuthDisabledKVService(t)
		if err := store.Put(ctx, clusterIsolationPolicyKey, []byte("bogus")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
		var invalid *InvalidIsolationPolicyError
		if !errors.As(err, &invalid) {
			t.Fatalf("CreateTenant(unreadable floor) = %v; want *InvalidIsolationPolicyError", err)
		}
	})
	t.Run("operator-access floor admits", func(t *testing.T) {
		svc, _ := newAuthDisabledKVService(t)
		if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
			t.Fatalf("CreateTenant under an operator-access floor: %v", err)
		}
	})
}

// TestTenantService_AuthDisabled_StrictFloorWriteRefusedWithTenant pins that
// every strict floor write on a node with authentication disabled -- the
// configured floor and the FIPS-140 floor go straight to
// SetClusterIsolationPolicy, not through the verb -- is refused while a
// tenant other than the system tenant would inherit it, and is admitted when
// none would.
func TestTenantService_AuthDisabled_StrictFloorWriteRefusedWithTenant(t *testing.T) {
	ctx := context.Background()
	empty := newAuthDisabledService(t)
	if err := empty.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("SetClusterIsolationPolicy(strict) with no tenant: %v", err)
	}

	svc := newAuthDisabledService(t)
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	requireStrictAuthRefusal(t, svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict), "floor", "acme")
	if floor, err := svc.ClusterIsolationPolicy(ctx); err != nil || floor == ClusterIsolationPolicyStrict {
		t.Fatalf("floor after a refused write = %q, %v; want not strict", floor, err)
	}
}

func TestTenantService_AuthEnabled_StrictCreateAdmitted(t *testing.T) {
	svc, _ := newTestService(t)
	if svc.AuthenticationDisabled() {
		t.Fatal("a service built without WithAuthenticationDisabled reports authentication disabled")
	}
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", IsolationPrefix, WithIsolationPolicy(TenantIsolationPolicyStrict), testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(strict) with authentication enabled: %v", err)
	}
}

func TestTenantServices_AuthDisabled_StrictUpdateRefused(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		new  func(t *testing.T) TenantServicer
		iso  IsolationType
	}{
		{name: "TenantService", new: func(t *testing.T) TenantServicer { return newAuthDisabledService(t) }, iso: IsolationPrefix},
		{name: "kvTenantService", new: func(t *testing.T) TenantServicer { s, _ := newAuthDisabledKVService(t); return s }, iso: IsolationPrefix},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := tc.new(t)
			if _, err := svc.CreateTenant(ctx, "acme", "Acme", tc.iso, testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			_, err := svc.UpdateTenant(ctx, "acme", TenantPatch{IsolationPolicy: TenantIsolationPolicyStrict})
			requireStrictAuthRefusal(t, err, "update", "acme")
			info, err := svc.GetTenant(ctx, "acme")
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			if info.IsolationPolicy == TenantIsolationPolicyStrict {
				t.Fatal("a refused tightening left the tenant strict")
			}
		})
	}
}

func TestSetClusterIsolationPolicyVerb_AuthDisabled(t *testing.T) {
	ctx := context.Background()
	svc := newAuthDisabledService(t)
	err := SetClusterIsolationPolicyVerb(ctx, svc, ClusterIsolationPolicyStrict)
	requireStrictAuthRefusal(t, err, "floor", "")
	floor, err := svc.ClusterIsolationPolicy(ctx)
	if err != nil {
		t.Fatalf("ClusterIsolationPolicy: %v", err)
	}
	if floor == ClusterIsolationPolicyStrict {
		t.Fatal("a refused verb set the strict floor")
	}

	// A service whose node runs with authentication enabled sets the floor.
	enabled, _ := newTestService(t)
	if err := SetClusterIsolationPolicyVerb(ctx, enabled, ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("SetClusterIsolationPolicyVerb(strict) with authentication enabled: %v", err)
	}
	if floor, _ := enabled.ClusterIsolationPolicy(ctx); floor != ClusterIsolationPolicyStrict {
		t.Fatalf("floor = %q; want strict", floor)
	}
}

func TestRefuseStrictTenantsWithoutAuth_TenantService(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	if _, err := svc.CreateTenant(ctx, "plain", "Plain", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "strictco", "Strict", IsolationPrefix, WithIsolationPolicy(TenantIsolationPolicyStrict), testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(strict): %v", err)
	}
	if err := RefuseStrictTenantsWithoutAuth(ctx, svc); err != nil {
		t.Fatalf("RefuseStrictTenantsWithoutAuth with authentication enabled: %v", err)
	}
	svc.SetAuthenticationDisabled(true)
	requireStrictAuthRefusal(t, RefuseStrictTenantsWithoutAuth(ctx, svc), "boot", "strictco")
}

func TestRefuseStrictTenantsWithoutAuth_KVService(t *testing.T) {
	ctx := context.Background()
	svc, store := newAuthDisabledKVService(t)
	if _, err := svc.CreateTenant(ctx, "plain", "Plain", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := RefuseStrictTenantsWithoutAuth(ctx, svc); err != nil {
		t.Fatalf("RefuseStrictTenantsWithoutAuth with no strict tenant: %v", err)
	}
	// A strict record persisted by an earlier run with authentication enabled.
	rec, err := json.Marshal(TenantInfo{ID: "strictco", Name: "Strict", IsolationType: IsolationPrefix, IsolationPolicy: TenantIsolationPolicyStrict})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, metadataPrefix+"strictco", rec); err != nil {
		t.Fatalf("Put: %v", err)
	}
	requireStrictAuthRefusal(t, RefuseStrictTenantsWithoutAuth(ctx, svc), "boot", "strictco")
}

// TestRefuseStrictTenantsWithoutAuth_InheritedStrictFloor pins that the boot
// check compares each tenant's EFFECTIVE policy: a tenant with no policy of
// its own that inherits a strict cluster floor refuses the start of a node
// with authentication disabled, as an explicitly strict tenant does.
func TestRefuseStrictTenantsWithoutAuth_InheritedStrictFloor(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestService(t)
	if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("SetClusterIsolationPolicy(strict): %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "inheritor", "Inheritor", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := RefuseStrictTenantsWithoutAuth(ctx, svc); err != nil {
		t.Fatalf("RefuseStrictTenantsWithoutAuth with authentication enabled: %v", err)
	}
	svc.SetAuthenticationDisabled(true)
	requireStrictAuthRefusal(t, RefuseStrictTenantsWithoutAuth(ctx, svc), "boot", "inheritor")
}

// TestRefuseStrictTenantsWithoutAuth_SystemTenantUnderStrictFloor pins that
// the platform's own tenant, inheriting a strict floor (a FIPS start), does
// not refuse the start of a node with authentication disabled, while any
// other inheriting tenant does.
func TestRefuseStrictTenantsWithoutAuth_SystemTenantUnderStrictFloor(t *testing.T) {
	ctx := context.Background()
	svc, store := newAuthDisabledKVService(t)
	put := func(key string, v []byte) {
		t.Helper()
		if err := store.Put(ctx, key, v); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}
	put(clusterIsolationPolicyKey, []byte(ClusterIsolationPolicyStrict))
	for _, id := range []string{tenantid.System, "inheritor"} {
		rec, err := json.Marshal(TenantInfo{ID: id, Name: id, IsolationType: IsolationPrefix})
		if err != nil {
			t.Fatal(err)
		}
		put(metadataPrefix+id, rec)
		if id == tenantid.System {
			if err := RefuseStrictTenantsWithoutAuth(ctx, svc); err != nil {
				t.Fatalf("RefuseStrictTenantsWithoutAuth(system tenant only, strict floor) = %v; want nil", err)
			}
		}
	}
	requireStrictAuthRefusal(t, RefuseStrictTenantsWithoutAuth(ctx, svc), "boot", "inheritor")
}

// TestRefuseStrictTenantsWithoutAuth_UnreadableFloor pins that a cluster
// floor the boot check cannot read refuses the start rather than being read
// as operator-access.
func TestRefuseStrictTenantsWithoutAuth_UnreadableFloor(t *testing.T) {
	ctx := context.Background()
	svc, store := newAuthDisabledKVService(t)
	if _, err := svc.CreateTenant(ctx, "plain", "Plain", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := store.Put(ctx, clusterIsolationPolicyKey, []byte("bogus")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err := RefuseStrictTenantsWithoutAuth(ctx, svc)
	var invalid *InvalidIsolationPolicyError
	if !errors.As(err, &invalid) {
		t.Fatalf("RefuseStrictTenantsWithoutAuth(unreadable floor) = %v; want *InvalidIsolationPolicyError", err)
	}
}

// TestKVCreateTenant_PersistsIsolationPolicy pins that the seal-disabled
// service persists an explicit strict policy in the tenant's initial record,
// refuses an unknown policy value before committing, and refuses strict on a
// node with authentication disabled.
func TestKVCreateTenant_PersistsIsolationPolicy(t *testing.T) {
	ctx := context.Background()
	svc, store := newAuthDisabledKVService(t)
	svc.SetAuthenticationDisabled(false)

	info, err := svc.CreateTenant(ctx, "strictco", "Strict", IsolationPrefix, WithIsolationPolicy(TenantIsolationPolicyStrict), testFirstAdmin())
	if err != nil {
		t.Fatalf("CreateTenant(strict): %v", err)
	}
	if info.IsolationPolicy != TenantIsolationPolicyStrict {
		t.Fatalf("created IsolationPolicy = %q; want strict", info.IsolationPolicy)
	}
	got, err := svc.GetTenant(ctx, "strictco")
	if err != nil || got.IsolationPolicy != TenantIsolationPolicyStrict {
		t.Fatalf("GetTenant = %+v, %v; want the strict policy persisted", got, err)
	}

	_, err = svc.CreateTenant(ctx, "loose", "Loose", IsolationPrefix, WithIsolationPolicy("loose"), testFirstAdmin())
	var invalid *InvalidIsolationPolicyError
	if !errors.As(err, &invalid) {
		t.Fatalf("CreateTenant(loose) = %v; want *InvalidIsolationPolicyError", err)
	}
	if rec, _ := store.Get(ctx, metadataPrefix+"loose"); rec != nil {
		t.Fatal("a refused create committed a tenant record")
	}

	svc.SetAuthenticationDisabled(true)
	_, err = svc.CreateTenant(ctx, "strict2", "Strict2", IsolationPrefix, WithIsolationPolicy(TenantIsolationPolicyStrict), testFirstAdmin())
	requireStrictAuthRefusal(t, err, "create", "strict2")
	if rec, _ := store.Get(ctx, metadataPrefix+"strict2"); rec != nil {
		t.Fatal("a refused strict create committed a tenant record")
	}
}

func TestRefuseStrictTenantsWithoutAuth_NoRegistry(t *testing.T) {
	if err := RefuseStrictTenantsWithoutAuth(context.Background(), struct{}{}); err != nil {
		t.Fatalf("RefuseStrictTenantsWithoutAuth(no registry) = %v; want nil", err)
	}
}
