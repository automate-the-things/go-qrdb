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

package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// planGrant is a grant that allows the isolation modes and has one limit of
// go-qrdb's own and one of a layer above it.
func planGrant(modes ...string) quota.Grant {
	return quota.Grant{
		Plan: "team",
		Quotas: &quota.Quotas{
			MaxDatabases: new(int64(7)),
			Layers:       map[string]int64{"upper.units": 3},
			// A new tenant has no use, whatever the grant says.
			CurrentDatabases: 4,
			CurrentLayers:    map[string]int64{"upper.units": 2},
		},
		Entitlements: &quota.Entitlements{
			AllowedIsolationModes: modes,
			AllowVolumeStorage:    true,
			AllowedVolumePools:    []string{"default"},
		},
	}
}

// keepUnknownNames lets a grant name the dimensions of a layer that is not in
// the test.
func keepUnknownNames() TenantServiceOption {
	return WithPlanRecord(quota.NewRegistry(true), nil)
}

// newPlanService returns a tenant service on store whose own defaults are
// ents.
func newPlanService(t *testing.T, store seal.StorageBackend, ents *quota.Entitlements, opts ...TenantServiceOption) (*TenantService, *seal.BarrierRegistry) {
	t.Helper()
	reg := newTestBarrierRegistry(t)
	opts = append([]TenantServiceOption{
		WithDefaultEntitlements(ents), WithVolumeAllocator(volumeAllocatorFor(t, reg)), keepUnknownNames(),
	}, opts...)
	svc, err := NewTenantService(store, reg, testLogger(), opts...)
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	return svc, reg
}

func TestCreateTenant_PlanGrantsMoreThanTheDefaults(t *testing.T) {
	svc, _ := newPlanService(t, seal.NewMemoryBackend(), quota.DefaultEntitlements())
	ctx := t.Context()

	var refused *quota.EntitlementError
	if _, err := svc.CreateTenant(ctx, "plain", "Plain", IsolationVolume, testFirstAdmin()); !errors.As(err, &refused) {
		t.Fatalf("a volume tenant under the defaults: %v, want an EntitlementError", err)
	}
	info, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationVolume, testFirstAdmin(), WithLimits(planGrant("volume")))
	if err != nil {
		t.Fatalf("a volume tenant under a plan that allows it: %v", err)
	}
	if info.Plan != "team" || info.VolumePool != "default" {
		t.Errorf("plan %q on pool %q, want team on default", info.Plan, info.VolumePool)
	}

	// The system-managed barrier is a switch of its own.
	grant := planGrant("barrier")
	if _, err := svc.CreateTenant(ctx, "self", "Self", IsolationBarrier, testFirstAdmin(), WithBarrierAutoUnseal(true), WithLimits(grant)); !errors.As(err, &refused) {
		t.Fatalf("a system-managed barrier the plan leaves out: %v, want an EntitlementError", err)
	}
	grant.Entitlements.AllowSystemManagedBarrier = true
	if _, err := svc.CreateTenant(ctx, "managed", "Managed", IsolationBarrier, testFirstAdmin(), WithBarrierAutoUnseal(true), WithLimits(grant)); err != nil {
		t.Fatalf("a system-managed barrier the plan grants: %v", err)
	}
}

func TestCreateTenant_PlanGrantsLessThanTheDefaults(t *testing.T) {
	generous := volumeEntitlements()
	generous.AllowSystemManagedBarrier, generous.AllowDedicatedRaft = true, true
	generous.AllowedIsolationModes = append(generous.AllowedIsolationModes, quota.IsolationModeRaft)

	noStorage := planGrant("volume")
	noStorage.Entitlements.AllowVolumeStorage = false
	noPool := planGrant("volume")
	noPool.Entitlements.AllowedVolumePools = nil

	for name, tc := range map[string]struct {
		isolation IsolationType
		grant     quota.Grant
		opts      []CreateTenantOption
	}{
		"prefix isolation":         {IsolationPrefix, planGrant("volume"), nil},
		"barrier isolation":        {IsolationBarrier, planGrant("prefix"), nil},
		"volume isolation":         {IsolationVolume, planGrant("prefix"), nil},
		"volume storage":           {IsolationVolume, noStorage, nil},
		"the default volume pool":  {IsolationVolume, noPool, nil},
		"a dedicated Raft group":   {IsolationRaft, planGrant("raft"), nil},
		"a system-managed barrier": {IsolationVolume, planGrant("volume"), []CreateTenantOption{WithBarrierAutoUnseal(true)}},
	} {
		t.Run(name, func(t *testing.T) {
			svc, _ := newPlanService(t, seal.NewMemoryBackend(), generous)
			opts := append([]CreateTenantOption{testFirstAdmin(), WithLimits(tc.grant)}, tc.opts...)
			var refused *quota.EntitlementError
			if _, err := svc.CreateTenant(t.Context(), "acme", "Acme", tc.isolation, opts...); !errors.As(err, &refused) {
				t.Fatalf("CreateTenant = %v, want an EntitlementError", err)
			}
		})
	}
}

func TestCreateTenant_PoolReservesThePlansStorage(t *testing.T) {
	const byDefault, byPlan = 1 << 20, 4321
	for name, tc := range map[string]struct {
		limit *int64
		want  int64
	}{
		"the plan's":                     {new(int64(byPlan)), byPlan},
		"none":                           {new(int64(0)), 0},
		"left out, the deployment's own": {nil, byDefault},
	} {
		t.Run(name, func(t *testing.T) {
			svc, reg := newPlanService(t, seal.NewMemoryBackend(), quota.DefaultEntitlements(),
				WithDefaultQuotas(&quota.Quotas{MaxStorageBytes: new(int64(byDefault))}))
			grant := planGrant("volume")
			grant.Quotas.MaxStorageBytes = tc.limit
			if _, err := svc.CreateTenant(t.Context(), "acme", "Acme", IsolationVolume, testFirstAdmin(), WithLimits(grant)); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			placed, err := volumeAllocatorFor(t, reg).Resolve(t.Context(), "acme")
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			if placed.ReservedBytes != tc.want {
				t.Errorf("the pool holds %d bytes for the tenant, want %d", placed.ReservedBytes, tc.want)
			}
		})
	}
}

// firstSealCommit and firstKVCommit keep the value each tenant's record is
// created with.
type firstSealCommit struct {
	*seal.MemoryBackend
	created []byte
}

func (f *firstSealCommit) PutIfAllAbsent(ctx context.Context, key string, value []byte, fences ...string) (bool, error) {
	f.created = append([]byte(nil), value...)
	return f.MemoryBackend.PutIfAllAbsent(ctx, key, value, fences...)
}

type firstKVCommit struct {
	*memKVStore
	created []byte
}

func (f *firstKVCommit) PutIfAllAbsent(ctx context.Context, key string, value []byte, fences ...string) (bool, error) {
	f.created = append([]byte(nil), value...)
	return f.memKVStore.PutIfAllAbsent(ctx, key, value, fences...)
}

func TestCreateTenant_PlanAndLimitsInTheFirstCommit(t *testing.T) {
	sealed := &firstSealCommit{MemoryBackend: seal.NewMemoryBackend()}
	withSeal, _ := newPlanService(t, sealed, quota.DefaultEntitlements())
	plain := &firstKVCommit{memKVStore: newMemKVStore()}
	withoutSeal, err := NewKVTenantService(plain, slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	withoutSeal.(PlanRecordWiring).SetPlanRecord(quota.NewRegistry(true), nil)

	for name, tc := range map[string]struct {
		svc       TenantServicer
		isolation IsolationType
		created   *[]byte
		groups    int64
	}{
		"without a seal":      {withoutSeal, IsolationPrefix, &plain.created, 0},
		"prefix":              {withSeal, IsolationPrefix, &sealed.created, 0},
		"volume, a group own": {withSeal, IsolationVolume, &sealed.created, 1},
	} {
		t.Run(name, func(t *testing.T) {
			grant := planGrant(string(tc.isolation))
			want := *grant.Quotas
			want.CurrentDatabases, want.CurrentLayers, want.CurrentRaftGroups = 0, nil, tc.groups
			id := "acme-" + string(tc.isolation)
			check := func(when string, info *TenantInfo) {
				t.Helper()
				if info.Plan != grant.Plan || !reflect.DeepEqual(info.Quotas, &want) || !reflect.DeepEqual(info.Entitlements, grant.Entitlements) {
					t.Errorf("%s: plan %q, quotas %+v, entitlements %+v; want the grant's", when, info.Plan, info.Quotas, info.Entitlements)
				}
			}
			info, err := tc.svc.CreateTenant(t.Context(), id, "Acme", tc.isolation, testFirstAdmin(), WithLimits(grant))
			if err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			check("the answer", info)
			if !reflect.DeepEqual(info.NotEnforced, []string{"upper.units"}) {
				t.Errorf("not enforced = %v, want the layer's name nobody registered", info.NotEnforced)
			}
			var first TenantInfo
			if err := json.Unmarshal(*tc.created, &first); err != nil {
				t.Fatalf("the first record: %v", err)
			}
			check("the first commit", &first)
			stored, err := tc.svc.GetTenant(t.Context(), id)
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			check("the stored record", stored)
		})
	}
}

func TestCreateTenant_RefusedPlanWritesNothing(t *testing.T) {
	unknown := planGrant("volume", "prefix")
	unknown.Quotas.Layers = map[string]int64{"units": 1}
	inactive := errors.New("not every member can hold a plan")
	allowed := quota.NewRegistry(true)

	for name, tc := range map[string]struct {
		grant    quota.Grant
		required func() error
		is       func(error) bool
	}{
		"the plan does not allow the isolation": {planGrant("barrier"), nil, func(err error) bool {
			var e *quota.EntitlementError
			return errors.As(err, &e)
		}},
		"a name that is nobody's": {unknown, nil, func(err error) bool {
			var e *quota.UnknownDimensionError
			return errors.As(err, &e)
		}},
		"a member cannot hold a plan": {planGrant("volume", "prefix"), func() error { return inactive }, func(err error) bool {
			return errors.Is(err, inactive)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			bound := false
			admin := WithFirstAdmin(FirstAdminBinderFunc(func(context.Context, *TenantInfo) error {
				bound = true
				return nil
			}))
			sealStore, kvStore := seal.NewMemoryBackend(), newMemKVStore()
			withSeal, reg := newPlanService(t, sealStore, quota.DefaultEntitlements(), WithPlanRecord(allowed, tc.required))
			withoutSeal, err := NewKVTenantService(kvStore, slog.Default())
			if err != nil {
				t.Fatalf("NewKVTenantService: %v", err)
			}
			withoutSeal.(PlanRecordWiring).SetPlanRecord(allowed, tc.required)

			if _, err := withSeal.CreateTenant(t.Context(), "acme", "Acme", IsolationVolume, admin, WithLimits(tc.grant)); !tc.is(err) {
				t.Errorf("with a seal: CreateTenant = %v", err)
			}
			if _, err := withoutSeal.CreateTenant(t.Context(), "acme", "Acme", IsolationPrefix, admin, WithLimits(tc.grant)); !tc.is(err) {
				t.Errorf("without a seal: CreateTenant = %v", err)
			}
			if bound {
				t.Error("a first admin was bound")
			}
			for store, list := range map[string]func(context.Context, string) ([]string, error){"seal": sealStore.List, "kv": kvStore.List} {
				if keys, err := list(t.Context(), ""); err != nil || len(keys) != 0 {
					t.Errorf("the %s store holds %v (%v), want nothing", store, keys, err)
				}
			}
			var unplaced *volume.AssignmentNotFoundError
			if _, err := volumeAllocatorFor(t, reg).Resolve(t.Context(), "acme"); !errors.As(err, &unplaced) {
				t.Errorf("the pool's reservation = %v, want none", err)
			}
		})
	}
}
