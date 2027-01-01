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
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// planService is a tenant service these tests also write records of directly.
type planService interface {
	TenantServicer
	PlanRecordWiring
	swapRecord(ctx context.Context, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error)
}

// layerDimensions is a registry where two owners declared dimensions, and that
// keeps a value for a name nobody declared when keepUnknown is set.
func layerDimensions(t *testing.T, keepUnknown bool) *quota.Registry {
	t.Helper()
	r := quota.NewRegistry(keepUnknown)
	for owner, dimensions := range map[string][]quota.Dimension{
		"quicbaas": {
			{Name: "quicbaas.units", Kind: quota.DimensionQuota, Unit: "units"},
			{Name: "quicbaas.modes", Kind: quota.DimensionSet},
			{Name: "quicbaas.egress", Kind: quota.DimensionUsage, Unit: "bytes"},
		},
		"xkms": {
			{Name: "xkms.keys", Kind: quota.DimensionQuota, Unit: "keys"},
			{Name: "xkms.hsm_keys", Kind: quota.DimensionSwitch},
		},
	} {
		if err := r.Register(owner, dimensions...); err != nil {
			t.Fatalf("Register(%q): %v", owner, err)
		}
	}
	return r
}

// eachPlanService runs test on both tenant services, each with the tenant acme
// and the dimensions of layerDimensions.
func eachPlanService(t *testing.T, test func(t *testing.T, svc planService)) {
	barrier := func(t *testing.T) planService {
		svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger())
		if err != nil {
			t.Fatalf("NewTenantService: %v", err)
		}
		return svc
	}
	kv := func(t *testing.T) planService {
		svc, err := NewKVTenantService(newMemKVStore(), testLogger())
		if err != nil {
			t.Fatalf("NewKVTenantService: %v", err)
		}
		return svc.(*kvTenantService)
	}
	for name, build := range map[string]func(*testing.T) planService{"barrier": barrier, "kv": kv} {
		t.Run(name, func(t *testing.T) {
			svc := build(t)
			svc.SetPlanRecord(layerDimensions(t, true), nil)
			if _, err := svc.CreateTenant(t.Context(), "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			test(t, svc)
		})
	}
}

func wantEqual(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %+v, want %+v", what, got, want)
	}
}

// The values of two owners are on one record, next to go-qrdb's own, and read
// back as written; a name nobody registered is kept and listed as not
// enforced; and a write that leaves a name out does not remove it.
func TestTenantRecord_LayerValuesRoundTrip(t *testing.T) {
	eachPlanService(t, func(t *testing.T, svc planService) {
		ctx := t.Context()
		limits := map[string]int64{"quicbaas.units": 0, "xkms.keys": -1, "other.things": 12}
		grants := map[string]quota.EntitlementValue{
			"xkms.hsm_keys":  {Granted: true},
			"quicbaas.modes": {Names: []string{"b", "A"}},
			"other.allowed":  {Granted: true, Names: []string{"x"}},
		}
		notEnforced := []string{"other.allowed", "other.things"}

		info, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxDatabases: new(int64(4)), Layers: limits})
		if err != nil {
			t.Fatalf("UpdateQuotas: %v", err)
		}
		wantEqual(t, "NotEnforced of the quota update", info.NotEnforced, []string{"other.things"})
		info, err = svc.UpdateEntitlements(ctx, "acme", &quota.Entitlements{AllowSQLiteVFS: true, Layers: grants})
		if err != nil {
			t.Fatalf("UpdateEntitlements: %v", err)
		}
		wantEqual(t, "NotEnforced of the entitlement update", info.NotEnforced, notEnforced)

		check := func(info *TenantInfo) {
			t.Helper()
			wantEqual(t, "Quotas.Layers", info.Quotas.Layers, limits)
			wantEqual(t, "Entitlements.Layers", info.Entitlements.Layers, grants)
			wantEqual(t, "MaxDatabases", *info.Quotas.MaxDatabases, int64(4))
			wantEqual(t, "AllowSQLiteVFS", info.Entitlements.AllowSQLiteVFS, true)
			wantEqual(t, "NotEnforced", info.NotEnforced, notEnforced)
		}
		info, err = svc.GetTenant(ctx, "acme")
		if err != nil {
			t.Fatalf("GetTenant: %v", err)
		}
		check(info)
		list, err := svc.ListTenants(ctx)
		if err != nil || len(list) != 1 {
			t.Fatalf("ListTenants = %d tenants, %v, want 1", len(list), err)
		}
		check(&list[0])

		// A writer that knows one layer, or none, leaves the others alone.
		if _, err = svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxDatabases: new(int64(4)), Layers: map[string]int64{"xkms.keys": 3}}); err != nil {
			t.Fatalf("UpdateQuotas of one layer: %v", err)
		}
		if info, err = svc.UpdateEntitlements(ctx, "acme", &quota.Entitlements{AllowSQLiteVFS: true}); err != nil {
			t.Fatalf("UpdateEntitlements of no layer: %v", err)
		}
		limits["xkms.keys"] = 3
		check(info)
	})
}

// The stored use of a layer's limit belongs to the record: an update of the
// limits neither resets it nor sets it.
func TestUpdateQuotas_KeepsLayerUse(t *testing.T) {
	eachPlanService(t, func(t *testing.T, svc planService) {
		ctx := t.Context()
		info, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{CurrentLayers: map[string]int64{"quicbaas.units": 99}})
		if err != nil {
			t.Fatalf("UpdateQuotas: %v", err)
		}
		wantEqual(t, "CurrentLayers of a record that had none", len(info.Quotas.CurrentLayers), 0)

		use := map[string]int64{"quicbaas.units": 5, "other.things": 2}
		if _, err := svc.swapRecord(ctx, "acme", func(info *TenantInfo) (func(error), error) {
			info.Quotas.CurrentLayers = use
			return nil, nil
		}); err != nil {
			t.Fatalf("store the use: %v", err)
		}
		if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{
			Layers:        map[string]int64{"quicbaas.units": 7},
			CurrentLayers: map[string]int64{"quicbaas.units": 0},
		}); err != nil {
			t.Fatalf("UpdateQuotas: %v", err)
		}
		if info, err = svc.GetTenant(ctx, "acme"); err != nil {
			t.Fatalf("GetTenant: %v", err)
		}
		wantEqual(t, "CurrentLayers", info.Quotas.CurrentLayers, use)
		wantEqual(t, "Layers", info.Quotas.Layers, map[string]int64{"quicbaas.units": 7})
	})
}

// No field of a TenantPatch is the plan, and an update that sets every field
// the patch has leaves the plan and the waiting request as they are.
func TestUpdateTenant_CannotReachThePlan(t *testing.T) {
	for _, field := range reflect.VisibleFields(reflect.TypeFor[TenantPatch]()) {
		if strings.Contains(field.Name, "Plan") {
			t.Errorf("TenantPatch.%s reaches the plan", field.Name)
		}
	}
	eachPlanService(t, func(t *testing.T, svc planService) {
		ctx := t.Context()
		request := &PlanRequest{
			Plan:        "large",
			Quotas:      &quota.Quotas{MaxDatabases: new(int64(50)), Layers: map[string]int64{"quicbaas.units": 9}},
			RequestedAt: time.Date(2026, 5, 1, 2, 3, 4, 0, time.UTC),
		}
		if _, err := svc.swapRecord(ctx, "acme", func(info *TenantInfo) (func(error), error) {
			info.Plan, info.PlanRequest = "small", request
			return nil, nil
		}); err != nil {
			t.Fatalf("store the plan: %v", err)
		}
		if _, err := svc.UpdateTenant(ctx, "acme", TenantPatch{
			Name:             "Acme 2",
			Description:      new("plan: large"),
			Metadata:         map[string]string{"plan": "large"},
			RegistrationMode: RegistrationModeOpen,
		}); err != nil {
			t.Fatalf("UpdateTenant: %v", err)
		}
		info, err := svc.GetTenant(ctx, "acme")
		if err != nil {
			t.Fatalf("GetTenant: %v", err)
		}
		wantEqual(t, "Name", info.Name, "Acme 2")
		wantEqual(t, "Plan", info.Plan, "small")
		wantEqual(t, "PlanRequest", info.PlanRequest, request)
	})
}

// A name a value cannot be given for is refused and nothing is written.
func TestUpdateQuotas_RefusesALayersName(t *testing.T) {
	eachPlanService(t, func(t *testing.T, svc planService) {
		ctx := t.Context()
		refused := func(what string, err error, is func(error) bool) {
			t.Helper()
			if !is(err) {
				t.Errorf("%s: err = %v (%T)", what, err, err)
			}
		}
		limit := func(name string) error {
			_, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{Layers: map[string]int64{name: 1}})
			return err
		}
		grant := func(name string) error {
			_, err := svc.UpdateEntitlements(ctx, "acme", &quota.Entitlements{Layers: map[string]quota.EntitlementValue{name: {Granted: true}}})
			return err
		}
		refused("usage", limit("quicbaas.egress"), isError[*quota.UnlimitedDimensionError])
		refused("unknown without an owner", limit("things"), isError[*quota.UnknownDimensionError])
		refused("go-qrdb's own", limit("databases"), isError[*quota.DimensionNameError])
		refused("a switch as a limit", limit("xkms.hsm_keys"), isError[*quota.DimensionNameError])
		refused("a limit as a switch", grant("xkms.keys"), isError[*quota.DimensionNameError])

		svc.SetPlanRecord(layerDimensions(t, false), nil)
		refused("unregistered where every layer registers", limit("other.things"), isError[*quota.UnknownDimensionError])

		inactive := errors.New("not active")
		svc.SetPlanRecord(layerDimensions(t, true), func() error { return inactive })
		refused("a limit before the cluster can hold it", limit("quicbaas.units"), func(err error) bool { return errors.Is(err, inactive) })
		refused("a grant before the cluster can hold it", grant("xkms.hsm_keys"), func(err error) bool { return errors.Is(err, inactive) })

		info, err := svc.GetTenant(ctx, "acme")
		if err != nil {
			t.Fatalf("GetTenant: %v", err)
		}
		if info.Quotas != nil || info.Entitlements != nil {
			t.Errorf("a refused update wrote %+v, %+v", info.Quotas, info.Entitlements)
		}
		if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxKeys: new(int64(3))}); err != nil {
			t.Errorf("an update without a layer's value: %v", err)
		}
	})
}

func isError[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}

// A default for a name nobody can enforce stops the service, and a default
// for a layer's limit applies where the tenant has none.
func TestNewTenantService_DefaultLayers(t *testing.T) {
	build := func(keepUnknown bool, opts ...TenantServiceOption) (*TenantService, error) {
		opts = append(opts, WithPlanRecord(layerDimensions(t, keepUnknown), nil))
		return NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger(), opts...)
	}
	_, err := build(false, WithDefaultQuotas(&quota.Quotas{Layers: map[string]int64{"other.things": 1}}))
	if !isError[*quota.UnknownDimensionError](err) {
		t.Errorf("an unknown default limit: err = %v", err)
	}
	_, err = build(true, WithDefaultEntitlements(&quota.Entitlements{Layers: map[string]quota.EntitlementValue{"quicbaas.units": {}}}))
	if !isError[*quota.DimensionNameError](err) {
		t.Errorf("a limit among the default entitlements: err = %v", err)
	}

	svc, err := build(true, WithDefaultQuotas(&quota.Quotas{Layers: map[string]int64{"quicbaas.units": 1, "xkms.keys": 2}}))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	own := &TenantInfo{Quotas: &quota.Quotas{Layers: map[string]int64{"xkms.keys": 0}}}
	wantEqual(t, "resolved layers", svc.ResolveQuotas(own).Layers, map[string]int64{"quicbaas.units": 1, "xkms.keys": 0})
	wantEqual(t, "the tenant's own layers", own.Quotas.Layers, map[string]int64{"xkms.keys": 0})
}
