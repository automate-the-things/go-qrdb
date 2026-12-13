package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// failingIsolationCatalog is a tenant catalog that also resolves isolation.
type failingIsolationCatalog struct {
	mapRecords
	info     *tenant.TenantInfo
	getErr   error
	floor    tenant.ClusterIsolationPolicy
	floorErr error
}

func (c failingIsolationCatalog) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return c.info, c.getErr
}

func (c failingIsolationCatalog) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return c.floor, c.floorErr
}

func TestStandaloneUnits_TenantKeyLookupFailures(t *testing.T) {
	ctx := context.Background()
	lookupErr := errors.New("catalog unreadable")
	floorErr := errors.New("cluster policy unreadable")
	acme := &tenant.TenantInfo{ID: "acme"}
	for name, tc := range map[string]struct {
		cat     failingIsolationCatalog
		wantErr error
	}{
		"tenant lookup fails": {cat: failingIsolationCatalog{getErr: lookupErr}, wantErr: lookupErr},
		"cluster floor fails": {cat: failingIsolationCatalog{info: acme, floorErr: floorErr}, wantErr: floorErr},
	} {
		units := NewStandaloneUnits(nil)
		units.AttachCatalog(tc.cat)
		key, err := units.TenantKey(ctx, "acme")
		if !errors.Is(err, tc.wantErr) || key != nil {
			t.Fatalf("%s: TenantKey = %v, %v; want no key and %v", name, key, err, tc.wantErr)
		}
	}
}

func TestStandaloneUnits_TenantKeyNoneForANonStrictOrMissingTenant(t *testing.T) {
	ctx := context.Background()
	for name, cat := range map[string]failingIsolationCatalog{
		"no record":        {},
		"no strict policy": {info: &tenant.TenantInfo{ID: "acme"}},
	} {
		units := NewStandaloneUnits(nil)
		units.AttachCatalog(cat)
		if key, err := units.TenantKey(ctx, "acme"); err != nil || key != nil {
			t.Fatalf("%s: TenantKey = %v, %v; want no key and no error", name, key, err)
		}
	}
}

func TestStandaloneUnits_StrictTenantKeyNeedsTheBarrierRegistry(t *testing.T) {
	units := NewStandaloneUnits(nil)
	units.AttachCatalog(failingIsolationCatalog{info: &tenant.TenantInfo{ID: "acme"}, floor: tenant.ClusterIsolationPolicyStrict})
	key, err := units.TenantKey(context.Background(), "acme")
	var unavailable *service.BackupTenantKeyUnavailableError
	if !errors.As(err, &unavailable) || unavailable.TenantID != "acme" || key != nil {
		t.Fatalf("strict TenantKey without barriers = %v, %v; want *BackupTenantKeyUnavailableError for acme", key, err)
	}
}


func TestStandaloneUnits_StrictTenantKeyRefusesTheNoneStrategy(t *testing.T) {
	ctx := context.Background()
	reg := newVolumePooledRegistry(t)
	if _, err := reg.RegisterTenantPooledWithStrategy(ctx, "acme", seal.NewNoneStrategy()); err != nil {
		t.Fatalf("RegisterTenantPooledWithStrategy: %v", err)
	}
	if err := reg.InitializeTenantWithStrategy(ctx, "acme", seal.NewNoneStrategy(), seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenantWithStrategy: %v", err)
	}
	units := NewStandaloneUnits(nil)
	units.AttachTenants(reg, nil)
	units.AttachCatalog(failingIsolationCatalog{info: &tenant.TenantInfo{ID: "acme"}, floor: tenant.ClusterIsolationPolicyStrict})
	key, err := units.TenantKey(ctx, "acme")
	var unavailable *service.BackupTenantKeyUnavailableError
	if !errors.As(err, &unavailable) || key != nil {
		t.Fatalf("strict TenantKey over a none-strategy barrier = %v, %v; want *BackupTenantKeyUnavailableError", key, err)
	}
	// A tenant that is not strict keeps the operator's key.
	units.AttachCatalog(failingIsolationCatalog{info: &tenant.TenantInfo{ID: "acme"}})
	if key, err := units.TenantKey(ctx, "acme"); err != nil || key != nil {
		t.Fatalf("non-strict TenantKey over a none-strategy barrier = %v, %v; want the operator's key", key, err)
	}
}
