package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// captureBarrierTenants captures one unit per barrier tenant ids holds,
// each with a record in its namespace.
func captureBarrierTenants(t *testing.T, ids ...string) map[string]service.StandaloneUnitCapture {
	t.Helper()
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	cat := newMemTenantCatalog()
	var units []service.BackupUnit
	for _, id := range ids {
		for k, v := range createAutoUnsealBarrierTenant(t, src, srcReg, id).records {
			cat.records[k] = v
		}
		if err := kvOver(t, srcStore).Put(ctx, tenant.ComposeNamespace(id, "sales")+"k", []byte(id)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		units = append(units, service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id})
	}
	src.AttachCatalog(cat)
	capture, err := src.Provider("").Capture(ctx, units)
	if err != nil || len(capture.Units) != len(ids) {
		t.Fatalf("Capture = %v, %v", capture, err)
	}
	out := map[string]service.StandaloneUnitCapture{}
	for _, u := range capture.Units {
		out[u.Unit.TenantID] = u
	}
	return out
}

// TestStandaloneUnits_RestoreClaimSeesMVCCRecords: a tenant id with records
// in the shared store written through the MVCC engine (encoded stored keys)
// and no catalog record or barrier is claimed: a restore creating that
// tenant is refused, and the live record is untouched (round-13 P1 #5).
func TestStandaloneUnits_RestoreClaimSeesMVCCRecords(t *testing.T) {
	ctx := context.Background()
	units := captureBarrierTenants(t, "globex")
	dst, dstStore, _ := barrierTenantNode(t)
	residual := tenant.ComposeNamespace("globex", "sales") + "residual"
	if err := kvOver(t, dstStore).Put(ctx, residual, []byte("live")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := dst.Provider("").RestoreUnit(ctx, units["globex"].Unit, units["globex"].Data); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit over residual MVCC records = %v, want *RestoreTargetNotEmptyError", err)
	}
	if got, err := kvOver(t, dstStore).Get(ctx, residual); err != nil || string(got) != "live" {
		t.Fatalf("residual record after the refused restore = %q, %v", got, err)
	}
}

// TestStandaloneUnits_PreflightRefusesAClaimedSecondTenant: a restore of two
// tenants the target does not hold, the second of whose ids the target
// claims, is refused by the preflight before either is created (round-13
// P1 #4).
func TestStandaloneUnits_PreflightRefusesAClaimedSecondTenant(t *testing.T) {
	ctx := context.Background()
	units := captureBarrierTenants(t, "acme", "globex")
	dst, dstStore, dstReg := barrierTenantNode(t)
	if err := kvOver(t, dstStore).Put(ctx, tenant.ComposeNamespace("globex", "sales")+"residual", []byte("live")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	selected := []service.BackupUnit{units["acme"].Unit, units["globex"].Unit}
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := dst.Provider("").CheckRestoreTargets(ctx, selected, false); !errors.As(err, &notEmpty) || notEmpty.Unit != units["globex"].Unit.Name() {
		t.Fatalf("CheckRestoreTargets = %v, want globex's *RestoreTargetNotEmptyError", err)
	}
	if _, err := dstReg.GetTenant("acme"); err == nil {
		t.Fatal("the refused preflight created acme")
	}
	// An unclaimed pair passes the preflight.
	clean, _, _ := barrierTenantNode(t)
	if err := clean.Provider("").CheckRestoreTargets(ctx, selected, false); err != nil {
		t.Fatalf("CheckRestoreTargets on a clean target: %v", err)
	}
}
