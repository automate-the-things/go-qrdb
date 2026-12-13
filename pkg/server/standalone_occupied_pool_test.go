package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A tenant volume that outlived the node's data directory sits at the pool
// location a fresh registration resolves to. A restore of that tenant onto
// the fresh node is refused as an occupied target before it registers
// anything, and the volume's data is left where it is.
func TestStandaloneUnits_RestoreRefusesAnOccupiedPoolLocation(t *testing.T) {
	ctx := context.Background()
	src, _, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "acme"}})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	acme := capture.Units[0]

	dst, _, dstReg := barrierTenantNode(t)
	// The surviving volume: registered once, so it holds a store, then
	// forgotten by the node (its records gone), its directory left behind.
	if _, err := dstReg.RegisterBarrierTenant(ctx, "acme", true); err != nil {
		t.Fatalf("RegisterBarrierTenant: %v", err)
	}
	roots, err := dstReg.TenantDataRootCandidates(ctx, "acme")
	if err != nil || len(roots) != 1 {
		t.Fatalf("TenantDataRootCandidates = %v, %v", roots, err)
	}
	sentinel := filepath.Join(roots[0], "surviving-data")
	if err := os.WriteFile(sentinel, []byte("tenant data"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := dstReg.ReleaseTenant(ctx, "acme"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	if err := dstReg.DropTenantRecords(ctx, "acme"); err != nil {
		t.Fatalf("DropTenantRecords: %v", err)
	}

	err = dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data)
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit onto an occupied pool location = %v, want RestoreTargetNotEmptyError", err)
	}
	if got, err := os.ReadFile(sentinel); err != nil || string(got) != "tenant data" {
		t.Fatalf("the surviving volume's data after the refused restore = %q, %v", got, err)
	}
	if held, err := dstReg.HasTenantState(ctx, "acme"); err != nil || held {
		t.Fatalf("the refused restore left registry state for the tenant: %v, %v", held, err)
	}
}
