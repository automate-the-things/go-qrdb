package server

import (
	"bytes"
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A tenant's lease-ownership records sit outside its namespaces but are
// its own: its unit carries them, and the system unit leaves them out, so
// a full restore's system phase never brings back a record the tenant
// phase then finds occupying the tenant's target.
func TestStandaloneUnits_SystemUnitLeavesOutTenantLeaseOwners(t *testing.T) {
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	owner := []byte(leaseOwnerKeyPrefix + "acme/7")
	if err := srcStore.Set(mvcc.EncodeDataKey(owner, 1), mvcc.EncodeValue([]byte("7"))); err != nil {
		t.Fatalf("Set lease owner: %v", err)
	}

	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{
		{Kind: service.BackupUnitSystem},
		{Kind: service.BackupUnitTenant, TenantID: "acme"},
	})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	system, acme := capture.Units[0], capture.Units[1]
	if system.Unit.Kind != service.BackupUnitSystem {
		system, acme = acme, system
	}
	if bytes.Contains(system.Data, owner) {
		t.Fatal("the system unit carries the tenant's lease-owner record")
	}

	dst, _, _ := barrierTenantNode(t)
	if err := dst.Provider("").RestoreUnit(ctx, system.Unit, system.Data); err != nil {
		t.Fatalf("RestoreUnit system: %v", err)
	}
	if err := dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); err != nil {
		t.Fatalf("RestoreUnit acme after the system unit: %v", err)
	}
}
