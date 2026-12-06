package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

func tenantUnit(id string, record []byte) service.BackupUnit {
	return service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id, Record: record}
}

func refusedAsNotEmpty(err error) bool {
	var notEmpty *service.RestoreTargetNotEmptyError
	return errors.As(err, &notEmpty)
}

func TestStandaloneUnits_ClaimCheckDuringABootRestore(t *testing.T) {
	ctx := context.Background()
	rec := []byte(`{"id":"acme"}`)
	units := NewStandaloneUnits(nil)
	units.AttachSystem(memory.NewStorage(), nopFencer{})
	units.AttachCatalog(mapRecords{"acme": rec, "present": []byte(`{"id":"present"}`)})

	// Outside a boot restore a catalogued tenant is the target's own.
	if err := units.ClaimCheck(ctx, tenantUnit("acme", rec)); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck of a catalogued tenant = %v; want RestoreTargetNotEmptyError", err)
	}

	units.BeginBootRestore([]string{"present"})
	// The record the restore's system phase imported, identical to the
	// unit's, is the restore's own.
	if err := units.ClaimCheck(ctx, tenantUnit("acme", rec)); err != nil {
		t.Fatalf("ClaimCheck of a tenant the system phase imported = %v; want nil", err)
	}
	// A record that differs from the unit's is not the restore's.
	if err := units.ClaimCheck(ctx, tenantUnit("acme", []byte(`{"id":"acme","v":2}`))); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck with a differing record = %v; want RestoreTargetNotEmptyError", err)
	}
	// A tenant present when the restore began is the target's own.
	if err := units.ClaimCheck(ctx, tenantUnit("present", []byte(`{"id":"present"}`))); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck of a tenant present at the start = %v; want RestoreTargetNotEmptyError", err)
	}
	// An uncatalogued tenant with nothing in the shared store is free.
	if err := units.ClaimCheck(ctx, tenantUnit("fresh", nil)); err != nil {
		t.Fatalf("ClaimCheck of an unclaimed tenant = %v; want nil", err)
	}

	units.EndBootRestore()
	if err := units.ClaimCheck(ctx, tenantUnit("acme", rec)); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck after the boot restore ended = %v; want RestoreTargetNotEmptyError", err)
	}
}

func TestStandaloneUnits_ClaimCheckRefusesSharedStoreRecords(t *testing.T) {
	ctx := context.Background()
	stg := memory.NewStorage()
	seedSharedStore(t, stg, sharedTenantKey("held", "k"))
	units := NewStandaloneUnits(nil)
	units.AttachSystem(stg, nopFencer{})
	units.AttachCatalog(mapRecords{})

	if err := units.ClaimCheck(ctx, tenantUnit("held", nil)); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck of a tenant with shared-store records = %v; want RestoreTargetNotEmptyError", err)
	}
	if err := units.ClaimCheck(ctx, tenantUnit("other", nil)); err != nil {
		t.Fatalf("ClaimCheck of a tenant without records = %v; want nil", err)
	}
}
