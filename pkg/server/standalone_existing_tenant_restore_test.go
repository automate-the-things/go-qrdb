package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestStandaloneUnits_OnlineRestoreIntoAnEmptyExistingTenant: a strict
// tenant's unit opens only under its registered, unsealed barrier, so an
// online restore of it goes to a tenant the target already holds. Such a
// tenant with no record in its logical scope is an empty target: the
// restore brings its data back. One holding a record of its own (written
// through the MVCC engine, so stored under encoded keys) is still refused.
func TestStandaloneUnits_OnlineRestoreIntoAnEmptyExistingTenant(t *testing.T) {
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	tenantKey := tenant.ComposeNamespace("acme", "sales") + "k"
	if err := kvOver(t, srcStore).Put(ctx, tenantKey, []byte("tenant-value")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "acme"}})
	if err != nil || len(capture.Units) != 1 {
		t.Fatalf("Capture = %v, %v; want the acme unit", capture, err)
	}
	acme := capture.Units[0]

	// The target holds acme (its barrier, the key holder) and nothing of
	// its data.
	dst, dstStore, dstReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, dst, dstReg, "acme")
	if err := dst.Provider("").CheckRestoreTargets(ctx, []service.BackupUnit{acme.Unit}, false); err != nil {
		t.Fatalf("CheckRestoreTargets on an empty existing tenant: %v", err)
	}
	if err := dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); err != nil {
		t.Fatalf("RestoreUnit into an empty existing tenant: %v", err)
	}
	if got, err := kvOver(t, dstStore).Get(ctx, tenantKey); err != nil || string(got) != "tenant-value" {
		t.Fatalf("tenant key after the restore = %q, %v; want %q", got, err, "tenant-value")
	}

	// A target tenant holding a record of its own is not empty.
	busy, busyStore, busyReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, busy, busyReg, "acme")
	own := tenant.ComposeNamespace("acme", "sales") + "own"
	if err := kvOver(t, busyStore).Put(ctx, own, []byte("live")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := busy.Provider("").CheckRestoreTargets(ctx, []service.BackupUnit{acme.Unit}, false); !errors.As(err, &notEmpty) {
		t.Fatalf("CheckRestoreTargets on a tenant with data = %v, want *RestoreTargetNotEmptyError", err)
	}
	if err := busy.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit into a tenant with data = %v, want *RestoreTargetNotEmptyError", err)
	}
	if got, err := kvOver(t, busyStore).Get(ctx, own); err != nil || string(got) != "live" {
		t.Fatalf("the refused restore touched the live record: %q, %v", got, err)
	}
	if _, err := kvOver(t, busyStore).Get(ctx, tenantKey); err == nil {
		t.Fatal("the refused restore imported a record")
	}
}
