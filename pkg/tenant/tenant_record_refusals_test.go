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
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// TestTenantRecord_RefusesEmptyIDAndBadRecords covers the input checks of
// TenantRecord and RestoreTenantRecord on the no-seal service.
func TestTenantRecord_RefusesEmptyIDAndBadRecords(t *testing.T) {
	ctx := context.Background()
	svc, err := NewKVTenantService(newMemKVStore(), testLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	kv := svc.(*kvTenantService)
	if _, err := kv.TenantRecord(ctx, ""); !errors.Is(err, ErrEmptyTenantID) {
		t.Errorf("TenantRecord(\"\") = %v, want ErrEmptyTenantID", err)
	}
	if err := kv.RestoreTenantRecord(ctx, "", []byte("{}")); !errors.Is(err, ErrEmptyTenantID) {
		t.Errorf("RestoreTenantRecord(\"\") = %v, want ErrEmptyTenantID", err)
	}
	var se *StoreError
	if err := kv.RestoreTenantRecord(ctx, "acme", []byte("not json")); !errors.As(err, &se) || se.Op != "unmarshal" {
		t.Errorf("RestoreTenantRecord(bad json) = %v, want an unmarshal StoreError", err)
	}
}

// TestRestoreTenantRecord_RefusesWhatCreateWouldNotWrite: a backup's record
// with a reserved id, or an isolation type, isolation policy or status this
// node does not know, is refused by both services and none is stored.
func TestRestoreTenantRecord_RefusesWhatCreateWouldNotWrite(t *testing.T) {
	ctx := context.Background()
	storeErr := func(err error) bool {
		var se *StoreError
		return errors.As(err, &se) && se.Op == "restore"
	}
	cases := []struct {
		name, id, record string
		refused          func(error) bool
	}{
		{"reserved id", "_internal", `{"id":"_internal","isolation_type":"prefix","status":"active"}`, func(err error) bool {
			var re *ReservedTenantIDError
			return errors.As(err, &re)
		}},
		{"unknown isolation type", "acme", `{"id":"acme","isolation_type":"enclave","status":"active"}`, storeErr},
		{"no isolation type", "acme", `{"id":"acme","isolation_type":"","status":"active"}`, storeErr},
		{"unknown isolation policy", "acme", `{"id":"acme","isolation_type":"prefix","isolation_policy":"lax","status":"active"}`, func(err error) bool {
			var pe *InvalidIsolationPolicyError
			return errors.As(err, &pe)
		}},
		{"unknown status", "acme", `{"id":"acme","isolation_type":"prefix","status":"paused"}`, func(err error) bool {
			var se *InvalidStatusError
			return errors.As(err, &se)
		}},
	}
	for name, svc := range newTenantRecordServices(t) {
		for _, tc := range cases {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				if err := svc.RestoreTenantRecord(ctx, tc.id, []byte(tc.record)); !tc.refused(err) {
					t.Errorf("RestoreTenantRecord = %v, want the record refused", err)
				}
				if got, err := svc.TenantRecord(ctx, tc.id); err != nil || got != nil {
					t.Errorf("TenantRecord after the refused restore = %q, %v; want nil, nil", got, err)
				}
			})
		}
	}
}

// TestRestoreTenantRecord_KVServiceRefusesABarrierTenant: the no-seal
// service cannot serve a tenant behind its own barrier, so it does not take
// its record.
func TestRestoreTenantRecord_KVServiceRefusesABarrierTenant(t *testing.T) {
	ctx := context.Background()
	for _, isolation := range []IsolationType{IsolationBarrier, IsolationVolume, IsolationRaft} {
		t.Run(string(isolation), func(t *testing.T) {
			svc := newTenantRecordServices(t)["kv"]
			record := []byte(`{"id":"acme","isolation_type":"` + string(isolation) + `","status":"active"}`)
			if err := svc.RestoreTenantRecord(ctx, "acme", record); !errors.Is(err, ErrBarrierIsolationUnavailable) {
				t.Errorf("RestoreTenantRecord = %v, want ErrBarrierIsolationUnavailable", err)
			}
			if got, err := svc.TenantRecord(ctx, "acme"); err != nil || got != nil {
				t.Errorf("TenantRecord after the refused restore = %q, %v; want nil, nil", got, err)
			}
		})
	}
}

// goneRecordKV refuses every fenced create, as a store does whose record
// was removed between the refusal and the next read.
type goneRecordKV struct{ *memKVStore }

func (goneRecordKV) PutIfAllAbsent(context.Context, string, []byte, ...string) (bool, error) {
	return false, nil
}

// TestRestoreTenantRecord_RefusesWhenTheHeldRecordIsNotReadable: a restore
// that did not write its record succeeds only on a record the catalog holds
// and can read.
func TestRestoreTenantRecord_RefusesWhenTheHeldRecordIsNotReadable(t *testing.T) {
	ctx := context.Background()
	record := []byte(`{"id":"acme","isolation_type":"prefix","status":"active"}`)

	svc, err := NewKVTenantService(goneRecordKV{newMemKVStore()}, testLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	if err := svc.(*kvTenantService).RestoreTenantRecord(ctx, "acme", record); !errors.Is(err, ErrTenantNotFound) {
		t.Errorf("RestoreTenantRecord(record gone) = %v, want ErrTenantNotFound", err)
	}

	store := newMemKVStore()
	store.data[metadataPrefix+"acme"] = []byte("not json")
	svc, err = NewKVTenantService(store, testLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	var se *StoreError
	if err := svc.(*kvTenantService).RestoreTenantRecord(ctx, "acme", record); !errors.As(err, &se) || se.Op != "unmarshal" {
		t.Errorf("RestoreTenantRecord(unreadable record held) = %v, want an unmarshal StoreError", err)
	}
	if err := svc.(*kvTenantService).RemoveTenantRecord(ctx, "acme", record); !errors.As(err, &se) || se.Op != "unmarshal" {
		t.Errorf("RemoveTenantRecord(unreadable record held) = %v, want an unmarshal StoreError", err)
	}
}

// TestRemoveTenantRecord_RefusesAStoreWithoutAGuardedDelete: a store that
// cannot compare before it deletes is refused, not deleted from blindly.
func TestRemoveTenantRecord_RefusesAStoreWithoutAGuardedDelete(t *testing.T) {
	err := removeTenantRecord(context.Background(), nil, struct{}{}, "acme", []byte("{}"))
	if !errors.Is(err, ErrTenantUpdateNotAtomic) {
		t.Errorf("removeTenantRecord = %v, want ErrTenantUpdateNotAtomic", err)
	}
}

// deleteFaultBackend is a backend whose guarded delete fails.
type deleteFaultBackend struct{ seal.StorageBackend }

func (deleteFaultBackend) CompareAndDelete(context.Context, string, []byte) (bool, error) {
	return false, errStoreFault
}

// TestTenantRecord_RemoveSurfacesStoreFaults covers RemoveTenantRecord's
// store-failure return on both services.
func TestTenantRecord_RemoveSurfacesStoreFaults(t *testing.T) {
	ctx := context.Background()

	store := newMemKVStore()
	svc, err := NewKVTenantService(store, testLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	store.err = errKVFault
	var se *StoreError
	if err := svc.(*kvTenantService).RemoveTenantRecord(ctx, "acme", []byte("{}")); !errors.As(err, &se) || !errors.Is(err, errKVFault) {
		t.Errorf("kv RemoveTenantRecord(store fault) = %v, want a StoreError wrapping the fault", err)
	}

	bsvc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	bsvc.store = deleteFaultBackend{bsvc.store}
	if err := bsvc.RemoveTenantRecord(ctx, "acme", []byte("{}")); !errors.As(err, &se) || !errors.Is(err, errStoreFault) {
		t.Errorf("RemoveTenantRecord(store fault) = %v, want a StoreError wrapping the fault", err)
	}
}

// TestTenantBarrierOfficerRevoke_RefusesEmptyUsername covers the username check.
func TestTenantBarrierOfficerRevoke_RefusesEmptyUsername(t *testing.T) {
	svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	var be *BarrierError
	_, err = svc.TenantBarrierOfficerRevoke(context.Background(), "acme", "", 1)
	if !errors.As(err, &be) || be.Op != "officer-revoke" || !errors.Is(err, ceremony.ErrMissingUsername) {
		t.Errorf("TenantBarrierOfficerRevoke(no username) = %v, want ErrMissingUsername", err)
	}
}

// releaseFailAllocator is a volume.Allocator whose Release always fails.
type releaseFailAllocator struct {
	volume.Allocator
	released []string
}

func (a *releaseFailAllocator) Release(_ context.Context, tenantID string) error {
	a.released = append(a.released, tenantID)
	return errStoreFault
}

// TestReleaseVolumeReservation_LogsAFailedRelease covers the failed-release
// branch: the release is attempted and its failure does not panic.
func TestReleaseVolumeReservation_LogsAFailedRelease(t *testing.T) {
	svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	alloc := &releaseFailAllocator{}
	svc.volumeAllocator = alloc
	svc.releaseVolumeReservation(context.Background(), "acme", "pool-a", "register")
	if len(alloc.released) != 1 || alloc.released[0] != "acme" {
		t.Errorf("released = %v, want [acme]", alloc.released)
	}
}

// TestReconcileProvisioning_CollectsFailedUndos covers the undo-failure
// branch: the pass goes on past a failed undo and reports every failure.
func TestReconcileProvisioning_CollectsFailedUndos(t *testing.T) {
	now := time.Now()
	old := now.Add(-2 * ProvisioningReconcileAge)
	list := func(context.Context) ([]TenantInfo, error) {
		return []TenantInfo{
			{ID: "stuck-a", Status: StatusProvisioning, CreatedAt: old},
			{ID: "stuck-b", Status: StatusProvisioning, CreatedAt: old},
			{ID: "done", Status: StatusProvisioning, CreatedAt: old},
		}, nil
	}
	undo := func(_ context.Context, id string) error {
		if id == "done" {
			return nil
		}
		return errStoreFault
	}
	undone, err := reconcileProvisioning(context.Background(), testLogger(), list, undo, now)
	var pe *ProvisioningReconcileError
	if !errors.As(err, &pe) || len(pe.Failed) != 2 || !errors.Is(pe.Failed["stuck-a"], errStoreFault) {
		t.Fatalf("reconcileProvisioning err = %v, want both failed undos", err)
	}
	if len(undone) != 1 || undone[0] != "done" {
		t.Errorf("undone = %v, want [done]", undone)
	}
}

// TestKVTenantService_BarrierInitStepsNotEnabled covers the no-seal service's
// two-step init refusals.
func TestKVTenantService_BarrierInitStepsNotEnabled(t *testing.T) {
	ctx := context.Background()
	svc, err := NewKVTenantService(newMemKVStore(), testLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	kv := svc.(*kvTenantService)
	if _, err := kv.TenantBarrierInitBegin(ctx, &TenantBarrierInitBeginRequest{}); !errors.Is(err, ErrBarrierNotEnabled) {
		t.Errorf("TenantBarrierInitBegin = %v, want ErrBarrierNotEnabled", err)
	}
	if _, err := kv.TenantBarrierInitComplete(ctx, &TenantBarrierInitCompleteRequest{}); !errors.Is(err, ErrBarrierNotEnabled) {
		t.Errorf("TenantBarrierInitComplete = %v, want ErrBarrierNotEnabled", err)
	}
	if kv.HomeRetirer() != nil {
		t.Error("HomeRetirer() before SetHomeRetirer is not nil")
	}
}

// TestTenantErrorMessages covers the messages and unwrapping of the
// first-admin, home-store and reconcile error types.
func TestTenantErrorMessages(t *testing.T) {
	cause := errors.New("bind refused")
	undo := errors.New("undo refused")

	if msg := (&FirstAdminRequiredError{TenantID: "acme"}).Error(); !strings.Contains(msg, "acme") {
		t.Errorf("FirstAdminRequiredError = %q, want the tenant id", msg)
	}

	plain := &FirstAdminBindError{TenantID: "acme", Cause: cause}
	if msg := plain.Error(); !strings.Contains(msg, "bind refused") || strings.Contains(msg, "undo failed") {
		t.Errorf("FirstAdminBindError = %q", msg)
	}
	if !errors.Is(plain, cause) || errors.Is(plain, undo) {
		t.Error("FirstAdminBindError without undo error unwraps wrongly")
	}
	both := &FirstAdminBindError{TenantID: "acme", Cause: cause, UndoErr: undo}
	if msg := both.Error(); !strings.Contains(msg, "undo failed: undo refused") {
		t.Errorf("FirstAdminBindError with undo error = %q", msg)
	}
	if !errors.Is(both, cause) || !errors.Is(both, undo) {
		t.Error("FirstAdminBindError does not unwrap to both errors")
	}

	if msg := (&TenantListUnsupportedError{}).Error(); msg == "" {
		t.Error("TenantListUnsupportedError has an empty message")
	}

	rec := &ProvisioningReconcileError{Failed: map[string]error{"acme": cause}}
	if msg := rec.Error(); !strings.Contains(msg, "acme: bind refused") {
		t.Errorf("ProvisioningReconcileError = %q", msg)
	}
}

// TestTenantHelpers covers FirstAdminOf, ValidateTenantID and DescribeRegistration.
func TestTenantHelpers(t *testing.T) {
	if FirstAdminOf() != nil {
		t.Error("FirstAdminOf() with no option is not nil")
	}
	if FirstAdminOf(testFirstAdmin()) == nil {
		t.Error("FirstAdminOf(first admin option) is nil")
	}

	if err := ValidateTenantID("acme"); err != nil {
		t.Errorf("ValidateTenantID(acme) = %v", err)
	}
	var re *ReservedTenantIDError
	if err := ValidateTenantID("_internal"); !errors.As(err, &re) {
		t.Errorf("ValidateTenantID(_internal) = %v, want a ReservedTenantIDError", err)
	}

	got := DescribeRegistration(&TenantInfo{ID: "acme"}, RegistrationModeOpen)
	if got.TenantID != "acme" || got.Mode != RegistrationModeInherit || got.Effective != RegistrationModeOpen {
		t.Errorf("DescribeRegistration(inherit) = %+v", got)
	}
	got = DescribeRegistration(&TenantInfo{ID: "acme", RegistrationMode: RegistrationModeInviteOnly}, RegistrationModeOpen)
	if got.Mode != RegistrationModeInviteOnly || got.Effective != RegistrationModeInviteOnly {
		t.Errorf("DescribeRegistration(invite-only) = %+v", got)
	}
}
