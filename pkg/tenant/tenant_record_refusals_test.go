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
	if err := svc.(*kvTenantService).RemoveTenantRecord(ctx, "acme"); !errors.As(err, &se) || !errors.Is(err, errKVFault) {
		t.Errorf("kv RemoveTenantRecord(store fault) = %v, want a StoreError wrapping the fault", err)
	}

	bsvc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	bsvc.store = &failingBackend{inner: bsvc.store, failDel: true}
	if err := bsvc.RemoveTenantRecord(ctx, "acme"); !errors.As(err, &se) || !errors.Is(err, errStoreFault) {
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
