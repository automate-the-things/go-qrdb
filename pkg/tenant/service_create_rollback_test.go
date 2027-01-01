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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// refusingRecoverer is a registry migration-recovery pass that fails: the
// barrier registration it runs in fails with it.
func refusingRecoverer(refusal error) seal.MigrationRecoverer {
	return func(context.Context, seal.StorageBackend, string) error { return refusal }
}

// rootKeyLeavingRecoverer is a registry migration-recovery pass that leaves a
// root key behind at the barrier's root-key path, as a pass that rolled a
// migration forward does. The registry hands the pass the tenant's own
// barrier namespace, so the key lands where the barrier reads it: the
// barrier then refuses a fresh initialisation.
func rootKeyLeavingRecoverer() seal.MigrationRecoverer {
	return func(ctx context.Context, backend seal.StorageBackend, rootKeyPath string) error {
		// A well-formed sealed root key, as a recovered migration leaves
		// one: registration reads its strategy (and refuses an undecodable
		// one, #2615 review 9), so the create fails at initialize.
		return backend.Put(ctx, rootKeyPath, []byte(`{"strategy":"`+string(seal.StrategySystemBarrier)+`","note":"left by recovery"}`))
	}
}

// systemManagedEntitlements entitles a tenant to every dedicated isolation
// mode, system-managed included, on the default pool.
func systemManagedEntitlements() *quota.Entitlements {
	ents := volumeEntitlements()
	ents.AllowedIsolationModes = append(ents.AllowedIsolationModes, quota.IsolationModeBarrier)
	ents.AllowSystemManagedBarrier = true
	return ents
}

// newRecoveringService is a volume service whose registry runs recoverer
// over every barrier it registers.
func newRecoveringService(t *testing.T, recoverer seal.MigrationRecoverer, opts ...TenantServiceOption) (*TenantService, *seal.BarrierRegistry) {
	t.Helper()
	reg := newTestBarrierRegistry(t, seal.WithMigrationRecoverer(recoverer))
	svc, err := NewTenantService(seal.NewMemoryBackend(), reg, testLogger(),
		append([]TenantServiceOption{WithDefaultEntitlements(systemManagedEntitlements()),
			WithVolumeAllocator(volumeAllocatorFor(t, reg))}, opts...)...)
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	return svc, reg
}

// releaseRefusingAllocator is the real volume catalog with Release refused.
type releaseRefusingAllocator struct {
	volume.Allocator
	err error
}

func (r *releaseRefusingAllocator) Release(context.Context, string) error { return r.err }

// assertCreateLeftNothing fails t unless id has no record and no registered
// barrier, and, when reserved is false, no catalog Assignment.
func assertCreateLeftNothing(t *testing.T, svc *TenantService, reg *seal.BarrierRegistry, allocator volume.Allocator, id string, reserved bool) {
	t.Helper()
	ctx := context.Background()
	if _, err := svc.GetTenant(ctx, id); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("GetTenant after the failed create = %v, want ErrTenantNotFound", err)
	}
	if _, err := reg.GetTenant(id); !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("registry GetTenant after the failed create = %v, want seal.ErrTenantNotFound", err)
	}
	_, err := allocator.Resolve(ctx, id)
	var notFound *volume.AssignmentNotFoundError
	if reserved && err != nil {
		t.Fatalf("catalog Resolve = %v, want the reservation kept", err)
	}
	if !reserved && !errors.As(err, &notFound) {
		t.Fatalf("catalog Resolve = %v, want *volume.AssignmentNotFoundError: the reservation was not released", err)
	}
}

// A volume create whose barrier registration fails releases the capacity it
// reserved, and leaves no record and no barrier; a release that fails too is
// logged, and the registration failure is still the one reported.
func TestCreateTenant_Volume_RegistrationFailureReleasesTheReservation(t *testing.T) {
	ctx := context.Background()
	refusal := errors.New("recovery journal unreadable")
	for name, releaseErr := range map[string]error{
		"released":      nil,
		"release fails": errors.New("catalog unavailable"),
	} {
		t.Run(name, func(t *testing.T) {
			svc, reg := newRecoveringService(t, refusingRecoverer(refusal))
			catalog := volumeAllocatorFor(t, reg)
			if releaseErr != nil {
				svc.volumeAllocator = &releaseRefusingAllocator{Allocator: catalog, err: releaseErr}
			}
			_, err := svc.CreateTenant(ctx, "vol", "Vol", IsolationVolume, testFirstAdmin())
			var berr *BarrierError
			if !errors.As(err, &berr) || berr.Op != "register-volume" || berr.TenantID != "vol" || !errors.Is(err, refusal) {
				t.Fatalf("CreateTenant = %v, want a register-volume *BarrierError wrapping the refusal", err)
			}
			assertCreateLeftNothing(t, svc, reg, catalog, "vol", releaseErr != nil)
		})
	}
}

// A dedicated-barrier create whose barrier registration fails reports it as a
// register *BarrierError and leaves no record and no barrier.
func TestCreateTenant_Barrier_RegistrationFailure(t *testing.T) {
	ctx := context.Background()
	refusal := errors.New("recovery journal unreadable")
	svc, reg := newRecoveringService(t, refusingRecoverer(refusal))
	_, err := svc.CreateTenant(ctx, "ded", "Ded", IsolationBarrier, testFirstAdmin())
	var berr *BarrierError
	if !errors.As(err, &berr) || berr.Op != "register" || berr.TenantID != "ded" || !errors.Is(err, refusal) {
		t.Fatalf("CreateTenant = %v, want a register *BarrierError wrapping the refusal", err)
	}
	if _, err := svc.GetTenant(ctx, "ded"); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("GetTenant after the failed create = %v, want ErrTenantNotFound", err)
	}
	if _, err := reg.GetTenant("ded"); !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("registry GetTenant after the failed create = %v, want seal.ErrTenantNotFound", err)
	}
}

// A volume create that finds the id's barrier already registered on this
// node reports the id taken and keeps the reservation: the registration that
// holds the id may be using it.
func TestCreateTenant_Volume_RegisteredBarrierKeepsTheReservation(t *testing.T) {
	ctx := context.Background()
	svc, reg := newVolumeService(t)
	catalog := volumeAllocatorFor(t, reg)
	if _, err := catalog.Reserve(ctx, "vol", "default", volumePlacementPath("vol"), 0); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if _, _, err := reg.RegisterVolumeTenant(ctx, "vol", false); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "vol", "Vol", IsolationVolume, testFirstAdmin()); !errors.Is(err, ErrTenantAlreadyExists) {
		t.Fatalf("CreateTenant over a registered barrier = %v, want ErrTenantAlreadyExists", err)
	}
	if _, err := catalog.Resolve(ctx, "vol"); err != nil {
		t.Fatalf("catalog Resolve = %v, want the holder's reservation kept", err)
	}
	if _, err := reg.GetTenant("vol"); err != nil {
		t.Fatalf("registry GetTenant = %v, want the holder's barrier kept", err)
	}
	if _, err := svc.GetTenant(ctx, "vol"); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("GetTenant after the refused create = %v, want ErrTenantNotFound", err)
	}
}

// A system-managed create whose barrier refuses its initialisation
// unregisters the barrier, releases a volume tenant's reservation, and leaves
// no record, for a volume and a dedicated-barrier tenant alike.
func TestCreateTenant_SystemManaged_InitFailureUnregisters(t *testing.T) {
	ctx := context.Background()
	for _, isolation := range []IsolationType{IsolationVolume, IsolationBarrier} {
		t.Run(string(isolation), func(t *testing.T) {
			svc, reg := newRecoveringService(t, rootKeyLeavingRecoverer())
			_, err := svc.CreateTenant(ctx, "auto", "Auto", isolation, WithBarrierAutoUnseal(true), testFirstAdmin())
			var berr *BarrierError
			if !errors.As(err, &berr) || berr.Op != "initialize" || berr.TenantID != "auto" || !errors.Is(err, seal.ErrAlreadyInitialized) {
				t.Fatalf("CreateTenant = %v, want an initialize *BarrierError wrapping seal.ErrAlreadyInitialized", err)
			}
			if _, gerr := svc.GetTenant(ctx, "auto"); !errors.Is(gerr, ErrTenantNotFound) {
				t.Fatalf("GetTenant after the failed create = %v, want ErrTenantNotFound", gerr)
			}
			if _, gerr := reg.GetTenant("auto"); !errors.Is(gerr, seal.ErrTenantNotFound) {
				t.Fatalf("registry GetTenant after the failed create = %v, want seal.ErrTenantNotFound", gerr)
			}
			if isolation == IsolationVolume {
				assertCreateLeftNothing(t, svc, reg, volumeAllocatorFor(t, reg), "auto", false)
			}
		})
	}
}

// A volume create under default quotas reserves the quota's storage bytes on
// its pool.
func TestCreateTenant_Volume_ReservesTheDefaultStorageQuota(t *testing.T) {
	ctx := context.Background()
	reg := newTestBarrierRegistry(t)
	catalog := volumeAllocatorFor(t, reg)
	const quotaBytes = int64(64 << 20)
	svc, err := NewTenantService(seal.NewMemoryBackend(), reg, testLogger(),
		WithDefaultEntitlements(volumeEntitlements()), WithVolumeAllocator(catalog),
		WithDefaultQuotas(&quota.Quotas{MaxStorageBytes: new(int64(quotaBytes))}))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "vol", "Vol", IsolationVolume, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	a, err := catalog.Resolve(ctx, "vol")
	if err != nil {
		t.Fatalf("catalog Resolve: %v", err)
	}
	if a.ReservedBytes != quotaBytes || a.Pool != "default" {
		t.Fatalf("assignment = %+v, want %d bytes reserved on default", a, quotaBytes)
	}
}

// A create whose commit failed for any reason but a retire or an undo of its
// id only forgets the barrier it registered: the durable records may belong
// to a create that won the id, so its catalog Assignment stays.
func TestRollbackRegistration_OtherCauseOnlyUnregisters(t *testing.T) {
	ctx := context.Background()
	svc, reg := newVolumeService(t)
	catalog := volumeAllocatorFor(t, reg)
	if _, err := svc.CreateTenant(ctx, "vol", "Vol", IsolationVolume, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	svc.rollbackRegistration(ctx, "vol", IsolationVolume, errors.New("commit outcome unknown"))
	if _, err := reg.GetTenant("vol"); !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("registry GetTenant after the rollback = %v, want seal.ErrTenantNotFound", err)
	}
	if _, err := catalog.Resolve(ctx, "vol"); err != nil {
		t.Fatalf("catalog Resolve after the rollback = %v, want the Assignment kept", err)
	}
	if svc.undoAckHolds.held("vol") {
		t.Fatal("the rollback left the id's acknowledgement held")
	}
}
