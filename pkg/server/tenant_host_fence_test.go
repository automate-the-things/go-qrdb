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

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// newFenceTestHosts registers and initializes the system-managed volume
// tenant "vt", builds its Host through Services, and returns the barrier
// registry, the tenant's allocator and the Host registry.
func newFenceTestHosts(t *testing.T) (*seal.BarrierRegistry, volume.Allocator, *TenantHostRegistry) {
	t.Helper()
	reg := newVolumePooledRegistry(t)
	ctx := context.Background()
	allocVal, _ := testVolumeAllocators.Load(reg)
	alloc := allocVal.(volume.Allocator)
	sealtest.ReserveVolumeTenant(t, alloc, "vt")
	if _, _, err := reg.RegisterVolumeTenant(ctx, "vt", true); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, "vt", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services before the close: %v", err)
	}
	return reg, alloc, hostReg
}

// requireFencedThenAttach checks that Services refuses the closed tenant
// with ErrTenantFenced without rebuilding its Host, and that Attach, the
// explicit re-attach, lifts the fence.
func requireFencedThenAttach(t *testing.T, hostReg *TenantHostRegistry) {
	t.Helper()
	ctx := context.Background()
	if _, err := hostReg.Services(ctx, "vt"); !errors.Is(err, ErrTenantFenced) {
		t.Fatalf("Services after the close = %v, want ErrTenantFenced", err)
	}
	if hostReg.Started("vt") {
		t.Fatal("Services rebuilt the Host of a fenced tenant")
	}
	if err := hostReg.Attach(ctx, "vt"); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if hostReg.isFenced("vt") {
		t.Fatal("Attach did not lift the fence")
	}
	if svcs, err := hostReg.Services(ctx, "vt"); err != nil || svcs == nil {
		t.Fatalf("Services after Attach = %v, %v", svcs, err)
	}
}

func TestTenantHostFence_PoolSealClose(t *testing.T) {
	_, alloc, hostReg := newFenceTestHosts(t)
	ctx := context.Background()
	a, err := alloc.Resolve(ctx, "vt")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := CloseTenantStoresForPool(ctx, alloc, hostReg, a.Pool); err != nil {
		t.Fatalf("CloseTenantStoresForPool: %v", err)
	}
	requireFencedThenAttach(t, hostReg)
}

func TestTenantHostFence_TeardownClose(t *testing.T) {
	_, _, hostReg := newFenceTestHosts(t)
	closer := &tenantRuntimeCloser{hosts: hostReg}
	if err := closer.CloseTenantRuntime(context.Background(), "vt"); err != nil {
		t.Fatalf("CloseTenantRuntime: %v", err)
	}
	requireFencedThenAttach(t, hostReg)
}

// failingCloseBarriers fails the barrier half of a move-source close, after
// the Host closed: the move hold is released with the key still in memory.
type failingCloseBarriers struct {
	reg *seal.BarrierRegistry
}

var errFenceTestBarrierClose = errors.New("barrier close failed")

func (*failingCloseBarriers) CloseVolumeTenant(context.Context, string) error {
	return errFenceTestBarrierClose
}

func (b *failingCloseBarriers) ReopenVolumeTenant(ctx context.Context, tenantID string) error {
	return b.reg.ReopenVolumeTenant(ctx, tenantID)
}

func TestTenantHostFence_MoveSourceClose(t *testing.T) {
	reg, _, hostReg := newFenceTestHosts(t)
	ctx := context.Background()
	closer, err := NewMoveStoreCloser(nil, reg, nil, 0, WithMoveTenantHosts(hostReg))
	if err != nil {
		t.Fatalf("NewMoveStoreCloser: %v", err)
	}
	hostReg.SetMoveHold(closer)
	// A completed move-source close hands the tenant over: it stays fenced
	// on the source, and no request rebuilds its Host there.
	if err := closer.CloseTenantStores(ctx, "vt"); err != nil {
		t.Fatalf("CloseTenantStores: %v", err)
	}
	if !hostReg.isFenced("vt") {
		t.Fatal("the move-source close did not fence the tenant")
	}
	if _, err := hostReg.Services(ctx, "vt"); err == nil {
		t.Fatal("Services served the tenant after the move-source close")
	}
	if hostReg.Started("vt") {
		t.Fatal("Services rebuilt the Host on the move source")
	}
	// The move's reopen is the explicit re-attach.
	if err := closer.OpenTenantStores(ctx, "vt"); err != nil {
		t.Fatalf("OpenTenantStores: %v", err)
	}
	if hostReg.isFenced("vt") {
		t.Fatal("the move's reopen did not lift the fence")
	}
	if svcs, err := hostReg.Services(ctx, "vt"); err != nil || svcs == nil {
		t.Fatalf("Services after the reopen = %v, %v", svcs, err)
	}
}

// TestTenantHostFence_FailedMoveCloseUnfences covers #1921: a barrier close
// that fails during a move leaves the barrier registered, so the move's
// uncopied abort sees the tenant open and skips its reopen. The failed close
// itself must re-attach the Host, so the tenant serves on the source again
// with no reopen and no restart.
func TestTenantHostFence_FailedMoveCloseUnfences(t *testing.T) {
	reg, _, hostReg := newFenceTestHosts(t)
	ctx := context.Background()
	closer, err := NewMoveStoreCloser(nil, &failingCloseBarriers{reg: reg}, nil, 0, WithMoveTenantHosts(hostReg))
	if err != nil {
		t.Fatalf("NewMoveStoreCloser: %v", err)
	}
	hostReg.SetMoveHold(closer)
	if err := closer.CloseTenantStores(ctx, "vt"); !errors.Is(err, errFenceTestBarrierClose) {
		t.Fatalf("CloseTenantStores = %v, want the barrier close error", err)
	}
	if closer.HoldsTenant("vt") {
		t.Fatal("a failed close kept the move hold")
	}
	if _, err := reg.GetTenant("vt"); err != nil {
		t.Fatalf("the failed close unregistered the barrier: %v", err)
	}
	// The abort reopens nothing: the tenant serves without it.
	if hostReg.isFenced("vt") {
		t.Fatal("the failed move close left the tenant fenced")
	}
	if !hostReg.Started("vt") {
		t.Fatal("the failed move close did not re-attach the Host")
	}
	if svcs, err := hostReg.Services(ctx, "vt"); err != nil || svcs == nil {
		t.Fatalf("Services after the failed close = %v, %v", svcs, err)
	}
	if len(closer.PendingReopen()) != 0 {
		t.Fatalf("PendingReopen = %v, want none", closer.PendingReopen())
	}
	// A later move of the same tenant still closes and fences it.
	ok, err := NewMoveStoreCloser(nil, reg, nil, 0, WithMoveTenantHosts(hostReg))
	if err != nil {
		t.Fatalf("NewMoveStoreCloser: %v", err)
	}
	hostReg.SetMoveHold(ok)
	if err := ok.CloseTenantStores(ctx, "vt"); err != nil {
		t.Fatalf("CloseTenantStores on the retry: %v", err)
	}
	if !hostReg.isFenced("vt") || hostReg.Started("vt") {
		t.Fatal("the retried move close did not fence the tenant")
	}
}

// failingAttachHosts fails every Attach, so the re-attach after a failed
// move close cannot rebuild the Host.
type failingAttachHosts struct {
	*TenantHostRegistry
}

var errFenceTestAttach = errors.New("attach failed")

func (failingAttachHosts) Attach(context.Context, string) error {
	return errFenceTestAttach
}

// TestTenantHostFence_FailedMoveCloseReattachFails covers a failed move close
// whose re-attach fails too: the fence is lifted anyway, so the next request
// rebuilds the Host.
func TestTenantHostFence_FailedMoveCloseReattachFails(t *testing.T) {
	reg, _, hostReg := newFenceTestHosts(t)
	ctx := context.Background()
	closer, err := NewMoveStoreCloser(nil, &failingCloseBarriers{reg: reg}, nil, 0,
		WithMoveTenantHosts(failingAttachHosts{hostReg}))
	if err != nil {
		t.Fatalf("NewMoveStoreCloser: %v", err)
	}
	hostReg.SetMoveHold(closer)
	err = closer.CloseTenantStores(ctx, "vt")
	if !errors.Is(err, errFenceTestBarrierClose) || !errors.Is(err, errFenceTestAttach) {
		t.Fatalf("CloseTenantStores = %v, want the barrier close and attach errors", err)
	}
	if hostReg.isFenced("vt") {
		t.Fatal("a failed re-attach left the tenant fenced")
	}
	if svcs, err := hostReg.Services(ctx, "vt"); err != nil || svcs == nil {
		t.Fatalf("Services after the failed re-attach = %v, %v", svcs, err)
	}
}

// A sealed barrier refuses the rebuild itself, and its unseal is the
// explicit re-open: CloseFenced does not fence it.
func TestTenantHostFence_SealedBarrierNotFenced(t *testing.T) {
	reg, _, hostReg := newFenceTestHosts(t)
	if err := reg.SealTenant("vt"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if err := hostReg.CloseFenced("vt"); err != nil {
		t.Fatalf("CloseFenced: %v", err)
	}
	if hostReg.isFenced("vt") {
		t.Fatal("CloseFenced fenced a sealed tenant")
	}
	if _, err := hostReg.Services(context.Background(), "vt"); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("Services on the sealed tenant = %v, want seal.ErrSealed", err)
	}
}

// fenceTestTeardown runs the teardown's fenced close of "vt" and then
// destroys its barrier, as a tenant delete does, leaving the fence entry
// set on the released barrier.
func fenceTestTeardown(t *testing.T, reg *seal.BarrierRegistry, hostReg *TenantHostRegistry) {
	t.Helper()
	ctx := context.Background()
	closer := &tenantRuntimeCloser{hosts: hostReg}
	if err := closer.CloseTenantRuntime(ctx, "vt"); err != nil {
		t.Fatalf("CloseTenantRuntime: %v", err)
	}
	if !hostReg.isFenced("vt") {
		t.Fatal("the teardown close did not fence the tenant")
	}
	if err := reg.DestroyTenant(ctx, "vt"); err != nil {
		t.Fatalf("DestroyTenant: %v", err)
	}
}

// TestTenantHostFence_ReCreatedTenantNotFenced: a teardown fences the
// tenant and destroys its barrier; a tenant re-created under the same id
// registers a new barrier, which the old fence must not refuse (Tenant
// review round 2 on #1921).
func TestTenantHostFence_ReCreatedTenantNotFenced(t *testing.T) {
	reg, alloc, hostReg := newFenceTestHosts(t)
	ctx := context.Background()
	fenceTestTeardown(t, reg, hostReg)

	sealtest.ReserveVolumeTenant(t, alloc, "vt")
	if _, _, err := reg.RegisterVolumeTenant(ctx, "vt", true); err != nil {
		t.Fatalf("RegisterVolumeTenant again: %v", err)
	}
	if err := reg.InitializeTenant(ctx, "vt", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant again: %v", err)
	}
	if svcs, err := hostReg.Services(ctx, "vt"); err != nil || svcs == nil {
		t.Fatalf("Services on the re-created tenant = %v, %v; want its Host", svcs, err)
	}
	if hostReg.isFenced("vt") {
		t.Fatal("the released barrier's fence outlived the re-created tenant's build")
	}
}

// TestTenantHostFence_DestroyedFencePruned: the fence of a destroyed
// tenant does not stay in the registry until a request for that id comes:
// the next CloseFenced, of any tenant, drops it.
func TestTenantHostFence_DestroyedFencePruned(t *testing.T) {
	reg, _, hostReg := newFenceTestHosts(t)
	fenceTestTeardown(t, reg, hostReg)
	if err := hostReg.CloseFenced("other"); err != nil {
		t.Fatalf("CloseFenced(other): %v", err)
	}
	if hostReg.isFenced("vt") {
		t.Fatal("the fence of a destroyed tenant survived the next CloseFenced")
	}
	if hostReg.isFenced("other") {
		t.Fatal("CloseFenced fenced a tenant with no registered barrier")
	}
}
