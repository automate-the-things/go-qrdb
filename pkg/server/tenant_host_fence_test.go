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
	if hostReg.Fenced("vt") {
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
	if _, err := hostReg.Services(ctx, "vt"); !errors.Is(err, ErrTenantFenced) {
		t.Fatalf("Services after the failed close = %v, want ErrTenantFenced", err)
	}
	if hostReg.Started("vt") {
		t.Fatal("Services rebuilt the Host on the move source")
	}
	// The move's reopen is the explicit re-attach.
	if err := closer.OpenTenantStores(ctx, "vt"); err != nil {
		t.Fatalf("OpenTenantStores: %v", err)
	}
	if hostReg.Fenced("vt") {
		t.Fatal("the move's reopen did not lift the fence")
	}
	if svcs, err := hostReg.Services(ctx, "vt"); err != nil || svcs == nil {
		t.Fatalf("Services after the reopen = %v, %v", svcs, err)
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
	if hostReg.Fenced("vt") {
		t.Fatal("CloseFenced fenced a sealed tenant")
	}
	if _, err := hostReg.Services(context.Background(), "vt"); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("Services on the sealed tenant = %v, want seal.ErrSealed", err)
	}
}
