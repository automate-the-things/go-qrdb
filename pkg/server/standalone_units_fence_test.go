package server

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// failingFencer refuses every system fence.
type failingFencer struct{ err error }

func (f failingFencer) Fence(context.Context) (func(), error) { return nil, f.err }

func TestStandaloneUnits_FenceWithoutASystemFencerHoldsOnlyTheTenants(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	units := NewStandaloneUnits(nil)
	units.AttachTenants(nil, hostReg)

	release, err := units.Fence(context.Background())
	if err != nil {
		t.Fatalf("Fence: %v", err)
	}
	if _, ok := hostReg.writes.admit(); ok {
		t.Fatal("a tenant write was admitted while the backup fence is held")
	}
	release()
	done, ok := hostReg.writes.admit()
	if !ok {
		t.Fatal("a tenant write was refused after the backup fence was released")
	}
	done()
}

func TestStandaloneUnits_FailedSystemFenceReleasesTheTenants(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	boom := errors.New("system fence refused")
	units := NewStandaloneUnits(nil)
	units.AttachSystem(memory.NewStorage(), failingFencer{err: boom})
	units.AttachTenants(nil, hostReg)

	if release, err := units.Fence(context.Background()); !errors.Is(err, boom) || release != nil {
		t.Fatalf("Fence with a failing system fencer = %v, release %v; want %v and no release", err, release != nil, boom)
	}
	// The tenant fence the call took first is released again.
	done, ok := hostReg.writes.admit()
	if !ok {
		t.Fatal("tenant writes stay fenced after the system fence failed")
	}
	done()
}

func TestStandaloneUnits_FenceHonoursContextWhileTenantsAreHeld(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	units := NewStandaloneUnits(nil)
	units.AttachTenants(nil, hostReg)

	held, err := hostReg.FenceWrites(context.Background())
	if err != nil {
		t.Fatalf("FenceWrites: %v", err)
	}
	defer held()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := units.Fence(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Fence while another backup holds the tenants = %v; want context.DeadlineExceeded", err)
	}
}

func TestTenantWriteFence_SecondHoldWaitsForTheFirstRelease(t *testing.T) {
	var f tenantWriteFence
	first, err := f.hold(context.Background())
	if err != nil {
		t.Fatalf("first hold: %v", err)
	}

	// A second holder whose context ends while the first holds leaves the
	// fence held by the first.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := f.hold(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second hold under a held fence = %v; want context.DeadlineExceeded", err)
	}
	if _, ok := f.admit(); ok {
		t.Fatal("a write was admitted after a waiting holder gave up")
	}

	// A second holder that waits takes the fence once the first releases.
	got := make(chan error, 1)
	var second func()
	go func() {
		var err error
		second, err = f.hold(context.Background())
		got <- err
	}()
	select {
	case err := <-got:
		t.Fatalf("second hold returned (%v) before the first release", err)
	case <-time.After(20 * time.Millisecond):
	}
	first()
	if err := <-got; err != nil {
		t.Fatalf("second hold after release: %v", err)
	}
	if _, ok := f.admit(); ok {
		t.Fatal("a write was admitted while the second holder holds the fence")
	}
	second()
	done, ok := f.admit()
	if !ok {
		t.Fatal("a write was refused after both holders released")
	}
	done()
}

func TestTenantWriteFence_HoldGivesUpOnAWriteInFlight(t *testing.T) {
	var f tenantWriteFence
	write, ok := f.admit()
	if !ok {
		t.Fatal("admit on an open fence refused")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := f.hold(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("hold while a write is in flight = %v; want context.DeadlineExceeded", err)
	}
	// The abandoned hold left the fence open: new writes are admitted.
	other, ok := f.admit()
	if !ok {
		t.Fatal("a write was refused after the hold gave up")
	}
	other()
	write()
	release, err := f.hold(context.Background())
	if err != nil {
		t.Fatalf("hold after the writes finished: %v", err)
	}
	release()
}

func TestManagerDatabaseOpener_PassesTheManagersRefusalThrough(t *testing.T) {
	m := database.NewManager(slog.New(slog.DiscardHandler), t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	open := ManagerDatabaseOpener(m)
	err := open(context.Background(), "acme", "missing")
	if err == nil {
		t.Fatal("opening a database with no catalog attached succeeded")
	}
	_, want := m.Open(context.Background(), "acme", "missing")
	if want == nil || err.Error() != want.Error() {
		t.Fatalf("opener error = %v; want the manager's %v", err, want)
	}
}
