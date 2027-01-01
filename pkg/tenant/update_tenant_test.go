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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// TestUpdateTenant_Success verifies that non-empty patch fields are applied and
// the returned TenantInfo reflects the changes.
func TestUpdateTenant_Success(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()

	_, err := svc.CreateTenant(ctx, "t-update", "Original Name", "", testFirstAdmin())
	if err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	updated, err := svc.UpdateTenant(ctx, "t-update", TenantPatch{Name: "New Name"})
	if err != nil {
		t.Fatalf("UpdateTenant: %v", err)
	}
	if updated.Name != "New Name" {
		t.Errorf("expected Name %q, got %q", "New Name", updated.Name)
	}
	if updated.UpdatedAt.IsZero() {
		t.Error("expected UpdatedAt to be set")
	}

	// Verify the change persists in the store.
	got, err := svc.GetTenant(ctx, "t-update")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if got.Name != "New Name" {
		t.Errorf("persisted Name = %q, want %q", got.Name, "New Name")
	}
}

// TestUpdateTenant_BarrierWithoutVolumePoolRefused proves an isolation change
// to barrier on a node whose barrier registry has no volume pool is refused
// with seal.ErrPoolNotConfigured and leaves the tenant as it was, as
// CreateTenant refuses a barrier tenant there (go-qrdb#2108). Before the
// guard the change was written although no barrier could ever be registered
// for the tenant.
func TestUpdateTenant_BarrierWithoutVolumePoolRefused(t *testing.T) {
	allocator, _, _ := sealtest.ShareableVolumeComponents(t)
	cases := []struct {
		name string
		opts []seal.Option
	}{
		{name: "no volume allocator"},
		// A node with the seal subsystem on and no storage.volume_pools: the
		// registry has its allocator and resolver, and the resolver no pool.
		{name: "allocator and resolver with no pool", opts: []seal.Option{
			seal.WithVolumeAllocator(allocator),
			seal.WithVolumeResolver(noPoolsResolver{}),
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			system, err := seal.NewStorageBarrier(testLogger(), seal.NewMemoryBackend(), seal.BarrierConfig{
				RootKeyPath: "system/root-key",
			}, testSoftwareStrategy(t))
			if err != nil {
				t.Fatalf("NewStorageBarrier: %v", err)
			}
			if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			reg, err := seal.NewBarrierRegistry(testLogger(), system, tc.opts...)
			if err != nil {
				t.Fatalf("NewBarrierRegistry: %v", err)
			}
			svc, err := NewTenantService(seal.NewMemoryBackend(), reg, testLogger())
			if err != nil {
				t.Fatalf("NewTenantService: %v", err)
			}
			if _, err := svc.CreateTenant(ctx, "t-nopool", "No Pool", "", testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}

			_, err = svc.UpdateTenant(ctx, "t-nopool", TenantPatch{IsolationType: IsolationBarrier})
			if !errors.Is(err, seal.ErrPoolNotConfigured) {
				t.Fatalf("UpdateTenant(barrier) without a volume pool = %v, want seal.ErrPoolNotConfigured", err)
			}
			got, err := svc.GetTenant(ctx, "t-nopool")
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			if got.IsolationType != IsolationPrefix {
				t.Errorf("isolation after the refused change = %q, want %q", got.IsolationType, IsolationPrefix)
			}
		})
	}
}

// TestCreateTenant_BarrierWithoutVolumePoolRefused proves a barrier create on
// a seal-enabled registry with no volume pool, and no per-tenant Pebble
// registry either, is refused with seal.ErrPoolNotConfigured inside the
// register *BarrierError (the 422 errclass maps it to), not with
// seal.ErrPerTenantRegistryNotConfigured (a 500), and creates nothing
// (#2469 round 5 finding 3).
func TestCreateTenant_BarrierWithoutVolumePoolRefused(t *testing.T) {
	allocator, _, _ := sealtest.ShareableVolumeComponents(t)
	cases := []struct {
		name string
		opts []seal.Option
	}{
		{name: "no volume options"},
		{name: "allocator and resolver with no pool", opts: []seal.Option{
			seal.WithVolumeAllocator(allocator),
			seal.WithVolumeResolver(noPoolsResolver{}),
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			system, err := seal.NewStorageBarrier(testLogger(), seal.NewMemoryBackend(), seal.BarrierConfig{
				RootKeyPath: "system/root-key",
			}, testSoftwareStrategy(t))
			if err != nil {
				t.Fatalf("NewStorageBarrier: %v", err)
			}
			if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			reg, err := seal.NewBarrierRegistry(testLogger(), system, tc.opts...)
			if err != nil {
				t.Fatalf("NewBarrierRegistry: %v", err)
			}
			svc, err := NewTenantService(seal.NewMemoryBackend(), reg, testLogger())
			if err != nil {
				t.Fatalf("NewTenantService: %v", err)
			}
			_, err = svc.CreateTenant(ctx, "t-nopool", "No Pool", IsolationBarrier, testFirstAdmin())
			var berr *BarrierError
			if !errors.As(err, &berr) || berr.Op != "register" || !errors.Is(err, seal.ErrPoolNotConfigured) ||
				errors.Is(err, seal.ErrPerTenantRegistryNotConfigured) {
				t.Fatalf("CreateTenant(barrier) without a volume pool = %v, want a register *BarrierError wrapping seal.ErrPoolNotConfigured", err)
			}
			if _, err := svc.GetTenant(ctx, "t-nopool"); !errors.Is(err, ErrTenantNotFound) {
				t.Fatalf("GetTenant after the refused create = %v, want ErrTenantNotFound", err)
			}
		})
	}
}

// noPoolsResolver is a seal.VolumeResolver with no open pool, as a node with
// no storage.volume_pools resolves; only Pools is reached.
type noPoolsResolver struct{ seal.VolumeResolver }

func (noPoolsResolver) Pools() []string { return nil }

// TestUpdateTenant_BarrierRefusedWhenSelectedPoolUnavailable proves the
// barrier change is judged on the pool RegisterBarrierTenant would select,
// this node's first open pool, with that pool's own error kept: a locked
// first pool refuses with its *volume.PoolUnavailableError although a second
// is healthy. A node none of whose pools resolves has no usable pool at all
// and refuses with seal.ErrPoolNotConfigured (422), not the first pool's 503
// (#2469 finding 3). A healthy first pool admits the change.
func TestUpdateTenant_BarrierRefusedWhenSelectedPoolUnavailable(t *testing.T) {
	healthy := t.TempDir()
	cases := []struct {
		name       string
		pools      []string
		roots      map[string]string
		wantPool   string
		wantNoPool bool
	}{
		{name: "locked first, healthy second", pools: []string{"a-locked", "b-healthy"}, roots: map[string]string{"b-healthy": healthy}, wantPool: "a-locked"},
		{name: "every pool locked", pools: []string{"a-locked", "b-locked"}, wantNoPool: true},
		{name: "healthy first", pools: []string{"a-healthy", "b-locked"}, roots: map[string]string{"a-healthy": healthy}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			svc, _ := newPoolTestService(t, &scriptedPools{pools: tc.pools, roots: tc.roots}, tc.pools...)
			if _, err := svc.CreateTenant(ctx, "t-pool", "Pool", "", testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}

			_, err := svc.UpdateTenant(ctx, "t-pool", TenantPatch{IsolationType: IsolationBarrier})
			want := IsolationPrefix
			var unavailable *volume.PoolUnavailableError
			switch {
			case tc.wantNoPool:
				if !errors.Is(err, seal.ErrPoolNotConfigured) || (errors.As(err, &unavailable) && !errors.As(err, new(*seal.PoolsUnresolvedError))) {
					t.Fatalf("UpdateTenant(barrier) with every pool locked = %v, want seal.ErrPoolNotConfigured, keeping a locked pool's error only inside *seal.PoolsUnresolvedError", err)
				}
			case tc.wantPool == "":
				if err != nil {
					t.Fatalf("UpdateTenant(barrier) on a healthy first pool = %v, want nil", err)
				}
				want = IsolationBarrier
			default:
				if !errors.As(err, &unavailable) || unavailable.Pool != tc.wantPool {
					t.Fatalf("UpdateTenant(barrier) = %v, want *volume.PoolUnavailableError for pool %q", err, tc.wantPool)
				}
			}
			got, err := svc.GetTenant(ctx, "t-pool")
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			if got.IsolationType != want {
				t.Errorf("isolation after the update = %q, want %q", got.IsolationType, want)
			}
		})
	}
}

// TestUpdateTenant_KeptBarrierIsNotChecked proves a patch that keeps a
// barrier tenant's isolation type is no isolation change: renaming the
// tenant with isolation_type=barrier retained succeeds on a node that no
// longer has a volume pool, as docs/multi-tenancy/api.md documents the
// retained type as a no-op.
func TestUpdateTenant_KeptBarrierIsNotChecked(t *testing.T) {
	ctx := context.Background()
	pools := &scriptedPools{pools: []string{"a"}, roots: map[string]string{"a": t.TempDir()}}
	svc, _ := newPoolTestService(t, pools, "a")
	if _, err := svc.CreateTenant(ctx, "t-kept", "Kept", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := svc.UpdateTenant(ctx, "t-kept", TenantPatch{IsolationType: IsolationBarrier}); err != nil {
		t.Fatalf("UpdateTenant(barrier) with a healthy pool: %v", err)
	}
	pools.set(nil, nil)

	got, err := svc.UpdateTenant(ctx, "t-kept", TenantPatch{Name: "Renamed", IsolationType: IsolationBarrier})
	if err != nil {
		t.Fatalf("UpdateTenant(rename, barrier retained) on a node with no pool = %v, want nil", err)
	}
	if got.Name != "Renamed" || got.IsolationType != IsolationBarrier {
		t.Errorf("after the rename: name %q isolation %q, want %q %q", got.Name, got.IsolationType, "Renamed", IsolationBarrier)
	}
}

// TestUpdateTenant_BarrierUnknownTenantNotFound proves an isolation change
// to barrier for a tenant that does not exist answers ErrTenantNotFound
// (404), not the pool refusal, on a node with no volume pool.
func TestUpdateTenant_BarrierUnknownTenantNotFound(t *testing.T) {
	svc, _ := newPoolTestService(t, noPoolsResolver{})

	_, err := svc.UpdateTenant(context.Background(), "t-ghost", TenantPatch{IsolationType: IsolationBarrier})
	if !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("UpdateTenant(barrier) of an unknown tenant = %v, want ErrTenantNotFound", err)
	}
	if errors.Is(err, seal.ErrPoolNotConfigured) {
		t.Fatalf("UpdateTenant(barrier) of an unknown tenant = %v, carries seal.ErrPoolNotConfigured", err)
	}
}

// newPoolTestService returns a TenantService over a real seal.BarrierRegistry
// with a volume catalog allocator and resolver attached, and that allocator.
// The catalog knows the pool "default" and every pool in catalogPools.
func newPoolTestService(t *testing.T, resolver seal.VolumeResolver, catalogPools ...string) (*TenantService, volume.Allocator) {
	t.Helper()
	allocator, _, _ := sealtest.ShareableVolumeComponents(t)
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
	return newPoolTestServiceWith(t, resolver, allocator, []seal.Option{seal.WithPerTenantRegistry(perTenantReg)}, catalogPools...)
}

// newPoolTestServiceWith is newPoolTestService over allocator, with extra
// registry options (no per-tenant Pebble registry unless one is given).
func newPoolTestServiceWith(t *testing.T, resolver seal.VolumeResolver, allocator volume.Allocator, extra []seal.Option, catalogPools ...string) (*TenantService, volume.Allocator) {
	t.Helper()
	ctx := context.Background()
	for _, name := range catalogPools {
		catalog, ok := allocator.(volume.Service)
		if !ok {
			t.Fatalf("allocator %T is not a volume.Service", allocator)
		}
		if _, err := catalog.CreatePool(ctx, volume.CreatePoolRequest{Name: name, Provider: "dir"}); err != nil {
			t.Fatalf("CreatePool(%s): %v", name, err)
		}
	}
	system, err := seal.NewStorageBarrier(testLogger(), seal.NewMemoryBackend(), seal.BarrierConfig{
		RootKeyPath: "system/root-key",
	}, testSoftwareStrategy(t))
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	reg, err := seal.NewBarrierRegistry(testLogger(), system,
		append([]seal.Option{seal.WithVolumeAllocator(allocator), seal.WithVolumeResolver(resolver)}, extra...)...)
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	svc, err := NewTenantService(seal.NewMemoryBackend(), reg, testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	svc.SetTenantDataProbe(&fakeDataProbe{})
	return svc, allocator
}

// TestUpdateTenant_BarrierPoolMustBeInTheCatalog proves the barrier change
// of a tenant with no Assignment is judged on the catalog too: the pool the
// registration selects must be one the catalog knows, or RegisterBarrierTenant
// fails its Reserve with *volume.PoolNotFoundError after the change is
// recorded. An open local pool with no catalog record refuses with
// seal.ErrPoolNotConfigured (422), naming the catalog's error without
// wrapping it (its 404 would win the mapping), and leaves the
// tenant as it was; a registered one admits the change.
func TestUpdateTenant_BarrierPoolMustBeInTheCatalog(t *testing.T) {
	for _, tc := range []struct {
		name       string
		registered bool
	}{
		{name: "registered local pool", registered: true},
		{name: "unregistered local pool"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var catalogPools []string
			if tc.registered {
				catalogPools = []string{"a-local"}
			}
			resolver := &scriptedPools{pools: []string{"a-local"}, roots: map[string]string{"a-local": t.TempDir()}}
			svc, _ := newPoolTestService(t, resolver, catalogPools...)
			if _, err := svc.CreateTenant(ctx, "t-cat", "Catalog", "", testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}

			_, err := svc.UpdateTenant(ctx, "t-cat", TenantPatch{IsolationType: IsolationBarrier})
			want := IsolationBarrier
			if tc.registered {
				if err != nil {
					t.Fatalf("UpdateTenant(barrier) on a registered pool = %v, want nil", err)
				}
			} else {
				var missing *volume.PoolNotFoundError
				if !errors.Is(err, seal.ErrPoolNotConfigured) || errors.As(err, &missing) || !strings.Contains(err.Error(), (&volume.PoolNotFoundError{Pool: "a-local"}).Error()) {
					t.Fatalf("UpdateTenant(barrier) on an unregistered pool = %v, want seal.ErrPoolNotConfigured naming, not wrapping, the catalog's *volume.PoolNotFoundError for a-local", err)
				}
				want = IsolationPrefix
			}
			got, err := svc.GetTenant(ctx, "t-cat")
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			if got.IsolationType != want {
				t.Errorf("isolation after the update = %q, want %q", got.IsolationType, want)
			}
		})
	}
}

// requireIsolation fails t unless tenant id's stored isolation is want.
func requireIsolation(t *testing.T, svc *TenantService, id string, want IsolationType) {
	t.Helper()
	got, err := svc.GetTenant(context.Background(), id)
	if err != nil {
		t.Fatalf("GetTenant(%s): %v", id, err)
	}
	if got.IsolationType != want {
		t.Fatalf("isolation of %s = %q, want %q", id, got.IsolationType, want)
	}
}

// TestUpdateTenant_BarrierNoPoolResolvesKeepsCause proves a change to
// barrier on a node none of whose pools resolves is refused with
// seal.ErrPoolNotConfigured that keeps each pool's own failure, nothing
// written (#2469 round 4 finding 1).
func TestUpdateTenant_BarrierNoPoolResolvesKeepsCause(t *testing.T) {
	ctx := context.Background()
	resolver := &scriptedPools{pools: []string{"a", "b"}, roots: map[string]string{}}
	svc, _ := newPoolTestService(t, resolver, "a", "b")
	if _, err := svc.CreateTenant(ctx, "t-lock", "Locked", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	_, err := svc.UpdateTenant(ctx, "t-lock", TenantPatch{IsolationType: IsolationBarrier})
	var unresolved *seal.PoolsUnresolvedError
	var unavailable *volume.PoolUnavailableError
	if !errors.Is(err, seal.ErrPoolNotConfigured) || !errors.As(err, &unresolved) || !errors.As(err, &unavailable) {
		t.Fatalf("UpdateTenant(barrier, no pool resolves) = %v, want seal.ErrPoolNotConfigured keeping *volume.PoolUnavailableError", err)
	}
	requireIsolation(t, svc, "t-lock", IsolationPrefix)
}

// TestCreateTenant_BarrierPoolNoLongerResolves proves a barrier create on a
// node whose open pools stopped resolving is refused with
// seal.ErrPoolNotConfigured that names the pools and keeps each one's own
// failure, on the first attempt and on a retry, and that one pool's failure
// while another resolves stays that pool's own. No record is written.
func TestCreateTenant_BarrierPoolNoLongerResolves(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	resolver := &scriptedPools{pools: []string{"a", "b"}, roots: map[string]string{"a": root, "b": root}}
	svc, _ := newPoolTestService(t, resolver, "a", "b")

	resolver.set([]string{"a", "b"}, nil)
	for _, attempt := range []string{"first", "retry"} {
		_, err := svc.CreateTenant(ctx, "t-gone", "Gone", IsolationBarrier, testFirstAdmin())
		var berr *BarrierError
		var unresolved *seal.PoolsUnresolvedError
		var unavailable *volume.PoolUnavailableError
		if !errors.Is(err, seal.ErrPoolNotConfigured) || !errors.As(err, &berr) || !errors.As(err, &unresolved) || !errors.As(err, &unavailable) {
			t.Fatalf("%s CreateTenant(barrier, no pool resolves) = %v, want seal.ErrPoolNotConfigured in a *BarrierError keeping *volume.PoolUnavailableError", attempt, err)
		}
		if !slices.Equal(unresolved.Pools, []string{"a", "b"}) {
			t.Errorf("%s CreateTenant: unresolved pools = %v, want a and b", attempt, unresolved.Pools)
		}
	}

	resolver.set([]string{"a", "b"}, map[string]string{"b": root})
	_, err := svc.CreateTenant(ctx, "t-one", "One", IsolationBarrier, testFirstAdmin())
	var unavailable *volume.PoolUnavailableError
	if !errors.As(err, &unavailable) || unavailable.Pool != "a" || errors.Is(err, seal.ErrPoolNotConfigured) {
		t.Fatalf("CreateTenant(barrier, first pool locked, second healthy) = %v, want pool a's *volume.PoolUnavailableError alone", err)
	}
	for _, id := range []string{"t-gone", "t-one"} {
		if _, err := svc.GetTenant(ctx, id); !errors.Is(err, ErrTenantNotFound) {
			t.Errorf("GetTenant(%s) after the refused create = %v, want ErrTenantNotFound", id, err)
		}
	}
}

// TestCreateTenant_BarrierPoolNotReservableNorResolving proves a barrier create
// whose reservation is refused, the pool having no catalog record or no
// capacity left, on a node none of whose pools resolves either, answers
// *seal.PoolsUnresolvedError as an isolation change there does.
func TestCreateTenant_BarrierPoolNotReservableNorResolving(t *testing.T) {
	allocator, _, _ := sealtest.ShareableVolumeComponents(t)
	for name, alloc := range map[string]volume.Allocator{"no catalog record": allocator, "over capacity": fullPoolAllocator{allocator}} {
		t.Run(name, func(t *testing.T) {
			perTenantReg := pebblestore.NewPerTenantRegistry()
			t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
			svc, _ := newPoolTestServiceWith(t, &scriptedPools{pools: []string{"a-gone"}}, alloc,
				[]seal.Option{seal.WithPerTenantRegistry(perTenantReg)})
			_, err := svc.CreateTenant(context.Background(), "t-gone", "Gone", IsolationBarrier, testFirstAdmin())
			if !errors.Is(err, seal.ErrPoolNotConfigured) || !errors.As(err, new(*seal.PoolsUnresolvedError)) || !errors.As(err, new(*volume.PoolUnavailableError)) {
				t.Fatalf("CreateTenant(barrier) = %v, want *seal.PoolsUnresolvedError keeping *volume.PoolUnavailableError", err)
			}
		})
	}
}

// TestUpdateTenant_BarrierNeedsPerTenantRegistry proves a change to barrier
// on a node with a usable pool but no per-tenant Pebble registry, which
// RegisterBarrierTenant refuses, is refused before anything is written
// (#2469 round 4 finding 5).
func TestUpdateTenant_BarrierNeedsPerTenantRegistry(t *testing.T) {
	ctx := context.Background()
	resolver := &scriptedPools{pools: []string{"a-local"}, roots: map[string]string{"a-local": t.TempDir()}}
	allocator, _, _ := sealtest.ShareableVolumeComponents(t)
	svc, _ := newPoolTestServiceWith(t, resolver, allocator, nil, "a-local")
	if _, err := svc.CreateTenant(ctx, "t-noreg", "No registry", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := svc.UpdateTenant(ctx, "t-noreg", TenantPatch{IsolationType: IsolationBarrier}); !errors.Is(err, seal.ErrPerTenantRegistryNotConfigured) {
		t.Fatalf("UpdateTenant(barrier, no per-tenant registry) = %v, want seal.ErrPerTenantRegistryNotConfigured", err)
	}
	requireIsolation(t, svc, "t-noreg", IsolationPrefix)
}

// fullPoolAllocator is a volume.Allocator whose pools are all over capacity:
// both its read-only CheckReserve and its Reserve refuse.
type fullPoolAllocator struct{ volume.Allocator }

func (f fullPoolAllocator) CheckReserve(_ context.Context, _, pool, _ string, reserveBytes int64) error {
	return &volume.PoolCapacityExceededError{Pool: pool, Requested: reserveBytes, Available: -200}
}

func (f fullPoolAllocator) Reserve(_ context.Context, _, pool, _ string, reserveBytes int64) (*volume.Assignment, error) {
	return nil, &volume.PoolCapacityExceededError{Pool: pool, Requested: reserveBytes, Available: -200}
}

// TestUpdateTenant_BarrierOverCapacityPoolRefused proves a change to barrier
// whose registration pool the allocator would refuse to reserve on (already
// over capacity) is refused with that refusal, nothing written (#2469
// round 4 finding 4; pkg/volume tests the catalog's own over-capacity
// answer).
func TestUpdateTenant_BarrierOverCapacityPoolRefused(t *testing.T) {
	ctx := context.Background()
	resolver := &scriptedPools{pools: []string{"a-local"}, roots: map[string]string{"a-local": t.TempDir()}}
	allocator, _, _ := sealtest.ShareableVolumeComponents(t)
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
	svc, _ := newPoolTestServiceWith(t, resolver, fullPoolAllocator{allocator},
		[]seal.Option{seal.WithPerTenantRegistry(perTenantReg)})
	if _, err := svc.CreateTenant(ctx, "t-full", "Full", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	_, err := svc.UpdateTenant(ctx, "t-full", TenantPatch{IsolationType: IsolationBarrier})
	var exceeded *volume.PoolCapacityExceededError
	if !errors.As(err, &exceeded) || exceeded.Pool != "a-local" {
		t.Fatalf("UpdateTenant(barrier, over-capacity pool) = %v, want *volume.PoolCapacityExceededError for a-local", err)
	}
	requireIsolation(t, svc, "t-full", IsolationPrefix)
}

// TestUpdateTenant_BarrierWithAssignmentNoLocalPool proves a tenant the
// catalog already placed, on a node with its pool wiring and no pool open
// (its pool skipped at boot under --allow-degraded-volume-boot), is refused
// with its pool's *volume.PoolUnavailableError (503), as registration
// answers it, not the 422 of a node configured with no pool (#2469 round 5
// finding 2); a node whose every pool is locked answers
// *seal.PoolsUnresolvedError, a seal.ErrPoolNotConfigured (#2469 finding 3).
// A locked assigned pool on a node with another pool that resolves keeps the
// 503, and a healthy one admits the change.
func TestUpdateTenant_BarrierWithAssignmentNoLocalPool(t *testing.T) {
	for _, tc := range []struct {
		name       string
		pools      []string
		roots      []string
		wantNoPool bool
	}{
		{name: "no local pool open"},
		{name: "every pool locked", pools: []string{"default"}, wantNoPool: true},
		{name: "assigned pool locked, another resolves", pools: []string{"a-other", "default"}, roots: []string{"a-other"}},
		{name: "assigned pool healthy", pools: []string{"default"}, roots: []string{"default"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			resolver := &scriptedPools{pools: tc.pools, roots: map[string]string{}}
			for _, name := range tc.roots {
				resolver.roots[name] = t.TempDir()
			}
			svc, allocator := newPoolTestService(t, resolver)
			if _, err := svc.CreateTenant(ctx, "t-placed", "Placed", "", testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			if _, err := allocator.Reserve(ctx, "t-placed", "default", "t-placed", 0); err != nil {
				t.Fatalf("Reserve: %v", err)
			}

			_, err := svc.UpdateTenant(ctx, "t-placed", TenantPatch{IsolationType: IsolationBarrier})
			want := IsolationPrefix
			var unavailable *volume.PoolUnavailableError
			switch {
			case tc.wantNoPool:
				if !errors.Is(err, seal.ErrPoolNotConfigured) || (errors.As(err, &unavailable) && !errors.As(err, new(*seal.PoolsUnresolvedError))) {
					t.Fatalf("UpdateTenant(barrier) with no usable local pool = %v, want seal.ErrPoolNotConfigured, keeping a locked pool's error only inside *seal.PoolsUnresolvedError", err)
				}
			case !slices.Contains(tc.roots, "default"):
				if !errors.As(err, &unavailable) || unavailable.Pool != "default" {
					t.Fatalf("UpdateTenant(barrier) on a locked pool = %v, want *volume.PoolUnavailableError for default", err)
				}
			default:
				if err != nil {
					t.Fatalf("UpdateTenant(barrier) on a healthy assigned pool = %v, want nil", err)
				}
				want = IsolationBarrier
			}
			got, err := svc.GetTenant(ctx, "t-placed")
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			if got.IsolationType != want {
				t.Errorf("isolation after the update = %q, want %q", got.IsolationType, want)
			}
		})
	}
}

// TestUpdateTenant_BarrierWithAssignmentNoPoolConfigured proves a tenant the
// catalog already placed, on a node configured with no volume pool whose
// composer still attaches the catalog and an empty resolver (qrdbd and the
// SDK node, WithConfiguredVolumePools(0)), is refused with
// seal.ErrPoolNotConfigured (422), not its pool's
// *volume.PoolUnavailableError, the record unchanged (#2469 round 8
// finding 1).
func TestUpdateTenant_BarrierWithAssignmentNoPoolConfigured(t *testing.T) {
	ctx := context.Background()
	allocator, _, _ := sealtest.ShareableVolumeComponents(t)
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
	svc, _ := newPoolTestServiceWith(t, &scriptedPools{roots: map[string]string{}}, allocator,
		[]seal.Option{seal.WithPerTenantRegistry(perTenantReg), seal.WithConfiguredVolumePools(0)})
	if _, err := svc.CreateTenant(ctx, "t-placed", "Placed", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := allocator.Reserve(ctx, "t-placed", "default", "t-placed", 0); err != nil {
		t.Fatalf("Reserve: %v", err)
	}

	_, err := svc.UpdateTenant(ctx, "t-placed", TenantPatch{IsolationType: IsolationBarrier})
	var unavailable *volume.PoolUnavailableError
	if !errors.Is(err, seal.ErrPoolNotConfigured) || errors.As(err, &unavailable) {
		t.Fatalf("UpdateTenant(barrier, placed, no pool configured) = %v, want seal.ErrPoolNotConfigured without *volume.PoolUnavailableError", err)
	}
	requireIsolation(t, svc, "t-placed", IsolationPrefix)
}

// TestUpdateTenant_BarrierRefusesRegularFileAtTenantPath proves an
// isolation change to barrier is refused, the record unchanged, when a
// regular file sits at the path its registration would open as the
// tenant's directory, for a tenant with no placement and one the catalog
// already placed (#2469 round 5 finding 4).
func TestUpdateTenant_BarrierRefusesRegularFileAtTenantPath(t *testing.T) {
	for _, placed := range []bool{false, true} {
		t.Run(map[bool]string{false: "no placement", true: "placed"}[placed], func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			resolver := &scriptedPools{pools: []string{"default"}, roots: map[string]string{"default": root}}
			svc, allocator := newPoolTestService(t, resolver)
			if _, err := svc.CreateTenant(ctx, "t-file", "File", "", testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			if placed {
				if _, err := allocator.Reserve(ctx, "t-file", "default", "t-file", 0); err != nil {
					t.Fatalf("Reserve: %v", err)
				}
			}
			if err := os.WriteFile(filepath.Join(root, "t-file"), []byte("not a directory"), 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}

			_, err := svc.UpdateTenant(ctx, "t-file", TenantPatch{IsolationType: IsolationBarrier})
			var notDir *seal.TenantPathIsSymlinkError
			if !errors.As(err, &notDir) || notDir.TenantID != "t-file" {
				t.Fatalf("UpdateTenant(barrier, regular file at the tenant path) = %v, want *seal.TenantPathIsSymlinkError for t-file", err)
			}
			requireIsolation(t, svc, "t-file", IsolationPrefix)
		})
	}
}

// scriptedPools is a seal.VolumeResolver over named pools, listed in the
// order given: Root answers a pool's root, or a *volume.PoolUnavailableError
// for a pool with none, as *volume.OpenVolumes answers a locked volume.
type scriptedPools struct {
	mu    sync.Mutex
	pools []string
	roots map[string]string
}

func (p *scriptedPools) set(pools []string, roots map[string]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pools, p.roots = pools, roots
}

func (p *scriptedPools) Pools() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.pools...)
}

func (p *scriptedPools) Root(_ context.Context, pool string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	root, ok := p.roots[pool]
	if !ok || !slices.Contains(p.pools, pool) {
		return "", &volume.PoolUnavailableError{Pool: pool, NodeID: "test-node"}
	}
	return root, nil
}

// TestUpdateTenant_EmptyID returns ErrEmptyTenantID without touching the store.
func TestUpdateTenant_EmptyID(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()

	_, err := svc.UpdateTenant(ctx, "", TenantPatch{Name: "x"})
	if !errors.Is(err, ErrEmptyTenantID) {
		t.Errorf("expected ErrEmptyTenantID, got %v", err)
	}
}

// TestUpdateTenant_TenantNotFound returns an error when the tenant does not exist.
func TestUpdateTenant_TenantNotFound(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()

	_, err := svc.UpdateTenant(ctx, "nonexistent", TenantPatch{Name: "x"})
	if err == nil {
		t.Fatal("expected error for nonexistent tenant")
	}
}

// TestUpdateTenant_IsolationTypePatch verifies that IsolationType is updated.
func TestUpdateTenant_IsolationTypePatch(t *testing.T) {
	svc, _ := newTestService(t)
	svc.SetTenantDataProbe(&fakeDataProbe{})
	ctx := context.Background()

	_, err := svc.CreateTenant(ctx, "t-iso", "ISO Tenant", "", testFirstAdmin())
	if err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	updated, err := svc.UpdateTenant(ctx, "t-iso", TenantPatch{IsolationType: "row"})
	if err != nil {
		t.Fatalf("UpdateTenant: %v", err)
	}
	if updated.IsolationType != "row" {
		t.Errorf("expected IsolationType %q, got %q", "row", updated.IsolationType)
	}
}

// TestUpdateTenant_EmptyPatch verifies that an empty patch is a no-op (no fields change).
func TestUpdateTenant_EmptyPatch(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()

	orig, err := svc.CreateTenant(ctx, "t-noop", "No-op Tenant", "", testFirstAdmin())
	if err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	updated, err := svc.UpdateTenant(ctx, "t-noop", TenantPatch{})
	if err != nil {
		t.Fatalf("UpdateTenant: %v", err)
	}
	// Name must remain unchanged because patch.Name is empty.
	if updated.Name != orig.Name {
		t.Errorf("expected name to remain %q, got %q", orig.Name, updated.Name)
	}
}

// TestUpdateTenant_StorePutFails verifies that a store write failure is surfaced
// as a StoreError.
func TestUpdateTenant_StorePutFails(t *testing.T) {
	inner, reg := newTestService(t)
	ctx := context.Background()

	_, err := inner.CreateTenant(ctx, "t-fail", "Fail Tenant", "", testFirstAdmin())
	if err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	// Wrap the store so Put always fails after the tenant exists.
	failing := &failingBackend{inner: inner.store, failPut: true}
	svc, err := NewTenantService(failing, reg, testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	// The store has the tenant (Get works), but Put will fail.
	_, err = svc.UpdateTenant(ctx, "t-fail", TenantPatch{Name: "New"})
	if err == nil {
		t.Fatal("expected error from store Put failure")
	}
	var se *StoreError
	if !errors.As(err, &se) {
		t.Errorf("expected StoreError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// Quota usage: IncrementQuotaUsage
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Quota usage: DecrementQuotaUsage
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Quota usage: GetQuotaUsage
// ---------------------------------------------------------------------------
