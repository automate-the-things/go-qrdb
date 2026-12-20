// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tenant

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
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

// noPoolsResolver is a seal.VolumeResolver with no open pool, as a node with
// no storage.volume_pools resolves; only Pools is reached.
type noPoolsResolver struct{ seal.VolumeResolver }

func (noPoolsResolver) Pools() []string { return nil }

// TestUpdateTenant_BarrierRefusedWhenSelectedPoolUnavailable proves the
// barrier change is judged on the pool RegisterBarrierTenant would select,
// this node's first open pool, with that pool's own error kept: a locked
// first pool refuses although a second is healthy, and every pool locked
// refuses with the first's *volume.PoolUnavailableError, never a bare
// seal.ErrPoolNotConfigured. A healthy first pool admits the change.
func TestUpdateTenant_BarrierRefusedWhenSelectedPoolUnavailable(t *testing.T) {
	healthy := t.TempDir()
	cases := []struct {
		name     string
		pools    []string
		roots    map[string]string
		wantPool string
	}{
		{name: "locked first, healthy second", pools: []string{"a-locked", "b-healthy"}, roots: map[string]string{"b-healthy": healthy}, wantPool: "a-locked"},
		{name: "every pool locked", pools: []string{"a-locked", "b-locked"}, wantPool: "a-locked"},
		{name: "healthy first", pools: []string{"a-healthy", "b-locked"}, roots: map[string]string{"a-healthy": healthy}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			svc := newPoolTestService(t, &scriptedPools{pools: tc.pools, roots: tc.roots})
			if _, err := svc.CreateTenant(ctx, "t-pool", "Pool", "", testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}

			_, err := svc.UpdateTenant(ctx, "t-pool", TenantPatch{IsolationType: IsolationBarrier})
			want := IsolationPrefix
			if tc.wantPool == "" {
				if err != nil {
					t.Fatalf("UpdateTenant(barrier) on a healthy first pool = %v, want nil", err)
				}
				want = IsolationBarrier
			} else {
				var unavailable *volume.PoolUnavailableError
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
	svc := newPoolTestService(t, pools)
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
	svc := newPoolTestService(t, noPoolsResolver{})

	_, err := svc.UpdateTenant(context.Background(), "t-ghost", TenantPatch{IsolationType: IsolationBarrier})
	if !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("UpdateTenant(barrier) of an unknown tenant = %v, want ErrTenantNotFound", err)
	}
	if errors.Is(err, seal.ErrPoolNotConfigured) {
		t.Fatalf("UpdateTenant(barrier) of an unknown tenant = %v, carries seal.ErrPoolNotConfigured", err)
	}
}

// newPoolTestService returns a TenantService over a real seal.BarrierRegistry
// with a volume catalog allocator and resolver attached.
func newPoolTestService(t *testing.T, resolver seal.VolumeResolver) *TenantService {
	t.Helper()
	ctx := context.Background()
	allocator, _, _ := sealtest.ShareableVolumeComponents(t)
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
		seal.WithVolumeAllocator(allocator), seal.WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	svc, err := NewTenantService(seal.NewMemoryBackend(), reg, testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	svc.SetTenantDataProbe(&fakeDataProbe{})
	return svc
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
