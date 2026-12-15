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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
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

// TestRequireBarrierPool_RefusesWhenPoolRootsCannotBeRead: a registry with an
// allocator and a resolver whose PoolBasePaths fails refuses the barrier
// change with seal.ErrPoolNotConfigured and keeps the cause, never passing on
// an error; zero roots refuses too, and one root passes.
func TestRequireBarrierPool_RefusesWhenPoolRootsCannotBeRead(t *testing.T) {
	ctx := context.Background()
	cause := errors.New("resolver unavailable")

	for _, roots := range [][]string{nil, {"/pool"}} {
		err := requireBarrierPool(ctx, fakePoolProbe{hasPool: true, roots: roots, err: cause})
		if !errors.Is(err, seal.ErrPoolNotConfigured) || !errors.Is(err, cause) {
			t.Fatalf("requireBarrierPool with a PoolBasePaths error and roots %v = %v, want seal.ErrPoolNotConfigured wrapping %v", roots, err, cause)
		}
	}
	if err := requireBarrierPool(ctx, fakePoolProbe{hasPool: true}); !errors.Is(err, seal.ErrPoolNotConfigured) {
		t.Fatalf("requireBarrierPool with no pool root = %v, want seal.ErrPoolNotConfigured", err)
	}
	if err := requireBarrierPool(ctx, fakePoolProbe{hasPool: false, roots: []string{"/pool"}}); !errors.Is(err, seal.ErrPoolNotConfigured) {
		t.Fatalf("requireBarrierPool without allocator and resolver = %v, want seal.ErrPoolNotConfigured", err)
	}
	if err := requireBarrierPool(ctx, fakePoolProbe{hasPool: true, roots: []string{"/pool"}}); err != nil {
		t.Fatalf("requireBarrierPool with one pool root = %v, want nil", err)
	}
}

// fakePoolProbe is a barrierPoolProbe with fixed answers.
type fakePoolProbe struct {
	hasPool bool
	roots   []string
	err     error
}

func (f fakePoolProbe) HasVolumePool() bool { return f.hasPool }

func (f fakePoolProbe) PoolBasePaths(context.Context) ([]string, error) { return f.roots, f.err }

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
