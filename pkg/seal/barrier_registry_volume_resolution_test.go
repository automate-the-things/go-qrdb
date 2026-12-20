// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package seal

import (
	"context"
	"errors"
	"sort"
	"testing"

	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// fakeAllocator is a minimal volume.Allocator double for BarrierRegistry's
// new resolution seam.
type fakeAllocator struct {
	assignments map[string]volume.Assignment
}

func newFakeAllocator() *fakeAllocator {
	return &fakeAllocator{assignments: make(map[string]volume.Assignment)}
}

func (a *fakeAllocator) Reserve(_ context.Context, tenantID, pool, path string, reserveBytes int64) (*volume.Assignment, error) {
	asn := volume.Assignment{TenantID: tenantID, Pool: pool, Path: path, ReservedBytes: reserveBytes}
	a.assignments[tenantID] = asn
	return &asn, nil
}

func (a *fakeAllocator) Resolve(_ context.Context, tenantID string) (*volume.Assignment, error) {
	asn, ok := a.assignments[tenantID]
	if !ok {
		return nil, &volume.AssignmentNotFoundError{TenantID: tenantID}
	}
	return &asn, nil
}

func (a *fakeAllocator) Release(_ context.Context, tenantID string) error {
	delete(a.assignments, tenantID)
	return nil
}

func (a *fakeAllocator) AdjustReservation(_ context.Context, tenantID string, newBytes int64) (*volume.Assignment, error) {
	asn, ok := a.assignments[tenantID]
	if !ok {
		return nil, &volume.AssignmentNotFoundError{TenantID: tenantID}
	}
	asn.ReservedBytes = newBytes
	a.assignments[tenantID] = asn
	return &asn, nil
}

func (a *fakeAllocator) ListAll(_ context.Context) ([]volume.Assignment, error) {
	out := make([]volume.Assignment, 0, len(a.assignments))
	for _, asn := range a.assignments {
		out = append(out, asn)
	}
	return out, nil
}

// GetPool gives fakeAllocator the catalog pool lookup registrationDataRoot
// requires (poolRecords): every pool is known.
func (a *fakeAllocator) GetPool(_ context.Context, name string) (*volume.PoolDetail, error) {
	return &volume.PoolDetail{}, nil
}

// fakeVolumeResolver is a minimal VolumeResolver double.
type fakeVolumeResolver struct {
	roots map[string]string
}

func newFakeVolumeResolver() *fakeVolumeResolver {
	return &fakeVolumeResolver{roots: make(map[string]string)}
}

func (f *fakeVolumeResolver) Root(_ context.Context, pool string) (string, error) {
	root, ok := f.roots[pool]
	if !ok {
		return "", &volume.PoolUnavailableError{Pool: pool}
	}
	return root, nil
}

func (f *fakeVolumeResolver) Pools() []string {
	names := make([]string, 0, len(f.roots))
	for name := range f.roots {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func TestBarrierRegistry_RequireInsideLocalPool_ResolvesThroughAllocatorAndResolver(t *testing.T) {
	allocator := newFakeAllocator()
	resolver := newFakeVolumeResolver()
	resolver.roots["fast"] = t.TempDir()
	if _, err := allocator.Reserve(context.Background(), "acme", "fast", "acme", 10); err != nil {
		t.Fatalf("Reserve: %v", err)
	}

	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
		WithVolumeAllocator(allocator), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}

	got, err := r.RequireInsideLocalPool(context.Background(), "acme")
	if err != nil {
		t.Fatalf("RequireInsideLocalPool: %v", err)
	}
	want := resolver.roots["fast"] + "/acme"
	if got != want {
		t.Fatalf("RequireInsideLocalPool = %q, want %q", got, want)
	}
}

func TestBarrierRegistry_RequireInsideLocalPool_NoAssignment(t *testing.T) {
	allocator := newFakeAllocator()
	resolver := newFakeVolumeResolver()
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
		WithVolumeAllocator(allocator), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	_, err = r.RequireInsideLocalPool(context.Background(), "ghost")
	var target *volume.AssignmentNotFoundError
	if !errors.As(err, &target) {
		t.Fatalf("RequireInsideLocalPool(unassigned) error = %v, want *volume.AssignmentNotFoundError", err)
	}
}

func TestBarrierRegistry_RequireInsideLocalPool_PoolUnavailable(t *testing.T) {
	allocator := newFakeAllocator()
	resolver := newFakeVolumeResolver() // "fast" never opened
	if _, err := allocator.Reserve(context.Background(), "acme", "fast", "acme", 10); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
		WithVolumeAllocator(allocator), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	_, err = r.RequireInsideLocalPool(context.Background(), "acme")
	var target *volume.PoolUnavailableError
	if !errors.As(err, &target) {
		t.Fatalf("RequireInsideLocalPool(pool unavailable) error = %v, want *volume.PoolUnavailableError", err)
	}
}

func TestBarrierRegistry_RequireInsideLocalPool_NotConfigured(t *testing.T) {
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	if _, err := r.RequireInsideLocalPool(context.Background(), "acme"); !errors.Is(err, ErrPoolNotConfigured) {
		t.Fatalf("RequireInsideLocalPool(unconfigured) error = %v, want ErrPoolNotConfigured", err)
	}
}

// TestBarrierRegistry_PlacementDataRoot_ResolvesWithoutAnAssignment proves a
// placement the catalog no longer holds still resolves to this node's
// directory, under the same containment checks RequireInsideLocalPool makes.
func TestBarrierRegistry_PlacementDataRoot_ResolvesWithoutAnAssignment(t *testing.T) {
	resolver := newFakeVolumeResolver()
	resolver.roots["fast"] = t.TempDir()
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
		WithVolumeAllocator(newFakeAllocator()), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	ctx := context.Background()

	got, err := r.PlacementDataRoot(ctx, "acme", "fast", "acme")
	if err != nil {
		t.Fatalf("PlacementDataRoot: %v", err)
	}
	if want := resolver.roots["fast"] + "/acme"; got != want {
		t.Fatalf("PlacementDataRoot = %q, want %q", got, want)
	}
	if _, err := r.PlacementDataRoot(ctx, "acme", "fast", "../escape"); !errors.Is(err, ErrTenantPathEscapesPool) {
		t.Fatalf("PlacementDataRoot(traversal) error = %v, want ErrTenantPathEscapesPool", err)
	}
	if _, err := r.PlacementDataRoot(ctx, "acme", "missing", "acme"); err == nil {
		t.Fatal("PlacementDataRoot(unknown pool) succeeded")
	}
}

// TestBarrierRegistry_PlacementDataRoot_EmptyPoolIsTheGenericPool proves an
// empty pool resolves on the pool ensureGenericPoolAssignment selects, the
// first open pool, and answers that pool's own error when it will not
// resolve, though a later pool would; with no pool open it answers
// ErrPoolNotConfigured.
func TestBarrierRegistry_PlacementDataRoot_EmptyPoolIsTheGenericPool(t *testing.T) {
	resolver := newFakeVolumeResolver()
	resolver.roots["a"] = t.TempDir()
	resolver.roots["b"] = t.TempDir()
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
		WithVolumeAllocator(newFakeAllocator()), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	ctx := context.Background()

	got, err := r.PlacementDataRoot(ctx, "acme", "", "acme")
	if err != nil {
		t.Fatalf("PlacementDataRoot(empty pool): %v", err)
	}
	if want := resolver.roots["a"] + "/acme"; got != want {
		t.Fatalf("PlacementDataRoot(empty pool) = %q, want %q", got, want)
	}

	locked := &lockedFirstResolver{fakeVolumeResolver: resolver}
	r.Attach(WithVolumeResolver(locked))
	var unavailable *volume.PoolUnavailableError
	if _, err := r.PlacementDataRoot(ctx, "acme", "", "acme"); !errors.As(err, &unavailable) || unavailable.Pool != "a" {
		t.Fatalf("PlacementDataRoot(empty pool, first locked) error = %v, want *volume.PoolUnavailableError for pool a", err)
	}

	r.Attach(WithVolumeResolver(newFakeVolumeResolver()))
	if _, err := r.PlacementDataRoot(ctx, "acme", "", "acme"); !errors.Is(err, ErrPoolNotConfigured) {
		t.Fatalf("PlacementDataRoot(empty pool, no pool open) error = %v, want ErrPoolNotConfigured", err)
	}
}

// lockedFirstResolver lists every pool of its fakeVolumeResolver and refuses
// the first one's root, as a locked volume refuses.
type lockedFirstResolver struct{ *fakeVolumeResolver }

func (l *lockedFirstResolver) Root(ctx context.Context, pool string) (string, error) {
	if pools := l.Pools(); len(pools) > 0 && pool == pools[0] {
		return "", &volume.PoolUnavailableError{Pool: pool}
	}
	return l.fakeVolumeResolver.Root(ctx, pool)
}

// TestBarrierRegistry_PlacementDataRoot_Refusals covers the empty id and a
// node with no volume pools.
func TestBarrierRegistry_PlacementDataRoot_Refusals(t *testing.T) {
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	ctx := context.Background()
	if _, err := r.PlacementDataRoot(ctx, "", "fast", "acme"); !errors.Is(err, ErrEmptyTenantID) {
		t.Fatalf("PlacementDataRoot(empty id) error = %v, want ErrEmptyTenantID", err)
	}
	if _, err := r.PlacementDataRoot(ctx, "acme", "fast", "acme"); !errors.Is(err, ErrPoolNotConfigured) {
		t.Fatalf("PlacementDataRoot(unconfigured) error = %v, want ErrPoolNotConfigured", err)
	}
}

// TestBarrierRegistry_PlacementDataRoot_EmptyPoolRefusedForAPlacedTenant
// proves the public PlacementDataRoot never answers a placed tenant's live
// directory for an empty pool: an empty pool names no placement, so a
// tenant with a catalog Assignment is refused, while the named pool still
// resolves (#2469 finding 1).
func TestBarrierRegistry_PlacementDataRoot_EmptyPoolRefusedForAPlacedTenant(t *testing.T) {
	ctx := context.Background()
	allocator := newFakeAllocator()
	resolver := newFakeVolumeResolver()
	resolver.roots["fast"] = t.TempDir()
	if _, err := allocator.Reserve(ctx, "acme", "fast", "acme", 0); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
		WithVolumeAllocator(allocator), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	live := resolver.roots["fast"] + "/acme"

	if got, err := r.PlacementDataRoot(ctx, "acme", "", "acme"); err == nil || got != "" {
		t.Fatalf("PlacementDataRoot(placed tenant, empty pool) = (%q, %v), want a refusal, never the live directory %q", got, err, live)
	}
	if got, err := r.PlacementDataRoot(ctx, "acme", "fast", "acme"); err != nil || got != live {
		t.Fatalf("PlacementDataRoot(placed tenant, its pool) = (%q, %v), want (%q, nil)", got, err, live)
	}
}

// TestBarrierRegistry_PlacementDataRoot_EmptyPoolNeedsThePoolLookup proves an
// allocator that does not offer the catalog pool lookup (a volume.Allocator
// wrapper, say) refuses the pool-name-free admission instead of skipping
// the catalog check and admitting it unchecked (#2469 finding 4).
func TestBarrierRegistry_PlacementDataRoot_EmptyPoolNeedsThePoolLookup(t *testing.T) {
	resolver := newFakeVolumeResolver()
	resolver.roots["a"] = t.TempDir()
	wrapped := struct{ volume.Allocator }{newFakeAllocator()}
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
		WithVolumeAllocator(wrapped), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	if got, err := r.PlacementDataRoot(context.Background(), "acme", "", "acme"); err == nil {
		t.Fatalf("PlacementDataRoot(empty pool) through an allocator with no pool lookup = (%q, nil), want a refusal", got)
	}
}

// TestRegisterBarrierTenant_RetryWithAssignmentNoLocalPool proves a retried
// create, whose first attempt reserved the tenant's Assignment, is refused
// with ErrPoolNotConfigured on a node with no local pool, judged before the
// existing Assignment ends the generic-pool step, not with the
// *volume.PoolUnavailableError of a pool this node does not have
// (#2469 finding 2).
func TestRegisterBarrierTenant_RetryWithAssignmentNoLocalPool(t *testing.T) {
	ctx := context.Background()
	system := newPoolSystemBarrier(t)
	if err := system.Initialize(ctx, MustCredentials(ctx, []byte("pool-test-pass"))); err != nil {
		t.Fatalf("system barrier Initialize: %v", err)
	}
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
	allocator := newFakeAllocator()
	if _, err := allocator.Reserve(ctx, "retry", "fast", "retry", 0); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	reg, err := NewBarrierRegistry(poolTestLogger(), system, WithPerTenantRegistry(perTenantReg),
		WithVolumeAllocator(allocator), WithVolumeResolver(newFakeVolumeResolver()))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	_, err = reg.RegisterBarrierTenant(ctx, "retry", true)
	var unavailable *volume.PoolUnavailableError
	if !errors.Is(err, ErrPoolNotConfigured) || errors.As(err, &unavailable) {
		t.Fatalf("RegisterBarrierTenant(reserved tenant, no local pool) = %v, want ErrPoolNotConfigured", err)
	}
}

// TestBarrierRegistry_RequireInsideLocalPool_RefusesTraversal is the
// read-time defense invariant 2 asks for: even though volume.Reserve
// validates a Path at write time (ValidateAssignmentPath, tested in
// pkg/volume), RequireInsideLocalPool re-checks containment on every use so
// a corrupt or pre-catalog record can never resolve outside the pool root.
// fakeAllocator.Reserve, unlike the real Catalog, performs no validation of
// its own, which is what lets this test inject a traversal Path directly.
func TestBarrierRegistry_RequireInsideLocalPool_RefusesTraversal(t *testing.T) {
	cases := []string{"../../etc", "..", ".", "", "acme/prod", "/etc/passwd", "../pool1/victim"}
	for _, path := range cases {
		t.Run(path, func(t *testing.T) {
			allocator := newFakeAllocator()
			resolver := newFakeVolumeResolver()
			resolver.roots["fast"] = t.TempDir()
			if _, err := allocator.Reserve(context.Background(), "acme", "fast", path, 0); err != nil {
				t.Fatalf("Reserve: %v", err)
			}
			r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
				WithVolumeAllocator(allocator), WithVolumeResolver(resolver))
			if err != nil {
				t.Fatalf("NewBarrierRegistry: %v", err)
			}
			if _, err := r.RequireInsideLocalPool(context.Background(), "acme"); !errors.Is(err, ErrTenantPathEscapesPool) {
				t.Fatalf("RequireInsideLocalPool(path=%q) = %v, want ErrTenantPathEscapesPool", path, err)
			}
		})
	}
}

func TestWithVolumeAllocator_NilIsANoOp(t *testing.T) {
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t), WithVolumeAllocator(nil))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	if _, err := r.RequireInsideLocalPool(context.Background(), "acme"); !errors.Is(err, ErrPoolNotConfigured) {
		t.Fatalf("expected ErrPoolNotConfigured after WithVolumeAllocator(nil), got %v", err)
	}
}

func TestWithVolumeResolver_NilIsANoOp(t *testing.T) {
	allocator := newFakeAllocator()
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
		WithVolumeAllocator(allocator), WithVolumeResolver(nil))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	if _, err := r.RequireInsideLocalPool(context.Background(), "acme"); !errors.Is(err, ErrPoolNotConfigured) {
		t.Fatalf("expected ErrPoolNotConfigured after WithVolumeResolver(nil), got %v", err)
	}
}
