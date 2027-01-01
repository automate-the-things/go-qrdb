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

package seal

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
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

// CheckReserve admits what Reserve would: a tenant placed on another pool
// is refused, every pool is known and never full.
func (a *fakeAllocator) CheckReserve(_ context.Context, tenantID, pool, _ string, _ int64) error {
	if asn, ok := a.assignments[tenantID]; ok && asn.Pool != pool {
		return &volume.TenantAlreadyAssignedError{TenantID: tenantID, CurrentPool: asn.Pool, RequestedPool: pool}
	}
	return nil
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

// newAdmitRegistry builds a registry over allocator and resolver with a
// per-tenant Pebble registry, as a barrier registration needs.
func newAdmitRegistry(t *testing.T, allocator volume.Allocator, resolver VolumeResolver) *BarrierRegistry {
	t.Helper()
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t), WithPerTenantRegistry(perTenantReg),
		WithVolumeAllocator(allocator), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	return r
}

// TestAdmitRegistration_GenericPool proves an unplaced tenant is
// admitted on the first pool the resolver lists, that pool's own error
// answers when it does not resolve while another does, and a node with no
// pool open is ErrPoolNotConfigured.
func TestAdmitRegistration_GenericPool(t *testing.T) {
	resolver := newFakeVolumeResolver()
	resolver.roots["a"] = t.TempDir()
	resolver.roots["b"] = t.TempDir()
	r := newAdmitRegistry(t, newFakeAllocator(), resolver)
	ctx := context.Background()

	if err := AdmitRegistration(ctx, r, "acme"); err != nil {
		t.Fatalf("AdmitRegistration: %v", err)
	}
	if got, err := r.registrationDataRoot(ctx, newFakeAllocator(), resolver, "acme"); err != nil || got != resolver.roots["a"]+"/acme" {
		t.Fatalf("registrationDataRoot = (%q, %v), want (%q, nil)", got, err, resolver.roots["a"]+"/acme")
	}

	r.Attach(WithVolumeResolver(&lockedFirstResolver{fakeVolumeResolver: resolver}))
	var unavailable *volume.PoolUnavailableError
	if err := AdmitRegistration(ctx, r, "acme"); !errors.As(err, &unavailable) || unavailable.Pool != "a" {
		t.Fatalf("AdmitRegistration(first pool locked) = %v, want *volume.PoolUnavailableError for pool a", err)
	}

	r.Attach(WithVolumeResolver(newFakeVolumeResolver()))
	if err := AdmitRegistration(ctx, r, "acme"); !errors.Is(err, ErrPoolNotConfigured) {
		t.Fatalf("AdmitRegistration(no pool open) = %v, want ErrPoolNotConfigured", err)
	}
	if err := AdmitRegistration(ctx, r, ""); !errors.Is(err, ErrEmptyTenantID) {
		t.Fatalf("AdmitRegistration(empty id) = %v, want ErrEmptyTenantID", err)
	}
}

// TestAdmitRegistration_PlacedTenantNoPoolConfigured proves a tenant the
// catalog already placed, on a node whose configuration names no volume
// pool but whose composer still attaches a catalog and a resolver (as qrdbd
// and the SDK node do), is refused with ErrPoolNotConfigured (422) at
// admission and at a retried create, not its pool's
// *volume.PoolUnavailableError; a node whose one configured pool was skipped
// at boot keeps that 503 (#2469 round 8 finding 1).
func TestAdmitRegistration_PlacedTenantNoPoolConfigured(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured int
		wantNoPool bool
	}{
		{name: "configured with no pool", configured: 0, wantNoPool: true},
		{name: "configured pool skipped at boot", configured: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			allocator := newFakeAllocator()
			if _, err := allocator.Reserve(ctx, "acme", "fast", "acme", 0); err != nil {
				t.Fatalf("Reserve: %v", err)
			}
			r := newAdmitRegistry(t, allocator, newFakeVolumeResolver())
			r.Attach(WithConfiguredVolumePools(tc.configured))

			err := AdmitRegistration(ctx, r, "acme")
			retryErr := r.ensureGenericPoolAssignment(ctx, "acme")
			var unavailable *volume.PoolUnavailableError
			if tc.wantNoPool {
				if !errors.Is(err, ErrPoolNotConfigured) || errors.As(err, &unavailable) {
					t.Fatalf("AdmitRegistration(placed, no pool configured) = %v, want ErrPoolNotConfigured without *volume.PoolUnavailableError", err)
				}
				if !errors.Is(retryErr, ErrPoolNotConfigured) {
					t.Fatalf("ensureGenericPoolAssignment(placed, no pool configured) = %v, want ErrPoolNotConfigured", retryErr)
				}
				return
			}
			if !errors.As(err, &unavailable) || unavailable.Pool != "fast" || errors.Is(err, ErrPoolNotConfigured) {
				t.Fatalf("AdmitRegistration(placed, pool skipped at boot) = %v, want *volume.PoolUnavailableError for fast", err)
			}
			if retryErr != nil {
				t.Fatalf("ensureGenericPoolAssignment(placed, pool skipped at boot) = %v, want nil (the placement answers when opened)", retryErr)
			}
		})
	}
}

// allLockedResolver lists pools none of which resolves.
type allLockedResolver struct{ pools []string }

func (a allLockedResolver) Pools() []string { return a.pools }

func (a allLockedResolver) Root(_ context.Context, pool string) (string, error) {
	return "", &volume.PoolUnavailableError{Pool: pool}
}

// TestAdmitRegistration_NoPoolResolvesKeepsCause proves a node none
// of whose pools resolves is refused with ErrPoolNotConfigured that keeps
// each pool's own failure (#2469 round 4 finding 1).
func TestAdmitRegistration_NoPoolResolvesKeepsCause(t *testing.T) {
	r := newAdmitRegistry(t, newFakeAllocator(), allLockedResolver{pools: []string{"a", "b"}})
	err := AdmitRegistration(context.Background(), r, "acme")
	var unresolved *PoolsUnresolvedError
	var unavailable *volume.PoolUnavailableError
	if !errors.Is(err, ErrPoolNotConfigured) || !errors.As(err, &unresolved) || !errors.As(err, &unavailable) {
		t.Fatalf("AdmitRegistration(no pool resolves) = %v, want ErrPoolNotConfigured as *PoolsUnresolvedError keeping *volume.PoolUnavailableError", err)
	}
	if len(unresolved.Pools) != 2 || unavailable.Pool != "a" {
		t.Fatalf("refusal = %+v (first cause pool %q), want pools [a b] and pool a's failure first", unresolved, unavailable.Pool)
	}
	for _, want := range []string{`pool "a"`, `pool "b"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not name %s", err.Error(), want)
		}
	}
}

// pathLeakingResolver lists pools none of which resolves, each failing with
// a cause that embeds a node-local mount path.
type pathLeakingResolver struct{ pools []string }

func (p pathLeakingResolver) Pools() []string { return p.pools }

func (p pathLeakingResolver) Root(_ context.Context, pool string) (string, error) {
	return "", &volume.PoolUnavailableError{Pool: pool, NodeID: "n1",
		Err: &fs.PathError{Op: "stat", Path: "/srv/secret-mounts/" + pool, Err: fs.ErrPermission}}
}

// TestAdmitRegistration_NoPoolResolvesKeepsPathsOffTheWire proves
// the all-pools-failed refusal names the pools but none of their causes'
// node-local paths, which stay reachable through Unwrap and reach the
// server log (#2469 round 6 finding 3).
func TestAdmitRegistration_NoPoolResolvesKeepsPathsOffTheWire(t *testing.T) {
	var logged bytes.Buffer
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
	r, err := NewBarrierRegistry(slog.New(slog.NewTextHandler(&logged, nil)), newSystemBarrier(t),
		WithPerTenantRegistry(perTenantReg), WithVolumeAllocator(newFakeAllocator()),
		WithVolumeResolver(pathLeakingResolver{pools: []string{"a", "b"}}))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	err = AdmitRegistration(context.Background(), r, "acme")
	var unresolved *PoolsUnresolvedError
	var pathErr *fs.PathError
	if !errors.As(err, &unresolved) || !errors.As(err, &pathErr) {
		t.Fatalf("AdmitRegistration(no pool resolves) = %v, want *PoolsUnresolvedError keeping the *fs.PathError cause", err)
	}
	msg := err.Error()
	if strings.Contains(msg, "/srv/secret-mounts") {
		t.Errorf("refusal %q discloses a node-local path", msg)
	}
	for _, want := range []string{`pool "a"`, `pool "b"`} {
		if !strings.Contains(msg, want) {
			t.Errorf("refusal %q does not name %s", msg, want)
		}
	}
	for _, want := range []string{"/srv/secret-mounts/a", "/srv/secret-mounts/b"} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("server log does not keep the cause %s: %q", want, logged.String())
		}
	}
}

// selectedPoolLeakingResolver lists a first pool that fails with a cause
// embedding a node-local mount path and a healthy second pool.
type selectedPoolLeakingResolver struct{ healthy string }

func (s selectedPoolLeakingResolver) Pools() []string { return []string{"a-locked", "b-healthy"} }

func (s selectedPoolLeakingResolver) Root(_ context.Context, pool string) (string, error) {
	if pool == "b-healthy" {
		return s.healthy, nil
	}
	return "", &volume.PoolUnavailableError{Pool: pool, NodeID: "n1",
		Err: &fs.PathError{Op: "stat", Path: "/srv/secret-mounts/" + pool, Err: fs.ErrPermission}}
}

// TestAdmitRegistration_SelectedPoolFailureKeepsPathOffTheWire proves that
// when the selected pool fails while another resolves, the refusal keeps the
// pool's *volume.PoolUnavailableError (the 503) and its *fs.PathError cause
// in the chain, names the pool and node, and carries no node-local path in
// its message, which the server log keeps (#2469 round 8 finding 3).
func TestAdmitRegistration_SelectedPoolFailureKeepsPathOffTheWire(t *testing.T) {
	var logged bytes.Buffer
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
	r, err := NewBarrierRegistry(slog.New(slog.NewTextHandler(&logged, nil)), newSystemBarrier(t),
		WithPerTenantRegistry(perTenantReg), WithVolumeAllocator(newFakeAllocator()),
		WithVolumeResolver(selectedPoolLeakingResolver{healthy: t.TempDir()}))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	err = AdmitRegistration(context.Background(), r, "acme")
	var unavailable *volume.PoolUnavailableError
	var pathErr *fs.PathError
	if !errors.As(err, &unavailable) || unavailable.Pool != "a-locked" || !errors.As(err, &pathErr) {
		t.Fatalf("AdmitRegistration(selected pool locked) = %v, want *volume.PoolUnavailableError for a-locked keeping the *fs.PathError cause", err)
	}
	if errors.Is(err, ErrPoolNotConfigured) {
		t.Fatalf("AdmitRegistration(selected pool locked, another healthy) = %v, want no ErrPoolNotConfigured", err)
	}
	msg := err.Error()
	if strings.Contains(msg, "/srv/secret-mounts") {
		t.Errorf("refusal %q discloses a node-local path", msg)
	}
	for _, want := range []string{`pool "a-locked"`, `node "n1"`} {
		if !strings.Contains(msg, want) {
			t.Errorf("refusal %q does not name %s", msg, want)
		}
	}
	if !strings.Contains(logged.String(), "/srv/secret-mounts/a-locked") {
		t.Errorf("server log does not keep the cause: %q", logged.String())
	}
}

// TestAdmitRegistration_NeedsPerTenantRegistry proves a node whose
// pools resolve but has no per-tenant Pebble registry is refused as
// RegisterBarrierTenant refuses it (#2469 round 4 finding 5).
func TestAdmitRegistration_NeedsPerTenantRegistry(t *testing.T) {
	resolver := newFakeVolumeResolver()
	resolver.roots["a"] = t.TempDir()
	r, err := NewBarrierRegistry(testLogger(), newSystemBarrier(t),
		WithVolumeAllocator(newFakeAllocator()), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	if err := AdmitRegistration(context.Background(), r, "acme"); !errors.Is(err, ErrPerTenantRegistryNotConfigured) {
		t.Fatalf("AdmitRegistration(no per-tenant registry) = %v, want ErrPerTenantRegistryNotConfigured", err)
	}
	if _, err := r.RegisterBarrierTenant(context.Background(), "acme", true); !errors.Is(err, ErrPerTenantRegistryNotConfigured) {
		t.Fatalf("RegisterBarrierTenant(no per-tenant registry) = %v, want ErrPerTenantRegistryNotConfigured", err)
	}
}

// TestAdmitRegistration_RefusesNonDirectoryBarrierPath proves
// admission checks the path registration opens as the tenant's Pebble,
// {tenant directory}/barrier, and not only the tenant directory: a regular
// file there is refused before an isolation change commits, while an
// absent or directory barrier path is admitted (#2469 round 6 finding 2).
func TestAdmitRegistration_RefusesNonDirectoryBarrierPath(t *testing.T) {
	resolver := newFakeVolumeResolver()
	resolver.roots["a"] = t.TempDir()
	r := newAdmitRegistry(t, newFakeAllocator(), resolver)
	ctx := context.Background()
	tenantDir := filepath.Join(resolver.roots["a"], "acme")
	if err := os.MkdirAll(tenantDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := AdmitRegistration(ctx, r, "acme"); err != nil {
		t.Fatalf("AdmitRegistration(no barrier path yet) = %v, want nil", err)
	}

	barrier := filepath.Join(tenantDir, "barrier")
	if err := os.WriteFile(barrier, []byte("not a store"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := AdmitRegistration(ctx, r, "acme")
	var refused *TenantPathIsSymlinkError
	if !errors.As(err, &refused) || refused.Path != barrier {
		t.Fatalf("AdmitRegistration(regular file at barrier) = %v, want *TenantPathIsSymlinkError for %q", err, barrier)
	}
	if strings.Contains(err.Error(), barrier) {
		t.Errorf("refusal %q names the node-local path", err.Error())
	}

	if err := os.Remove(barrier); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(barrier, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := AdmitRegistration(ctx, r, "acme"); err != nil {
		t.Fatalf("AdmitRegistration(barrier directory) = %v, want nil", err)
	}
}

// TestBarrierPathSymlinkRefused proves a symlink at the tenant's barrier
// path, {tenant directory}/barrier, is refused with *TenantPathIsSymlinkError
// whether it links to an existing directory or dangles: at admission, before
// an isolation change commits, and at the registration that would open the
// store through it (#2469 round 8 finding 2).
func TestBarrierPathSymlinkRefused(t *testing.T) {
	parallelUnderFIPS(t)
	for _, tc := range []struct {
		name   string
		target func(t *testing.T) string
	}{
		{name: "link to a directory", target: func(t *testing.T) string { return t.TempDir() }},
		{name: "dangling link", target: func(t *testing.T) string { return filepath.Join(t.TempDir(), "gone") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolver := newFakeVolumeResolver()
			resolver.roots["a"] = t.TempDir()
			r := newAdmitRegistry(t, newFakeAllocator(), resolver)
			ctx := context.Background()
			if err := r.SystemBarrier().Initialize(ctx, Credentials{}); err != nil {
				t.Fatalf("Initialize (system): %v", err)
			}
			tenantDir := filepath.Join(resolver.roots["a"], "acme")
			if err := os.MkdirAll(tenantDir, 0o700); err != nil {
				t.Fatal(err)
			}
			barrier := filepath.Join(tenantDir, "barrier")
			if err := os.Symlink(tc.target(t), barrier); err != nil {
				t.Fatal(err)
			}

			var refused *TenantPathIsSymlinkError
			if err := AdmitRegistration(ctx, r, "acme"); !errors.As(err, &refused) || refused.Path != barrier {
				t.Fatalf("AdmitRegistration(symlink at barrier) = %v, want *TenantPathIsSymlinkError for %q", err, barrier)
			}
			refused = nil
			if _, err := r.RegisterBarrierTenant(ctx, "acme", true); !errors.As(err, &refused) || refused.Path != barrier {
				t.Fatalf("RegisterBarrierTenant(symlink at barrier) = %v, want *TenantPathIsSymlinkError for %q", err, barrier)
			}
		})
	}
}

// rootCountingResolver counts the Root calls made per pool on the
// resolver it wraps.
type rootCountingResolver struct {
	VolumeResolver
	mu    sync.Mutex
	calls map[string]int
}

func (c *rootCountingResolver) Root(ctx context.Context, pool string) (string, error) {
	c.mu.Lock()
	c.calls[pool]++
	c.mu.Unlock()
	return c.VolumeResolver.Root(ctx, pool)
}

// TestAdmitRegistration_ProbesOnlyTheSelectedPool proves admission
// on a healthy placement resolves only the pool it opens, a placed tenant's
// Assignment pool or an unplaced one's generic pool, and probes no other
// pool on the node (#2469 round 5 P2).
func TestAdmitRegistration_ProbesOnlyTheSelectedPool(t *testing.T) {
	ctx := context.Background()
	inner := newFakeVolumeResolver()
	for _, name := range []string{"a", "b", "c"} {
		inner.roots[name] = t.TempDir()
	}
	allocator := newFakeAllocator()
	if _, err := allocator.Reserve(ctx, "placed", "b", "placed", 0); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	for _, tc := range []struct{ tenant, pool string }{{"placed", "b"}, {"fresh", "a"}} {
		resolver := &rootCountingResolver{VolumeResolver: inner, calls: map[string]int{}}
		r := newAdmitRegistry(t, allocator, resolver)
		if err := AdmitRegistration(ctx, r, tc.tenant); err != nil {
			t.Fatalf("AdmitRegistration(%s) = %v, want nil", tc.tenant, err)
		}
		for pool, n := range resolver.calls {
			if pool != tc.pool {
				t.Errorf("AdmitRegistration(%s) resolved pool %q %d time(s), want only %q resolved", tc.tenant, pool, n, tc.pool)
			}
		}
	}
}

// TestAdmitRegistration_RefusesRegularFileAtTenantPath proves
// admission refuses, with *TenantPathIsSymlinkError, a regular file at the
// path registration would open as the tenant's directory, for a tenant with
// no placement and a placed one, and admits an existing directory there
// (#2469 round 5 finding 4).
func TestAdmitRegistration_RefusesRegularFileAtTenantPath(t *testing.T) {
	ctx := context.Background()
	resolver := newFakeVolumeResolver()
	resolver.roots["a"] = t.TempDir()
	allocator := newFakeAllocator()
	if _, err := allocator.Reserve(ctx, "placed", "a", "placed", 0); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	r := newAdmitRegistry(t, allocator, resolver)
	for _, tenant := range []string{"fresh", "placed"} {
		path := filepath.Join(resolver.roots["a"], tenant)
		if err := os.WriteFile(path, []byte("not a directory"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		var notDir *TenantPathIsSymlinkError
		if err := AdmitRegistration(ctx, r, tenant); !errors.As(err, &notDir) || notDir.TenantID != tenant {
			t.Errorf("AdmitRegistration(%s, regular file) = %v, want *TenantPathIsSymlinkError", tenant, err)
		}
		if err := os.Remove(path); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		if err := AdmitRegistration(ctx, r, tenant); err != nil {
			t.Errorf("AdmitRegistration(%s, existing directory) = %v, want nil", tenant, err)
		}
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

// TestBarrierRegistry_PlacementDataRoot_EmptyPoolNeverAnotherTenant proves
// an empty pool names no placement, for a placed tenant or another, so it
// never answers another tenant's directory, and the pool-name-free
// registration's directory is always the tenant's own path (#2469 round 4
// finding 3).
func TestBarrierRegistry_PlacementDataRoot_EmptyPoolNeverAnotherTenant(t *testing.T) {
	ctx := context.Background()
	allocator := newFakeAllocator()
	resolver := newFakeVolumeResolver()
	resolver.roots["fast"] = t.TempDir()
	if _, err := allocator.Reserve(ctx, "alpha", "fast", "alpha", 0); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	r := newAdmitRegistry(t, allocator, resolver)
	alphaDir := resolver.roots["fast"] + "/alpha"

	for _, tenantID := range []string{"alpha", "beta"} {
		if got, err := r.PlacementDataRoot(ctx, tenantID, "", "alpha"); err == nil || got != "" {
			t.Fatalf("PlacementDataRoot(%s, empty pool, alpha's path) = (%q, %v), want a refusal, never alpha's directory %q", tenantID, got, err, alphaDir)
		}
	}
	if got, err := r.registrationDataRoot(ctx, allocator, resolver, "beta"); err != nil || got != resolver.roots["fast"]+"/beta" {
		t.Fatalf("registrationDataRoot(beta) = (%q, %v), want beta's own directory", got, err)
	}
	if err := AdmitRegistration(ctx, r, "beta"); err != nil {
		t.Fatalf("AdmitRegistration(beta) = %v, want nil", err)
	}
	if got, err := r.PlacementDataRoot(ctx, "alpha", "fast", "alpha"); err != nil || got != alphaDir {
		t.Fatalf("PlacementDataRoot(alpha, its pool) = (%q, %v), want (%q, nil)", got, err, alphaDir)
	}
}

// TestAdmitRegistration_AllocatorBehindItsInterface proves an
// allocator reached only through volume.Allocator, which registration can
// reserve through, is admitted too, though the wrapper hides its
// CheckReserve: the read-only check is optional (reserveChecker), so an
// embedder's allocator needs no new method (#2469 round 4 finding 2, round 5
// finding 1).
func TestAdmitRegistration_AllocatorBehindItsInterface(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	system := newPoolSystemBarrier(t)
	if err := system.Initialize(ctx, MustCredentials(ctx, []byte("pool-test-pass"))); err != nil {
		t.Fatalf("system barrier Initialize: %v", err)
	}
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
	resolver := newFakeVolumeResolver()
	resolver.roots["a"] = t.TempDir()
	wrapped := struct{ volume.Allocator }{newFakeAllocator()}
	r, err := NewBarrierRegistry(poolTestLogger(), system, WithPerTenantRegistry(perTenantReg),
		WithVolumeAllocator(wrapped), WithVolumeResolver(resolver))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	if err := AdmitRegistration(ctx, r, "acme"); err != nil {
		t.Fatalf("AdmitRegistration through a volume.Allocator wrapper = %v, want nil", err)
	}
	if _, err := r.RegisterBarrierTenant(ctx, "acme", true); err != nil {
		t.Fatalf("RegisterBarrierTenant through the same wrapper = %v, want nil", err)
	}
}

// TestRegisterBarrierTenant_RetryWithAssignmentNoLocalPool proves a retried
// create, whose first attempt reserved the tenant's Assignment, keeps the
// two refusals of a node without its pool apart, for registration and its
// admission alike: a node with pool wiring and no pool open (one skipped at
// boot under --storage-allow-degraded-volume-boot) answers the 503
// *volume.PoolUnavailableError of the Assignment's pool, not the 422 of a
// node configured with no pool, which a registry with no resolver still
// answers (ErrPoolNotConfigured) (#2469 round 5 finding 2).
func TestRegisterBarrierTenant_RetryWithAssignmentNoLocalPool(t *testing.T) {
	parallelUnderFIPS(t)
	for _, tc := range []struct {
		name            string
		resolver        bool
		wantUnavailable bool
	}{
		{name: "pool skipped at boot", resolver: true, wantUnavailable: true},
		{name: "no pool configured"},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			opts := []Option{WithPerTenantRegistry(perTenantReg), WithVolumeAllocator(allocator)}
			if tc.resolver {
				opts = append(opts, WithVolumeResolver(newFakeVolumeResolver()))
			}
			reg, err := NewBarrierRegistry(poolTestLogger(), system, opts...)
			if err != nil {
				t.Fatalf("NewBarrierRegistry: %v", err)
			}
			for name, call := range map[string]func() error{
				"AdmitRegistration": func() error { return AdmitRegistration(ctx, reg, "retry") },
				"RegisterBarrierTenant": func() error {
					_, err := reg.RegisterBarrierTenant(ctx, "retry", true)
					return err
				},
			} {
				err := call()
				var unavailable *volume.PoolUnavailableError
				if tc.wantUnavailable {
					if !errors.As(err, &unavailable) || unavailable.Pool != "fast" || errors.Is(err, ErrPoolNotConfigured) {
						t.Errorf("%s(reserved tenant, pool skipped at boot) = %v, want *volume.PoolUnavailableError for fast", name, err)
					}
				} else if !errors.Is(err, ErrPoolNotConfigured) || errors.As(err, &unavailable) {
					t.Errorf("%s(reserved tenant, no pool configured) = %v, want ErrPoolNotConfigured", name, err)
				}
			}
		})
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
