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
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// listFnServicer satisfies tenant.TenantServicer by delegating all calls to
// the embedded TenantServicer except ListTenants, which uses the provided
// closure. The embedded interface may be nil when the test only calls
// ListTenants (calling any other method on a nil interface panics).
type listFnServicer struct {
	tenant.TenantServicer
	fn func(context.Context) ([]tenant.TenantInfo, error)
}

func (s *listFnServicer) ListTenants(ctx context.Context) ([]tenant.TenantInfo, error) {
	return s.fn(ctx)
}

// TestReattachVolumeTenants_ListError verifies the ListTenants error is
// propagated unchanged (boot must abort).
func TestReattachVolumeTenants_ListError(t *testing.T) {
	wantErr := errors.New("list failed")
	svc := &listFnServicer{fn: func(context.Context) ([]tenant.TenantInfo, error) {
		return nil, wantErr
	}}

	err := reattachVolumeTenants(context.Background(), svc, nil, nil, reattachTestLogger())
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected propagated list error, got %v", err)
	}
}

// TestReattachVolumeTenants_SkipsUnprovisioned verifies that a volume tenant
// whose barrier is not present in the local registry (this node holds no key
// material for it) is skipped rather than re-registered with the foreign
// replicated DataRoot.
func TestReattachVolumeTenants_SkipsUnprovisioned(t *testing.T) {
	_, reg := newReattachFixture(t)
	svc := &listFnServicer{fn: func(context.Context) ([]tenant.TenantInfo, error) {
		return []tenant.TenantInfo{
			// A non-volume tenant must be skipped before the registry lookup.
			{ID: "prefix-t", IsolationType: tenant.IsolationPrefix},
			// Not registered in reg: must be skipped (deferred to lazy attach).
			{ID: "vol-t", IsolationType: tenant.IsolationVolume, VolumePool: "default"},
		}, nil
	}}

	if err := reattachVolumeTenants(context.Background(), svc, reg, nil, reattachTestLogger()); err != nil {
		t.Fatalf("reattachVolumeTenants: expected nil (unprovisioned tenant skipped), got %v", err)
	}
	if _, gerr := reg.GetTenant("vol-t"); gerr == nil {
		t.Error("unprovisioned volume tenant must not be registered from the replicated DataRoot")
	}
}

// TestReattachRaftTenants_ListError verifies the ListTenants error is
// propagated unchanged.
func TestReattachRaftTenants_ListError(t *testing.T) {
	wantErr := errors.New("list failed")
	svc := &listFnServicer{fn: func(context.Context) ([]tenant.TenantInfo, error) {
		return nil, wantErr
	}}

	err := reattachRaftTenants(context.Background(), svc, nil, nil, nil, reattachTestLogger())
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected propagated list error, got %v", err)
	}
}

// TestReattachRaftTenants_SkipsUnprovisioned verifies that a raft tenant whose
// barrier is not present in the local registry is skipped and deferred to the
// reconciler rather than re-registered with the foreign replicated DataRoot.
func TestReattachRaftTenants_SkipsUnprovisioned(t *testing.T) {
	_, reg := newReattachFixture(t)
	svc := &listFnServicer{fn: func(context.Context) ([]tenant.TenantInfo, error) {
		return []tenant.TenantInfo{
			{ID: "prefix-t", IsolationType: tenant.IsolationPrefix},
			// Not registered in reg: must be skipped (deferred to reconciler).
			{ID: "raft-t", IsolationType: tenant.IsolationRaft, VolumePool: "default"},
		}, nil
	}}

	if err := reattachRaftTenants(context.Background(), svc, reg, nil, nil, reattachTestLogger()); err != nil {
		t.Fatalf("reattachRaftTenants: expected nil (unprovisioned tenant skipped), got %v", err)
	}
	if _, gerr := reg.GetTenant("raft-t"); gerr == nil {
		t.Error("unprovisioned raft tenant must not be registered from the replicated DataRoot")
	}
}

// TestReattachRaftTenants_SkipsNonRaftDatabase verifies a raft tenant's
// non-raft database is never attached: with a nil raft factory, an Attach
// would panic.
func TestReattachRaftTenants_SkipsNonRaftDatabase(t *testing.T) {
	svc, reg := newRaftReattachFixture(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "rnoskip", "No Skip Raft", tenant.IsolationRaft,
		tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(rnoskip): %v", err)
	}

	mgr := claimingManager(t, reattachTestLogger(), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })

	tenantCtx := tenant.WithTenantID(ctx, "rnoskip")
	_, err := mgr.CreateForTenant(tenantCtx, database.DatabaseConfig{
		Name:    "memdb",
		Backend: database.BackendMemory,
	})
	require.NoError(t, err, "CreateForTenant(memdb): unexpected error")

	require.NoError(t, reg.SealTenant("rnoskip"))
	require.NoError(t, reattachRaftTenants(ctx, svc, reg, nil, mgr, reattachTestLogger()))
}

// TestReattachVolumeTenants_UnsealTenantError verifies a failed fallback
// unseal of an auto-unseal volume tenant is returned as *VolumeReattachError.
func TestReattachVolumeTenants_UnsealTenantError(t *testing.T) {
	svc, reg := newReattachFixture(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "vunseal-err", "UnsealErr", tenant.IsolationVolume,
		tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(vunseal-err): %v", err)
	}
	require.NoError(t, reg.SealTenant("vunseal-err"))
	// Seal the system barrier so UnsealTenant fails.
	require.NoError(t, reg.SystemBarrier().Seal())

	rerr := reattachVolumeTenants(ctx, svc, reg, nil, reattachTestLogger())
	var vrErr *VolumeReattachError
	require.True(t, errors.As(rerr, &vrErr),
		"expected *VolumeReattachError from UnsealTenant failure, got %T: %v", rerr, rerr)
}

// TestReattachRaftTenants_UnsealTenantError verifies a failed fallback unseal
// of an auto-unseal raft tenant is returned as *RaftReattachError.
func TestReattachRaftTenants_UnsealTenantError(t *testing.T) {
	svc, reg := newRaftReattachFixture(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "runseal-err", "RUnsealErr", tenant.IsolationRaft,
		tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(runseal-err): %v", err)
	}
	require.NoError(t, reg.SealTenant("runseal-err"))
	// Seal the system barrier so UnsealTenant fails.
	require.NoError(t, reg.SystemBarrier().Seal())

	// nil raftReg and manager: the function returns before any Attach.
	rerr := reattachRaftTenants(ctx, svc, reg, nil, nil, reattachTestLogger())
	var rrErr *RaftReattachError
	require.True(t, errors.As(rerr, &rrErr),
		"expected *RaftReattachError from UnsealTenant failure, got %T: %v", rerr, rerr)
}

const (
	raftReattachReplicaID uint64 = 1
	raftReattachRaftAddr         = "127.0.0.1:63921"
)

// newRaftReattachFixture builds a TenantService whose default entitlements
// permit raft isolation and the system-managed barrier, backed by a pooled,
// system-managed barrier registry whose system barrier is initialized and
// unsealed.
func newRaftReattachFixture(t *testing.T) (*tenant.TenantService, *seal.BarrierRegistry) {
	t.Helper()

	sysStrat, err := seal.NewSoftwareStrategy(context.Background(), []byte("raft-reattach-system-pass"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	system, err := seal.NewStorageBarrier(reattachTestLogger(), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, sysStrat)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := system.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("system Initialize: %v", err)
	}

	reg, _, allocator := sealtest.PooledRegistry(t, system)

	raftSvc, err := tenant.NewTenantService(seal.NewMemoryBackend(), reg, reattachTestLogger(),
		tenant.WithDefaultEntitlements(&quota.Entitlements{
			AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeRaft},
			AllowDedicatedRaft:        true,
			AllowSystemManagedBarrier: true,
			AllowedVolumePools:        []string{"default"},
		}),
		tenant.WithVolumeAllocator(allocator),
	)
	if err != nil {
		t.Fatalf("NewTenantService(raft): %v", err)
	}
	return raftSvc, reg
}

// newRaftReattachHost builds a single-node, transport-less shared Host for
// the reattach test.
func newRaftReattachHost(t *testing.T) *quicraft.Host {
	t.Helper()
	dir := t.TempDir()
	host, err := quicraft.NewHost(quicraftconfig.HostConfig{
		WALDir:        filepath.Join(dir, "wal"),
		NodeHostDir:   filepath.Join(dir, "nodehost"),
		RaftAddress:   raftReattachRaftAddr,
		ListenAddress: raftReattachRaftAddr,
		DeploymentID:  1,
	}, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = host.Close() })
	return host
}

// TestReattachRaftTenants_AutoStartsShard_SelfStaysSealed verifies the boot
// re-attach branch for IsolationRaft: a system-managed raft tenant is unsealed
// credential-free and each of its dedicated database shards is re-started on
// the shared host, while a self-managed raft tenant is left sealed (no shard
// started).
func TestReattachRaftTenants_AutoStartsShard_SelfStaysSealed(t *testing.T) {
	svc, reg := newRaftReattachFixture(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "rauto", "Auto", tenant.IsolationRaft, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(auto raft): %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "rself", "Self", tenant.IsolationRaft, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(self raft): %v", err)
	}

	if _, err := svc.GetTenant(ctx, "rauto"); err != nil {
		t.Fatalf("GetTenant(rauto): %v", err)
	}
	rautoDataRoot, err := reg.LocalTenantDataRoot(ctx, "rauto")
	if err != nil {
		t.Fatalf("LocalTenantDataRoot(rauto): %v", err)
	}

	// Populate the database manager with a dedicated-raft database for the
	// auto tenant, mirroring dbManager.OpenAll at boot.
	mgr := claimingManager(t, reattachTestLogger(), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	autoCtx := tenant.WithTenantID(ctx, "rauto")
	cfg := database.DatabaseConfig{
		Name:    "app",
		Backend: database.BackendRaft,
		Raft:    &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal},
		DataDir: filepath.Join(rautoDataRoot, "databases", "app"),
	}
	if _, err := mgr.CreateForTenant(autoCtx, cfg); err != nil {
		t.Fatalf("CreateForTenant(raft db): %v", err)
	}

	// Simulate shutdown: seal the auto tenant's barrier.
	if err := reg.SealTenant("rauto"); err != nil {
		t.Fatalf("SealTenant(rauto): %v", err)
	}

	host := newRaftReattachHost(t)
	raftReg := NewRaftBackendFactoryFromManager(
		host, raftReattachReplicaID, raftReattachRaftAddr, reg, mgr, reattachTestLogger())
	t.Cleanup(func() { _ = raftReg.CloseAll() })

	if err := reattachRaftTenants(ctx, svc, reg, raftReg, mgr, reattachTestLogger()); err != nil {
		t.Fatalf("reattachRaftTenants: %v", err)
	}

	// Auto tenant: barrier unsealed and its database shard started (resolvable)
	// with a working data plane.
	autoTB, err := reg.GetTenant("rauto")
	if err != nil {
		t.Fatalf("GetTenant(rauto): %v", err)
	}
	if autoTB.IsSealed() {
		t.Error("auto raft tenant barrier should be unsealed after reattach")
	}
	svcs, err := raftReg.Services(ctx, "rauto", "app")
	if err != nil {
		t.Fatalf("auto raft tenant shard should be started after reattach: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put on re-attached shard: %v", err)
	}
	if got, err := svcs.KV.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Fatalf("KV.Get on re-attached shard = %q, %v; want v", got, err)
	}

	// Self-managed tenant: barrier still sealed.
	selfTB, err := reg.GetTenant("rself")
	if err != nil {
		t.Fatalf("GetTenant(rself): %v", err)
	}
	if !selfTB.IsSealed() {
		t.Error("self-managed raft tenant barrier must remain sealed after reattach")
	}
}

// TestReattachRaftTenants_AttachError verifies that reattachRaftTenants
// returns *RaftReattachError when raftReg.Attach fails because the
// RaftBackendFactory has a nil host (ErrRaftBackendUnavailable).
func TestReattachRaftTenants_AttachError(t *testing.T) {
	svc, reg := newRaftReattachFixture(t)
	ctx := context.Background()

	// Create a system-managed (auto-unseal) raft tenant.
	info, err := svc.CreateTenant(ctx, "rattach-err", "AttachErr",
		tenant.IsolationRaft, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
	if err != nil {
		t.Fatalf("CreateTenant(rattach-err): %v", err)
	}

	// Build a database.Manager with a Raft-backed placeholder database owned
	// by the tenant.
	mgr := claimingManager(t, slog.Default(), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	if _, cerr := mgr.Create(database.DatabaseConfig{
		Name:     "raft-db",
		TenantID: info.ID,
		Backend:  database.BackendRaft,
	}); cerr != nil {
		t.Fatalf("manager.Create(raft-db): %v", cerr)
	}

	// Build a RaftBackendFactory with nil host so Attach returns
	// ErrRaftBackendUnavailable without attempting shard start.
	raftReg := NewRaftBackendFactoryFromManager(
		(*quicraft.Host)(nil), 1, "127.0.0.1:0",
		reg, mgr, slog.Default(),
	)

	// Seal the tenant barrier to simulate a daemon restart.
	if err := reg.SealTenant("rattach-err"); err != nil {
		t.Fatalf("SealTenant(rattach-err): %v", err)
	}

	rerr := reattachRaftTenants(ctx, svc, reg, raftReg, mgr, reattachTestLogger())
	if rerr == nil {
		t.Fatal("reattachRaftTenants must return an error when Attach fails")
	}
	var rrErr *RaftReattachError
	if !errors.As(rerr, &rrErr) {
		t.Errorf("expected *RaftReattachError from Attach failure, got %T: %v", rerr, rerr)
	}
}

// freshRegistryFixture holds the persistent boot resources needed to rebuild a
// BarrierRegistry across a simulated restart: the same system barrier, volume
// allocator and resolver survive, while a fresh per-tenant Pebble registry is
// opened so the per-tenant barriers must be re-attached from their persisted
// catalog Assignment.
type freshRegistryFixture struct {
	svc       *tenant.TenantService
	system    *seal.StorageBarrier
	allocator volume.Allocator
	resolver  seal.VolumeResolver
}

// newFreshRegistryFixture builds the first-boot resources and a registry, plus
// a TenantService bound to it. The returned components let a test close the
// per-tenant registry (releasing on-disk Pebble locks) and rebuild a second
// registry over the same volume — exactly what a daemon restart does.
func newFreshRegistryFixture(t *testing.T, ent *quota.Entitlements) (*freshRegistryFixture, *seal.BarrierRegistry, pebblestore.PerTenantRegistry) {
	t.Helper()

	sysStrat, err := seal.NewSoftwareStrategy(context.Background(), []byte("fresh-system-pass"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	system, err := seal.NewStorageBarrier(reattachTestLogger(), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, sysStrat)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := system.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("system Initialize: %v", err)
	}

	allocator, resolver, _ := sealtest.ShareableVolumeComponents(t)

	perTenantReg := pebblestore.NewPerTenantRegistry()
	reg, err := seal.NewBarrierRegistry(reattachTestLogger(), system,
		seal.WithVolumeAllocator(allocator),
		seal.WithVolumeResolver(resolver),
		seal.WithPerTenantRegistry(perTenantReg),
	)
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}

	svc, err := tenant.NewTenantService(seal.NewMemoryBackend(), reg, reattachTestLogger(),
		tenant.WithDefaultEntitlements(ent),
		tenant.WithVolumeAllocator(allocator),
	)
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}

	return &freshRegistryFixture{svc: svc, system: system, allocator: allocator, resolver: resolver}, reg, perTenantReg
}

// rebuildRegistry simulates a daemon restart: the per-tenant Pebble registry is
// fresh (knows no tenants), while the surviving system barrier, volume
// allocator and resolver are reused. The returned registry therefore has no
// per-tenant barriers in memory, forcing reattach to re-register each volume
// tenant from disk.
func (f *freshRegistryFixture) rebuildRegistry(t *testing.T) *seal.BarrierRegistry {
	t.Helper()
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(context.Background()) })
	reg, err := seal.NewBarrierRegistry(reattachTestLogger(), f.system,
		seal.WithVolumeAllocator(f.allocator),
		seal.WithVolumeResolver(f.resolver),
		seal.WithPerTenantRegistry(perTenantReg),
	)
	if err != nil {
		t.Fatalf("rebuild NewBarrierRegistry: %v", err)
	}
	return reg
}

// TestReattachVolumeTenants_FreshRegistryReRegisters drives the boot
// re-registration branch: after a simulated restart the rebuilt registry has no
// in-memory per-tenant barrier, so reattachVolumeTenants must re-open it from
// the persisted data root (RegisterVolumeTenant), unseal the auto-unseal
// tenant credential-free, and re-attach its Host.
func TestReattachVolumeTenants_FreshRegistryReRegisters(t *testing.T) {
	fx, reg1, perTenantReg1 := newFreshRegistryFixture(t, &quota.Entitlements{
		AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeVolume},
		AllowVolumeStorage:        true,
		AllowSystemManagedBarrier: true,
		AllowedVolumePools:        []string{"default"},
	})
	ctx := context.Background()

	if _, err := fx.svc.CreateTenant(ctx, "vfresh", "Fresh", tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	// Simulate shutdown: release the first registry's on-disk Pebble handle so
	// the rebuilt registry can re-open the persisted per-tenant barrier.
	_ = reg1
	if err := perTenantReg1.CloseAll(ctx); err != nil {
		t.Fatalf("CloseAll(perTenantReg1): %v", err)
	}

	reg2 := fx.rebuildRegistry(t)

	// The rebuilt registry does not yet know the tenant.
	if _, err := reg2.GetTenant("vfresh"); err == nil {
		t.Fatal("precondition: rebuilt registry must not know the tenant before reattach")
	}

	hostReg := NewTenantHostRegistryFromLookup(reg2, fx.svc, reattachTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	// Mirror the boot sequence: RestoreVolumeTenants re-registers + unseals the
	// barrier from the node-local persisted tenant-root record before the
	// attach-only reattach pass rebuilds the Host.
	if err := reg2.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants: %v", err)
	}
	if err := reattachVolumeTenants(ctx, fx.svc, reg2, hostReg, reattachTestLogger()); err != nil {
		t.Fatalf("reattachVolumeTenants: %v", err)
	}

	// The tenant barrier is now re-registered and unsealed, and its Host built.
	tb, err := reg2.GetTenant("vfresh")
	if err != nil {
		t.Fatalf("GetTenant after reattach: %v", err)
	}
	if tb.IsSealed() {
		t.Error("re-registered auto-unseal tenant barrier should be unsealed")
	}
	if _, err := hostReg.Services(ctx, "vfresh"); err != nil {
		t.Errorf("re-attached tenant Host should be resolvable: %v", err)
	}
}

// TestReattachRaftTenants_FreshRegistryReRegisters drives the boot
// re-registration branch for IsolationRaft: after a simulated restart the
// rebuilt registry has no in-memory per-tenant barrier, so reattachRaftTenants
// must re-open it from the persisted data root (RegisterVolumeTenant), unseal
// the auto-unseal tenant credential-free, and re-start each dedicated raft
// database shard on the shared host.
func TestReattachRaftTenants_FreshRegistryReRegisters(t *testing.T) {
	fx, reg1, perTenantReg1 := newFreshRegistryFixture(t, &quota.Entitlements{
		AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeRaft},
		AllowDedicatedRaft:        true,
		AllowSystemManagedBarrier: true,
		AllowedVolumePools:        []string{"default"},
	})
	ctx := context.Background()

	if _, err := fx.svc.CreateTenant(ctx, "rfresh", "Fresh Raft", tenant.IsolationRaft, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	rtDataRoot, err := reg1.LocalTenantDataRoot(ctx, "rfresh")
	if err != nil {
		t.Fatalf("LocalTenantDataRoot: %v", err)
	}

	// Populate the database manager with a dedicated-raft database for the
	// tenant, mirroring dbManager.OpenAll at boot.
	mgr := claimingManager(t, reattachTestLogger(), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	tctx := tenant.WithTenantID(ctx, "rfresh")
	cfg := database.DatabaseConfig{
		Name:    "app",
		Backend: database.BackendRaft,
		Raft:    &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal},
		DataDir: filepath.Join(rtDataRoot, "databases", "app"),
	}
	if _, err := mgr.CreateForTenant(tctx, cfg); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}

	// Simulate shutdown: release the first registry's on-disk Pebble handle.
	_ = reg1
	if err := perTenantReg1.CloseAll(ctx); err != nil {
		t.Fatalf("CloseAll(perTenantReg1): %v", err)
	}

	reg2 := fx.rebuildRegistry(t)
	if _, err := reg2.GetTenant("rfresh"); err == nil {
		t.Fatal("precondition: rebuilt registry must not know the tenant before reattach")
	}

	host := newRaftReattachHost(t)
	raftReg := NewRaftBackendFactoryFromManager(
		host, raftReattachReplicaID, raftReattachRaftAddr, reg2, mgr, reattachTestLogger())
	t.Cleanup(func() { _ = raftReg.CloseAll() })

	// Mirror the boot sequence: RestoreVolumeTenants re-registers + unseals the
	// barrier from the node-local persisted tenant-root record before the
	// attach-only reattach pass re-starts the dedicated shard.
	if err := reg2.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants: %v", err)
	}
	if err := reattachRaftTenants(ctx, fx.svc, reg2, raftReg, mgr, reattachTestLogger()); err != nil {
		t.Fatalf("reattachRaftTenants: %v", err)
	}

	tb, err := reg2.GetTenant("rfresh")
	if err != nil {
		t.Fatalf("GetTenant after reattach: %v", err)
	}
	if tb.IsSealed() {
		t.Error("re-registered auto-unseal raft tenant barrier should be unsealed")
	}
	svcs, err := raftReg.Services(ctx, "rfresh", "app")
	if err != nil {
		t.Fatalf("re-attached raft shard should be resolvable: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put on re-attached shard: %v", err)
	}
	if got, err := svcs.KV.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Fatalf("KV.Get on re-attached shard = %q, %v; want v", got, err)
	}
}

// reattachTestLogger returns a logger that discards all output, used to keep
// reattach tests noise-free.
func reattachTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newReattachFixture builds a TenantService backed by a pooled,
// system-managed barrier registry whose system barrier is initialized and
// unsealed, suitable for exercising reattachVolumeTenants. Default
// entitlements permit volume isolation and the system-managed barrier so
// both modes can be created.
func newReattachFixture(t *testing.T) (*tenant.TenantService, *seal.BarrierRegistry) {
	t.Helper()
	svc, reg, _ := newReattachFixtureStore(t)
	return svc, reg
}

// newReattachFixtureStore is newReattachFixture that also returns the tenant
// metadata store, for a test that must plant a record CreateTenant would not
// write.
func newReattachFixtureStore(t *testing.T) (*tenant.TenantService, *seal.BarrierRegistry, *seal.MemoryBackend) {
	t.Helper()

	sysStrat, err := seal.NewSoftwareStrategy(context.Background(), []byte("reattach-system-pass"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	system, err := seal.NewStorageBarrier(reattachTestLogger(), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, sysStrat)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := system.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("system Initialize: %v", err)
	}

	reg, _, allocator := sealtest.PooledRegistry(t, system)

	store := seal.NewMemoryBackend()
	svc, err := tenant.NewTenantService(store, reg, reattachTestLogger(),
		tenant.WithDefaultEntitlements(&quota.Entitlements{
			AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeVolume},
			AllowVolumeStorage:        true,
			AllowSystemManagedBarrier: true,
			AllowedVolumePools:        []string{"default"},
		}),
		tenant.WithVolumeAllocator(allocator),
	)
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	return svc, reg, store
}

// TestReattachVolumeTenants_AutoBuildsHost_SelfStaysSealed verifies the boot
// re-attach branch: a system-managed (auto-unseal) volume tenant is unsealed
// credential-free and its Host is built, while a self-managed tenant is left
// sealed and its Host is NOT built (the tenant admin must unseal first).
func TestReattachVolumeTenants_AutoBuildsHost_SelfStaysSealed(t *testing.T) {
	svc, reg := newReattachFixture(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "vauto", "Auto", tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(auto): %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "vself", "Self", tenant.IsolationVolume, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(self): %v", err)
	}

	// Simulate shutdown: seal the auto barrier (the self one was never
	// initialized and is already sealed).
	if err := reg.SealTenant("vauto"); err != nil {
		t.Fatalf("SealTenant(vauto): %v", err)
	}

	hostReg := NewTenantHostRegistryFromLookup(reg, svc, reattachTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	if err := reattachVolumeTenants(ctx, svc, reg, hostReg, reattachTestLogger()); err != nil {
		t.Fatalf("reattachVolumeTenants: %v", err)
	}

	// Auto tenant: barrier unsealed and Host built (resolvable).
	autoTB, err := reg.GetTenant("vauto")
	if err != nil {
		t.Fatalf("GetTenant(vauto): %v", err)
	}
	if autoTB.IsSealed() {
		t.Error("auto tenant barrier should be unsealed after reattach")
	}
	if _, err := hostReg.Services(ctx, "vauto"); err != nil {
		t.Errorf("auto tenant Host should be built after reattach: %v", err)
	}

	// Self-managed tenant: barrier still sealed, Host NOT built.
	selfTB, err := reg.GetTenant("vself")
	if err != nil {
		t.Fatalf("GetTenant(vself): %v", err)
	}
	if !selfTB.IsSealed() {
		t.Error("self-managed tenant barrier must remain sealed after reattach")
	}
	if _, err := hostReg.Services(ctx, "vself"); err == nil {
		t.Error("self-managed tenant Host must NOT be built while sealed")
	}
}

// TestReattachVolumeTenants_AttachError verifies that reattachVolumeTenants
// returns *VolumeReattachError when hostReg.Attach fails because a file at
// {DataRoot}/databases blocks directory creation.
func TestReattachVolumeTenants_AttachError(t *testing.T) {
	svc, reg := newReattachFixture(t)
	ctx := context.Background()

	// Create a system-managed (auto-unseal) volume tenant.
	if _, err := svc.CreateTenant(ctx, "vattach-err", "AttachErr",
		tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(vattach-err): %v", err)
	}

	// Block newTenantHost from creating {DataRoot}/databases/{wal,nodehost} by
	// pre-creating a plain file at {DataRoot}/databases.
	dataRoot, err := reg.LocalTenantDataRoot(ctx, "vattach-err")
	if err != nil {
		t.Fatalf("LocalTenantDataRoot(vattach-err): %v", err)
	}
	dbsPath := filepath.Join(dataRoot, "databases")
	if err := os.WriteFile(dbsPath, []byte("block"), 0o600); err != nil {
		t.Fatalf("WriteFile(%s): %v", dbsPath, err)
	}

	// Seal the tenant barrier to simulate a daemon restart.
	if err := reg.SealTenant("vattach-err"); err != nil {
		t.Fatalf("SealTenant(vattach-err): %v", err)
	}

	hostReg := NewTenantHostRegistryFromLookup(reg, svc, reattachTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	rerr := reattachVolumeTenants(ctx, svc, reg, hostReg, reattachTestLogger())
	if rerr == nil {
		t.Fatal("reattachVolumeTenants must return an error when Attach fails")
	}
	var vrErr *VolumeReattachError
	if !errors.As(rerr, &vrErr) {
		t.Errorf("expected *VolumeReattachError from Attach failure, got %T: %v", rerr, rerr)
	}
}
