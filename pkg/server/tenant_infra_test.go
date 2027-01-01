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
	"path/filepath"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// TestBuildTenantInfra_HostWithoutManager_ReturnsConfigError verifies that
// passing a non-nil Host with a nil Manager returns TenantInfraConfigError
// instead of panicking inside NewRaftBackendFactoryFromManager or
// reattachRaftTenants. This is the canonical contract violation for BUG 3.
func TestBuildTenantInfra_HostWithoutManager_ReturnsConfigError(t *testing.T) {
	// new(quicraft.Host) is a non-nil pointer to a zeroed Host struct.  No Raft
	// infrastructure is started; the guard fires before any Host method is called.
	_, err := BuildTenantInfra(TenantInfraConfig{
		Ctx:  context.Background(),
		Host: new(quicraft.Host),
		// Manager intentionally omitted — the contract violation under test.
	})

	var cfgErr *TenantInfraConfigError
	if !errors.As(err, &cfgErr) {
		t.Fatalf("expected *TenantInfraConfigError, got %T: %v", err, err)
	}
	if cfgErr.Field != "Manager" {
		t.Errorf("TenantInfraConfigError.Field = %q, want %q", cfgErr.Field, "Manager")
	}
}

// TestBuildTenantInfra_HostWithoutManager_AllOtherFieldsNonNil_ReturnsConfigError
// verifies that TenantInfraConfigError is returned even when BarrierReg,
// TenantSvc are non-nil and VolumePoolConfigured is true — i.e. the guard fires before
// reattachRaftTenants dereferences the nil Manager.
//
// Without the fix the original code would enter the IsolationRaft block
// and either panic inside NewRaftBackendFactoryFromManager (nil manager
// dereference) or panic inside reattachRaftTenants (manager.List() on nil).
func TestBuildTenantInfra_HostWithoutManager_AllOtherFieldsNonNil_ReturnsConfigError(t *testing.T) {
	_, reg := newRaftReattachFixture(t)
	svc, _ := newRaftReattachFixture(t)

	_, err := BuildTenantInfra(TenantInfraConfig{
		Ctx:          context.Background(),
		BarrierReg:   reg,
		TenantSvc:    svc,
		TenantLookup: svc,
		// VolumePoolConfigured true so the IsolationVolume block is entered
		// and ti.Hosts is built — verifying that it is cleaned up before the
		// TenantInfraConfigError is returned.
		VolumePoolConfigured: true,
		Host:                 new(quicraft.Host),
		// Manager intentionally omitted.
		Logger: reattachTestLogger(),
	})

	var cfgErr *TenantInfraConfigError
	if !errors.As(err, &cfgErr) {
		t.Fatalf("expected *TenantInfraConfigError, got %T: %v", err, err)
	}
	if cfgErr.Field != "Manager" {
		t.Errorf("TenantInfraConfigError.Field = %q, want %q", cfgErr.Field, "Manager")
	}
}

// restartedAutoUnsealVolumeTenant creates an auto-unseal volume tenant, then
// simulates a restart: the returned registry is fresh and knows the tenant
// only from its persisted root record, exactly what BuildTenantInfra sees at
// boot.
func restartedAutoUnsealVolumeTenant(t *testing.T, id string) (*freshRegistryFixture, TenantInfraConfig) {
	t.Helper()
	fx, _, perTenantReg1 := newFreshRegistryFixture(t, &quota.Entitlements{
		AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeVolume},
		AllowVolumeStorage:        true,
		AllowSystemManagedBarrier: true,
		AllowedVolumePools:        []string{"default"},
	})
	ctx := context.Background()
	if _, err := fx.svc.CreateTenant(ctx, id, id, tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := perTenantReg1.CloseAll(ctx); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	reg2 := fx.rebuildRegistry(t)
	return fx, TenantInfraConfig{
		Ctx:                  ctx,
		BarrierReg:           reg2,
		TenantSvc:            fx.svc,
		TenantLookup:         fx.svc,
		VolumePoolConfigured: true,
		Logger:               reattachTestLogger(),
	}
}

// TestBuildTenantInfra_UnderClusterSealingStartsNoTenantBeforeTheRecordIsRead
// pins boot ordering under cluster sealing: BuildTenantInfra runs before the
// composer can install the seal monitor -- the monitor seals through the
// registries BuildTenantInfra returns -- so the eager re-attach of an
// auto-unseal tenant would start a tenant whose record says sealed before this
// node has read it. With a cluster sealer wired, nothing starts at boot; the
// gated reconciler and first access, which both consult the record, start it.
func TestBuildTenantInfra_UnderClusterSealingStartsNoTenantBeforeTheRecordIsRead(t *testing.T) {
	_, cfg := restartedAutoUnsealVolumeTenant(t, "vsealed")
	cfg.ClusterSealer = clusterseal.NewDeferred()
	ti, err := BuildTenantInfra(cfg)
	if err != nil {
		t.Fatalf("BuildTenantInfra: %v", err)
	}
	t.Cleanup(func() { _ = ti.Hosts.CloseAll() })
	if ti.Hosts.Started("vsealed") {
		t.Fatal("an auto-unseal tenant's Host started at boot under cluster sealing, before this node read its seal record")
	}
	if _, err := cfg.BarrierReg.GetTenant("vsealed"); err != nil {
		t.Fatalf("the tenant's barrier was not restored, so nothing can start it later: %v", err)
	}
}

// TestBuildTenantInfra_WithoutClusterSealingReattachesEagerly is the control:
// a node with no cluster sealer keeps the eager re-attach that makes an
// auto-unseal tenant's data reachable as soon as the node serves.
func TestBuildTenantInfra_WithoutClusterSealingReattachesEagerly(t *testing.T) {
	_, cfg := restartedAutoUnsealVolumeTenant(t, "veager")
	ti, err := BuildTenantInfra(cfg)
	if err != nil {
		t.Fatalf("BuildTenantInfra: %v", err)
	}
	t.Cleanup(func() { _ = ti.Hosts.CloseAll() })
	if !ti.Hosts.Started("veager") {
		t.Fatal("an auto-unseal tenant's Host did not start at boot without cluster sealing")
	}
}

// raftTenantBootConfig creates an auto-unseal IsolationRaft tenant "rauto"
// with one dedicated-raft database "app", seals the tenant as a shutdown
// would, and returns the BuildTenantInfra config a restarting node would
// pass: the raft path is gated on Host, Manager, the barrier registry, a
// tenant service and a configured volume pool.
func raftTenantBootConfig(t *testing.T) TenantInfraConfig {
	t.Helper()
	svc, reg := newRaftReattachFixture(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "rauto", "Auto", tenant.IsolationRaft, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(rauto): %v", err)
	}
	dataRoot, err := reg.LocalTenantDataRoot(ctx, "rauto")
	if err != nil {
		t.Fatalf("LocalTenantDataRoot(rauto): %v", err)
	}
	mgr := claimingManager(t, reattachTestLogger(), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.CreateForTenant(tenant.WithTenantID(ctx, "rauto"), database.DatabaseConfig{
		Name:    "app",
		Backend: database.BackendRaft,
		Raft:    &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal},
		DataDir: filepath.Join(dataRoot, "databases", "app"),
	}); err != nil {
		t.Fatalf("CreateForTenant(app): %v", err)
	}
	if err := reg.SealTenant("rauto"); err != nil {
		t.Fatalf("SealTenant(rauto): %v", err)
	}

	return TenantInfraConfig{
		Ctx:                  ctx,
		BarrierReg:           reg,
		TenantSvc:            svc,
		TenantLookup:         svc,
		VolumePoolConfigured: true,
		Logger:               reattachTestLogger(),
		Host:                 newRaftReattachHost(t),
		Manager:              mgr,
		ReplicaID:            raftReattachReplicaID,
		RaftAddr:             raftReattachRaftAddr,
	}
}

// TestBuildTenantInfra_RaftTenantShardsServeAtBoot: with no cluster sealer, a
// restarting node re-attaches its auto-unseal raft tenant's database shards
// eagerly, so the data plane serves as soon as the node does; the configured
// import-session bounds reach those shards (a second concurrent session is
// refused when the limit is one); the system shard's raft settings reach
// the factory and the volume registry that start them; the node reports leading the single-replica
// group; and with no placement table no reconciler is built.
func TestBuildTenantInfra_RaftTenantShardsServeAtBoot(t *testing.T) {
	cfg := raftTenantBootConfig(t)
	cfg.ImportSession = qrdbconfig.ImportSessionConfig{MaxSessionsPerTenant: 1}
	cfg.Raft = qrdbconfig.RaftConfig{SnapshotEntries: 40, CompactionOverhead: 10, LeaseRead: qrdbconfig.BoolPtr(false)}

	ti, err := BuildTenantInfra(cfg)
	if err != nil {
		t.Fatalf("BuildTenantInfra: %v", err)
	}
	t.Cleanup(func() {
		_ = ti.Raft.CloseAll()
		_ = ti.Hosts.CloseAll()
	})
	if ti.Raft == nil {
		t.Fatal("BuildTenantInfra built no raft factory with a Host, Manager and volume pool")
	}
	// Both kinds of tenant shard run with the system shard's raft settings.
	_, volume := buildTenantRaftConfigs(t.TempDir(), ti.Hosts.raftCfg)
	for kind, got := range map[string]quicraftconfig.Config{
		"dedicated": ti.Raft.shardConfig(&shardStartPlan{shardID: 1000, replicaID: 1}, t.TempDir()),
		"volume":    volume,
	} {
		if got.SnapshotEntries != 40 || got.CompactionOverhead != 10 || got.LeaseRead {
			t.Errorf("%s tenant shard: snapshot %d, overhead %d, lease read %v; want the system shard's 40, 10, false",
				kind, got.SnapshotEntries, got.CompactionOverhead, got.LeaseRead)
		}
	}
	if ti.Reconciler != nil {
		t.Fatal("a reconciler was built without a placement table to converge on")
	}

	ctx := auth.WithIdentity(context.Background(), &auth.Identity{TenantID: "rauto", Subject: "alice"})
	svcs, err := ti.Raft.Services(ctx, "rauto", "app")
	if err != nil {
		t.Fatalf("raft tenant shard not serving after boot: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put on the re-attached shard: %v", err)
	}
	if got, err := svcs.KV.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Fatalf("KV.Get = %q, %v; want v", got, err)
	}

	opts := service.ImportOptions{Format: "csv", KeyField: "id", ValueMode: "row"}
	if _, err := svcs.Batch.ImportBegin(ctx, opts); err != nil {
		t.Fatalf("first ImportBegin: %v", err)
	}
	if _, err := svcs.Batch.ImportBegin(ctx, opts); !errors.As(err, new(*service.ImportQuotaExceededError)) {
		t.Fatalf("second ImportBegin error = %T (%v), want *service.ImportQuotaExceededError -- the import-session config did not reach the raft shard", err, err)
	}

	// The Put above committed, so this single-replica group has a leader and
	// it is this node; a database it never started is answered false without
	// attaching anything.
	if !ti.Raft.LeadsDatabase("rauto", "app") {
		t.Error("LeadsDatabase(rauto, app) = false for this node's single-replica group")
	}
	if ti.Raft.LeadsDatabase("rauto", "never-created") {
		t.Error("LeadsDatabase reported leading a database this node never started")
	}
	for _, s := range ti.Raft.ListStarted() {
		if s.Database == "never-created" {
			t.Fatal("LeadsDatabase attached a shard for a database it was only asked about")
		}
	}
}

// TestBuildTenantInfra_UnderClusterSealingStartsNoRaftShardBeforeTheRecordIsRead
// is the raft-tenant twin of the volume-tenant ordering test: with a cluster
// sealer wired, no raft tenant shard starts at boot -- the seal monitor that
// would refuse a sealed tenant is installed only after BuildTenantInfra
// returns -- and, with a placement table, the gated reconciler that will start
// them is built (not started) for the caller.
func TestBuildTenantInfra_UnderClusterSealingStartsNoRaftShardBeforeTheRecordIsRead(t *testing.T) {
	cfg := raftTenantBootConfig(t)
	cfg.ClusterSealer = clusterseal.NewDeferred()
	store, err := placement.NewStore(newMemKV())
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	cfg.PlacementStore = store

	ti, err := BuildTenantInfra(cfg)
	if err != nil {
		t.Fatalf("BuildTenantInfra: %v", err)
	}
	t.Cleanup(func() {
		_ = ti.Raft.CloseAll()
		_ = ti.Hosts.CloseAll()
	})
	if ti.Raft == nil {
		t.Fatal("BuildTenantInfra built no raft factory")
	}
	if started := ti.Raft.ListStarted(); len(started) != 0 {
		t.Fatalf("raft shards started at boot under cluster sealing, before the seal record was read: %+v", started)
	}
	if ti.Reconciler == nil {
		t.Fatal("no reconciler built over the placement table; nothing would start the raft tenant's shards")
	}
}
