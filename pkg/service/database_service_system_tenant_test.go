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

package service

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// systemTenantFixture is a service with placement wired and every plan plane
// set to refuse, so a system-tenant call that consults one fails its test.
type systemTenantFixture struct {
	svc   *DatabaseService
	store *placement.Store
	quota *quotaCallRecorder
	ctx   context.Context
}

func newSystemTenantFixture(t *testing.T, nodes []placement.NodeLoad) *systemTenantFixture {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := claimingManager(t, logger, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	store, err := placement.NewStore(newMemPlacementKV())
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	scheduler, err := placement.NewScheduler(&staticTopology{nodes: nodes})
	if err != nil {
		t.Fatalf("placement.NewScheduler: %v", err)
	}
	refuse := func(context.Context, string, string) error {
		t.Error("an entitlement was consulted for the system tenant")
		return nil
	}
	f := &systemTenantFixture{
		store: store,
		quota: &quotaCallRecorder{},
		ctx:   tenant.WithTenantID(context.Background(), tenantid.System),
	}
	caps := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 1, MaxTotalReplicas: 1}}
	svc, ok := NewDatabaseService(mgr,
		WithEntitlementChecker(&mockEntitlementChecker{featureFn: refuse}),
		// The lookup answers every tenant with a volume-isolated record: a
		// create that asked for the system tenant's would be routed by it.
		WithTenantInfoLookup(&fakeTenantInfoLookup{info: &tenant.TenantInfo{ID: tenantid.System, IsolationType: tenant.IsolationVolume}}),
		WithQuotaChecker(newReplicaQuotaChecker(t, caps)),
		WithQuotaUsageRecorder(f.quota),
		WithPlacementStore(store),
		WithPlacementScheduler(scheduler),
		WithDatabaseLogger(logger),
	).(*DatabaseService)
	if !ok {
		t.Fatal("NewDatabaseService did not return *DatabaseService")
	}
	f.svc = svc
	return f
}

// TestCreateForTenant_System_RaftDatabaseIsPlaced verifies a raft database of
// the system tenant gets a replicated placement entry under the system
// tenant's ID, whatever tenant the request names, with no quota reserved, and
// that either drop removes the entry and gives no quota back.
func TestCreateForTenant_System_RaftDatabaseIsPlaced(t *testing.T) {
	drops := map[string]func(*systemTenantFixture) error{
		"tenant drop": func(f *systemTenantFixture) error { return f.svc.DropForTenant(f.ctx, "ops") },
		"admin drop":  func(f *systemTenantFixture) error { return f.svc.Drop(context.Background(), "ops") },
	}
	for name, drop := range drops {
		t.Run(name, func(t *testing.T) {
			f := newSystemTenantFixture(t, healthyNodes("n1", "n2", "n3", "n4"))
			cfg := testRaftDBConfig("ops")
			cfg.Replicas = 3
			cfg.TenantID = "acme"

			info, err := f.svc.CreateForTenant(f.ctx, cfg)
			if err != nil {
				t.Fatalf("CreateForTenant(system): %v", err)
			}
			if info.ShardID < shard.UserMin || info.Replicas != 3 {
				t.Errorf("ShardID = %d, Replicas = %d; want an issued shard and 3 replicas", info.ShardID, info.Replicas)
			}
			db, err := f.svc.manager.Get("ops")
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if db.TenantID() != tenantid.System {
				t.Errorf("owner = %q, want the system tenant", db.TenantID())
			}
			plan, err := f.store.Get(f.ctx, tenantid.System, "ops")
			if err != nil {
				t.Fatalf("placement of the system tenant's database: %v", err)
			}
			if plan.RF != 3 || len(plan.Replicas) != 3 || plan.ShardID != info.ShardID {
				t.Errorf("placement RF = %d, %d replicas, shard %d; want 3, 3 and shard %d", plan.RF, len(plan.Replicas), plan.ShardID, info.ShardID)
			}

			if err := drop(f); err != nil {
				t.Fatalf("drop: %v", err)
			}
			if _, err := f.store.Get(f.ctx, tenantid.System, "ops"); !errors.Is(err, placement.ErrPlacementNotFound) {
				t.Errorf("placement after the drop = %v, want ErrPlacementNotFound", err)
			}
			if _, err := f.svc.manager.Get("ops"); err == nil {
				t.Error("the database survived its drop")
			}
			if len(f.quota.reserved) != 0 || len(f.quota.released) != 0 {
				t.Errorf("quota calls for the system tenant: reserved %v, released %v; want none", f.quota.reserved, f.quota.released)
			}
			if _, err := f.svc.CreateForTenant(f.ctx, cfg); err != nil {
				t.Errorf("create under the dropped name: %v", err)
			}
		})
	}
}

// TestCreateForTenant_System_ClampsReplicasToClusterSize verifies the system
// tenant's replica count is held to the nodes there are.
func TestCreateForTenant_System_ClampsReplicasToClusterSize(t *testing.T) {
	f := newSystemTenantFixture(t, healthyNodes("n1", "n2"))
	cfg := testRaftDBConfig("ops")
	cfg.Replicas = 5
	info, err := f.svc.CreateForTenant(f.ctx, cfg)
	if err != nil {
		t.Fatalf("CreateForTenant(system): %v", err)
	}
	if info.Replicas != 2 {
		t.Errorf("Replicas = %d, want the cluster size 2", info.Replicas)
	}
}

// TestCreateForTenant_System_PlacementFailureRollsBack verifies a system
// database whose replicas cannot be placed is not left behind.
func TestCreateForTenant_System_PlacementFailureRollsBack(t *testing.T) {
	f := newSystemTenantFixture(t, []placement.NodeLoad{{NodeID: "n1", RaftAddr: "n1:1", Healthy: false}})
	if _, err := f.svc.CreateForTenant(f.ctx, testRaftDBConfig("ops")); !errors.Is(err, placement.ErrInsufficientNodes) {
		t.Fatalf("CreateForTenant(system) = %v, want ErrInsufficientNodes", err)
	}
	if _, err := f.svc.manager.Get("ops"); err == nil {
		t.Error("the unplaced database was left in the catalog")
	}
	if len(f.quota.released) != 0 {
		t.Errorf("the rollback released quotas %v the system tenant never reserved", f.quota.released)
	}
}

// TestCreateForTenant_System_JoinGateRefusesMultiReplica verifies the
// join-attestation refusal, which is no plan gate, holds for the system
// tenant: nothing is placed or recorded.
func TestCreateForTenant_System_JoinGateRefusesMultiReplica(t *testing.T) {
	gate, err := cluster.NewJoinAttestationGate(cluster.JoinAttestationConfig{})
	if err != nil {
		t.Fatalf("NewJoinAttestationGate: %v", err)
	}
	f := newSystemTenantFixture(t, healthyNodes("n1", "n2", "n3"))
	WithDatabaseJoinAttestation(gate)(f.svc)
	cfg := testRaftDBConfig("ops")
	cfg.Replicas = 3
	_, err = f.svc.CreateForTenant(f.ctx, cfg)
	if refused, ok := errors.AsType[*cluster.JoinAttestationError](err); !ok || refused.Reason != cluster.JoinAttestationMissing {
		t.Fatalf("3-replica create = %v, want *cluster.JoinAttestationError (missing)", err)
	}
	if placed, err := f.store.List(f.ctx); err != nil || len(placed) != 0 {
		t.Errorf("placements after the refusal = %d, %v; want none", len(placed), err)
	}
	if _, err := f.svc.manager.Get("ops"); err == nil {
		t.Error("the refused database was left in the catalog")
	}
}

// TestCreateForTenant_System_BarrierCreateChecksForExistingLogs verifies the
// system tenant's barrier create still refuses a name whose logs it would
// adopt, and leaves no database.
func TestCreateForTenant_System_BarrierCreateChecksForExistingLogs(t *testing.T) {
	svc, mgr := newTestDatabaseServiceWithBarrier(t)
	logs := &stubLogReclaimer{createErr: &DatabaseLogsExistError{TenantID: tenantid.System, Database: "sealed", Logs: 2}}
	svc.SetLogReclaimer(logs)
	cfg := testDBConfig("sealed")
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	ctx := tenant.WithTenantID(context.Background(), tenantid.System)

	_, err := svc.CreateForTenantWithCredentials(ctx, cfg, seal.MustCredentials(context.Background(), []byte(barrierDatabasePass)))
	if exists, ok := errors.AsType[*DatabaseLogsExistError](err); !ok || exists.Logs != 2 {
		t.Fatalf("barrier create over a refusing check = %v; want the DatabaseLogsExistError", err)
	}
	if len(logs.createChecks) != 1 || logs.createChecks[0] != [2]string{tenantid.System, "sealed"} {
		t.Errorf("create checks = %v; want one for the system tenant", logs.createChecks)
	}
	if _, err := mgr.Get("sealed"); err == nil {
		t.Error("the refused database was left in the catalog")
	}
}
