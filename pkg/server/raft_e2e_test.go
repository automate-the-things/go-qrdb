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
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// alwaysAbsentCatalog is a DatabaseCatalog that reports every database as
// absent, simulating a node whose database manager has not opened a
// dedicated-raft database created on another node.
type alwaysAbsentCatalog struct{}

func (alwaysAbsentCatalog) DatabaseExists(string, string) (bool, error) { return false, nil }

// TestRaftE2E_ResolveIgnoresLocalCatalog proves that an IsolationRaft database
// resolves through the replicated placement-backed RaftBackendFactory even when
// the node's database manager has not opened it — a raft-isolated tenant's
// databases are opened on first access, after the shard is attached. A
// genuinely unknown database for the raft tenant still surfaces as a 404.
func TestRaftE2E_ResolveIgnoresLocalCatalog(t *testing.T) {
	stack := newRaftE2EStack(t)
	ctx := context.Background()
	stack.createRaftTenantDB(t, "acme", "orders")

	// Simulate a node whose local catalog never recorded the database.
	stack.resolver.catalog = alwaysAbsentCatalog{}

	// The dedicated-raft database still resolves and serves data via the raft
	// backend, despite the local catalog reporting it absent.
	kv, err := stack.resolver.KVService("acme", "orders")
	if err != nil {
		t.Fatalf("resolve with absent local catalog: %v", err)
	}
	if err := kv.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	if got, gerr := kv.Get(ctx, "k"); gerr != nil || string(got) != "v" {
		t.Fatalf("KV.Get = %q, %v; want v", got, gerr)
	}

	// A genuinely unknown database for the raft tenant is a 404.
	_, err = stack.resolver.KVService("acme", "does-not-exist")
	var dnf *rest.DatabaseNotFoundError
	if !errors.As(err, &dnf) {
		t.Fatalf("unknown db: got %T %v, want *rest.DatabaseNotFoundError", err, err)
	}
}

// raftE2EStack bundles the live components the daemon wires for IsolationRaft, so
// the end-to-end test exercises the real create→resolve→data-plane vertical
// through the in-process service seam (no transport/mTLS).
type raftE2EStack struct {
	host     *quicraft.Host
	reg      *seal.BarrierRegistry
	tenants  *tenant.TenantService
	manager  *database.Manager
	dbSvc    service.DatabaseServicer
	raftReg  *RaftBackendFactory
	resolver *restServiceRegistry
}

// newRaftE2EStack assembles the full IsolationRaft stack against real
// subsystems: a volume-pooled barrier registry (system barrier initialized so
// system-managed tenants auto-unseal), a tenant service entitled to raft +
// system-managed barrier, a database manager with a shard allocator, the
// quota-enforcing DatabaseService, the shared-host RaftBackendFactory, and the
// transport-neutral resolver every protocol uses.
func newRaftE2EStack(t *testing.T) *raftE2EStack {
	t.Helper()

	// newVolumePooledRegistry already initializes (and so unseals) the
	// system barrier.
	reg := newVolumePooledRegistry(t)
	allocVal, _ := testVolumeAllocators.Load(reg)
	allocator := allocVal.(volume.Allocator)

	tenants, err := tenant.NewTenantService(seal.NewMemoryBackend(), reg, volTestLogger(),
		tenant.WithDefaultEntitlements(&quota.Entitlements{
			AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeRaft},
			AllowDedicatedRaft:        true,
			AllowSystemManagedBarrier: true,
			AllowedVolumePools:        []string{"default"},
		}),
		tenant.WithVolumeAllocator(allocator),
	)
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}

	mgr := claimingManager(t, volTestLogger(), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })

	// Numeric quota plane (raft-group counter reads the persisted usage record).
	quotaSvc, err := quota.NewService(tenants, volTestLogger())
	if err != nil {
		t.Fatalf("quota.NewService: %v", err)
	}
	quotaSvc.RegisterCounter(quota.ResourceRaftGroups, func(ctx context.Context, id string) (int64, error) {
		return tenants.GetQuotaUsage(ctx, id, quota.ResourceRaftGroups)
	})
	quotaSvc.RegisterCounter(quota.ResourceDatabases, func(ctx context.Context, id string) (int64, error) {
		return tenants.GetQuotaUsage(ctx, id, quota.ResourceDatabases)
	})
	quotaSvc.RegisterCounter(quota.ResourceReplicasPerGroup, func(context.Context, string) (int64, error) {
		return 0, nil
	})
	quotaSvc.RegisterCounter(quota.ResourceTotalReplicas, func(ctx context.Context, id string) (int64, error) {
		return tenants.GetQuotaUsage(ctx, id, quota.ResourceTotalReplicas)
	})

	dbSvc := service.NewDatabaseService(mgr,
		service.WithEntitlementChecker(tenants),
		service.WithTenantInfoLookup(tenants),
		service.WithQuotaChecker(quotaSvc),
		service.WithQuotaUsageRecorder(tenants),
		service.WithTenantDataRootResolver(reg),
	)

	host, _ := newSharedTestHost(t)
	raftReg := NewRaftBackendFactoryFromManager(
		host, sharedHostReplicaID, sharedHostRaftAddr, reg, mgr, volTestLogger())
	t.Cleanup(func() { _ = raftReg.CloseAll() })

	resolver := &restServiceRegistry{
		dbReg:        NewDatabaseServiceRegistry("system"),
		barrierReg:   reg,
		tenantSvc:    tenants,
		catalog:      newManagerCatalog(mgr),
		raftBackend:  raftReg,
		systemTenant: tenantid.System,
	}

	return &raftE2EStack{
		host:     host,
		reg:      reg,
		tenants:  tenants,
		manager:  mgr,
		dbSvc:    dbSvc,
		raftReg:  raftReg,
		resolver: resolver,
	}
}

// createRaftTenantDB creates a system-managed IsolationRaft tenant and a database
// for it through the real DatabaseService.CreateForTenant path, returning the
// tenant DataRoot and the database's runtime info.
func (s *raftE2EStack) createRaftTenantDB(t *testing.T, tenantID, db string) (string, *database.DatabaseInfo) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.tenants.CreateTenant(ctx, tenantID, tenantID, tenant.IsolationRaft, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(%s): %v", tenantID, err)
	}
	info, err := s.dbSvc.CreateForTenant(tenant.WithTenantID(ctx, tenantID),
		database.DatabaseConfig{Name: db})
	if err != nil {
		t.Fatalf("CreateForTenant(%s/%s): %v", tenantID, db, err)
	}
	if _, err := s.tenants.GetTenant(ctx, tenantID); err != nil {
		t.Fatalf("GetTenant(%s): %v", tenantID, err)
	}
	dataRoot, err := s.reg.LocalTenantDataRoot(ctx, tenantID)
	if err != nil {
		t.Fatalf("LocalTenantDataRoot(%s): %v", tenantID, err)
	}
	return dataRoot, info
}
