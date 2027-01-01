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

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// carriedKeyringNode is a node restored from a backup that carries the
// recovery keyring of its one auto-unseal tenant "carried": the tenant's files
// survived, and the node's system barrier is a new one, so the tenant's own
// root-key record does not open on it.
type carriedKeyringNode struct {
	fx      *freshRegistryFixture
	custody *sealtest.Custody
	keyring []byte
	cfg     TenantInfraConfig
}

// newCarriedKeyringNode builds the node with the tenant under isolation; an
// IsolationRaft tenant also has the dedicated-raft database "app". The
// registry of the returned config carries the keyring.
func newCarriedKeyringNode(t *testing.T, isolation tenant.IsolationType) *carriedKeyringNode {
	t.Helper()
	ctx := context.Background()
	fx, reg, perTenantReg := newFreshRegistryFixture(t, &quota.Entitlements{
		AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeVolume, quota.IsolationModeRaft},
		AllowVolumeStorage:        true,
		AllowDedicatedRaft:        true,
		AllowSystemManagedBarrier: true,
		AllowedVolumePools:        []string{"default"},
	})
	if _, err := fx.svc.CreateTenant(ctx, "carried", "Carried", isolation, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	n := &carriedKeyringNode{fx: fx, custody: sealtest.NewCustody(), cfg: TenantInfraConfig{
		Ctx:                  ctx,
		TenantSvc:            fx.svc,
		TenantLookup:         fx.svc,
		VolumePoolConfigured: true,
		Logger:               reattachTestLogger(),
	}}
	if isolation == tenant.IsolationRaft {
		dataRoot, err := reg.LocalTenantDataRoot(ctx, "carried")
		if err != nil {
			t.Fatalf("LocalTenantDataRoot: %v", err)
		}
		mgr := claimingManager(t, reattachTestLogger(), t.TempDir())
		t.Cleanup(func() { _ = mgr.Close() })
		if _, err := mgr.CreateForTenant(tenant.WithTenantID(ctx, "carried"), database.DatabaseConfig{
			Name:    "app",
			Backend: database.BackendRaft,
			Raft:    &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal},
			DataDir: filepath.Join(dataRoot, "databases", "app"),
		}); err != nil {
			t.Fatalf("CreateForTenant: %v", err)
		}
		n.cfg.Host = newRaftReattachHost(t)
		n.cfg.Manager = mgr
		n.cfg.ReplicaID = raftReattachReplicaID
		n.cfg.RaftAddr = raftReattachRaftAddr
	}

	tb, err := reg.GetTenant("carried")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	n.custody.Distributor.SetHolders(seal.DomainRecovery, "alice", "bob", "carol")
	n.custody.Install(tb.Barrier())
	if _, err := tb.Barrier().GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys: %v", err)
	}
	if n.keyring, err = tb.Barrier().ExportRecoveryKeyring(ctx); err != nil {
		t.Fatalf("ExportRecoveryKeyring: %v", err)
	}
	if err := perTenantReg.CloseAll(ctx); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}

	strat, err := seal.NewSoftwareStrategy(ctx, []byte("restored-system-pass"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	fx.system, err = seal.NewStorageBarrier(reattachTestLogger(), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, strat)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := fx.system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("system Initialize: %v", err)
	}
	n.cfg.BarrierReg = fx.rebuildRegistry(t)
	n.cfg.BarrierReg.SetCarriedRecoveryKeyrings(map[string][]byte{"carried": n.keyring})
	return n
}

// TestBuildTenantInfra_CarriedKeyringNotInstalledEndsTheStart: a carried
// recovery keyring the boot restore did not install ends the start with the
// error that names the tenant.
func TestBuildTenantInfra_CarriedKeyringNotInstalledEndsTheStart(t *testing.T) {
	n := newCarriedKeyringNode(t, tenant.IsolationVolume)
	if err := n.fx.system.Put(context.Background(), "__registry:tenant_posture/carried", []byte("}{")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	ti, err := BuildTenantInfra(n.cfg)
	if err == nil {
		_ = ti.Hosts.CloseAll()
	}
	var notInstalled *seal.CarriedKeyringInstallError
	if !errors.As(err, &notInstalled) || notInstalled.TenantID != "carried" {
		t.Fatalf("BuildTenantInfra = %v, want *seal.CarriedKeyringInstallError for the tenant", err)
	}
}

// unlistedAllocator is an allocator whose assignments cannot be listed.
type unlistedAllocator struct {
	volume.Allocator
	err error
}

// ListAll returns a's error.
func (a unlistedAllocator) ListAll(context.Context) ([]volume.Assignment, error) { return nil, a.err }

// TestBuildTenantInfra_RestoreFailureWithoutCarriedKeyringStarts is the
// control: a boot restore that failed without a carried keyring leaves its
// tenants to a later attach and does not end the start.
func TestBuildTenantInfra_RestoreFailureWithoutCarriedKeyringStarts(t *testing.T) {
	fx, cfg := restartedAutoUnsealVolumeTenant(t, "vunlisted")
	errList := errors.New("assignments not listed")
	fx.allocator = unlistedAllocator{Allocator: fx.allocator, err: errList}
	cfg.BarrierReg = fx.rebuildRegistry(t)
	if err := cfg.BarrierReg.RestoreVolumeTenants(cfg.Ctx); !errors.Is(err, errList) {
		t.Fatalf("precondition: RestoreVolumeTenants = %v, want the list error", err)
	}
	ti, err := BuildTenantInfra(cfg)
	if err != nil {
		t.Fatalf("BuildTenantInfra: %v", err)
	}
	t.Cleanup(func() { _ = ti.Hosts.CloseAll() })
	if ti.Hosts.Started("vunlisted") {
		t.Fatal("a tenant whose barrier was not restored has a started Host")
	}
}
