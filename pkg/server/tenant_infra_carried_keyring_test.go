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
	"fmt"
	"path/filepath"
	"testing"
	"time"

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

	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("restored-system-pass"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	fx.system, err = seal.NewStorageBarrier(reattachTestLogger(), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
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

// recoverTenant opens the tenant's barrier with a quorum of its recovery
// holders.
func (n *carriedKeyringNode) recoverTenant(t *testing.T) {
	t.Helper()
	tb, err := n.cfg.BarrierReg.GetTenant("carried")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	n.custody.Install(tb.Barrier())
	out, err := n.custody.Quorum(context.Background(), tb.Barrier(), seal.DomainRecovery, seal.OpRecover, "alice", "carol")
	if err != nil || !out.Complete || tb.IsSealed() {
		t.Fatalf("recovery quorum = %+v, %v; sealed=%v", out, err, tb.IsSealed())
	}
}

// build starts the node's tenant stack and returns it with the closer that
// stops it, which also runs at the end of the test.
func (n *carriedKeyringNode) build(t *testing.T) (*TenantInfra, func()) {
	t.Helper()
	ti, err := BuildTenantInfra(n.cfg)
	if err != nil {
		t.Fatalf("BuildTenantInfra: %v", err)
	}
	closeAll := func() {
		if ti.Raft != nil {
			if err := ti.Raft.CloseAll(); err != nil {
				t.Errorf("Raft.CloseAll: %v", err)
			}
		}
		if err := ti.Hosts.CloseAll(); err != nil {
			t.Errorf("Hosts.CloseAll: %v", err)
		}
	}
	t.Cleanup(closeAll)
	return ti, closeAll
}

// installBeforeStart installs the keyring as an earlier start did, runs edit on
// the tenant's own store, and gives the node a registry that carries none.
func (n *carriedKeyringNode) installBeforeStart(t *testing.T, edit func(store seal.StorageBackend) error) {
	t.Helper()
	ctx := context.Background()
	perTenantReg := pebblestore.NewPerTenantRegistry()
	t.Cleanup(func() { _ = perTenantReg.CloseAll(ctx) })
	first, err := seal.NewBarrierRegistry(reattachTestLogger(), n.fx.system,
		seal.WithVolumeAllocator(n.fx.allocator),
		seal.WithVolumeResolver(n.fx.resolver),
		seal.WithPerTenantRegistry(perTenantReg))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	first.SetCarriedRecoveryKeyrings(map[string][]byte{"carried": n.keyring})
	if err := first.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants: %v", err)
	}
	storage, err := perTenantReg.Get("carried")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if err := edit(seal.NewNamespacedBackend("carried/", seal.NewStorageAdapter(storage))); err != nil {
		t.Fatalf("edit the tenant's store: %v", err)
	}
	if err := perTenantReg.CloseAll(ctx); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	n.cfg.BarrierReg = n.fx.rebuildRegistry(t)
}

// attached reports whether the tenant's data plane runs on the node.
func attached(ti *TenantInfra) bool {
	if ti.Raft != nil && len(ti.Raft.ListStarted()) > 0 {
		return true
	}
	return ti.Hosts.Started("carried")
}

// TestBuildTenantInfra_CarriedKeyringTenantAttachesAfterRecovery: a node whose
// auto-unseal tenant waits for its recovery quorum starts, with the tenant
// sealed and nothing of it attached, on the start that installs the keyring
// and on one that finds it installed. The quorum then attaches the tenant's
// Host, or its raft database shards, without an access.
func TestBuildTenantInfra_CarriedKeyringTenantAttachesAfterRecovery(t *testing.T) {
	for _, isolation := range []tenant.IsolationType{tenant.IsolationVolume, tenant.IsolationRaft} {
		for _, installed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/installed=%v", isolation, installed), func(t *testing.T) {
				n := newCarriedKeyringNode(t, isolation)
				if installed {
					n.installBeforeStart(t, func(seal.StorageBackend) error { return nil })
				}
				// The attach outlives the context of the start.
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				n.cfg.Ctx = ctx
				ti, _ := n.build(t)
				cancel()
				tb, err := n.cfg.BarrierReg.GetTenant("carried")
				if err != nil {
					t.Fatalf("GetTenant: %v", err)
				}
				if !tb.IsSealed() || attached(ti) {
					t.Fatalf("after the start: sealed=%v, attached=%v; want sealed and not attached", tb.IsSealed(), attached(ti))
				}
				n.recoverTenant(t)
				// A dedicated raft shard is attached once it elected its leader,
				// which takes seconds on a loaded host.
				require.Eventually(t, func() bool { return attached(ti) }, time.Minute, 10*time.Millisecond,
					"the tenant is not attached after its recovery")
			})
		}
	}
}

// TestBuildTenantInfra_RecoveryDomainUnusableFailsReattach: an installed
// keyring whose recovery record is missing or unreadable fails the tenant's
// re-attach with the record's own error, as no quorum would ever open it.
func TestBuildTenantInfra_RecoveryDomainUnusableFailsReattach(t *testing.T) {
	const recoveryRecord = "tenant/carried/root-key.recovery.wrapped"
	for _, isolation := range []tenant.IsolationType{tenant.IsolationVolume, tenant.IsolationRaft} {
		for name, tc := range map[string]struct {
			edit func(store seal.StorageBackend) error
			want error
		}{
			"missing": {
				edit: func(store seal.StorageBackend) error { return store.Delete(context.Background(), recoveryRecord) },
				want: seal.ErrHolderRosterMissing,
			},
			"unreadable": {
				edit: func(store seal.StorageBackend) error {
					return store.Put(context.Background(), recoveryRecord, []byte("}{"))
				},
				want: seal.ErrWrappedRootKeyCorrupt,
			},
		} {
			t.Run(fmt.Sprintf("%s/%s", isolation, name), func(t *testing.T) {
				n := newCarriedKeyringNode(t, isolation)
				n.installBeforeStart(t, func(store seal.StorageBackend) error {
					if _, err := store.Get(context.Background(), recoveryRecord); err != nil {
						return err
					}
					return tc.edit(store)
				})
				ti, err := BuildTenantInfra(n.cfg)
				if err == nil {
					_ = ti.Hosts.CloseAll()
				}
				var volumeErr *VolumeReattachError
				var raftErr *RaftReattachError
				typed := errors.As(err, &volumeErr) && volumeErr.TenantID == "carried"
				if isolation == tenant.IsolationRaft {
					typed = errors.As(err, &raftErr) && raftErr.TenantID == "carried"
				}
				if !typed || !errors.Is(err, tc.want) {
					t.Fatalf("BuildTenantInfra = %v, want the tenant's re-attach error with %v", err, tc.want)
				}
			})
		}
	}
}

// TestBuildTenantInfra_RecoveryAfterCloseAttachesNothing: a quorum that opens
// the tenant after the node closed its registries starts nothing on them.
func TestBuildTenantInfra_RecoveryAfterCloseAttachesNothing(t *testing.T) {
	for _, isolation := range []tenant.IsolationType{tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(isolation), func(t *testing.T) {
			n := newCarriedKeyringNode(t, isolation)
			ti, closeAll := n.build(t)
			closeAll()
			n.recoverTenant(t)
			// An attach the quorum started has ended, and shows, once
			// nothing runs.
			ti.Hosts.recovering.running.Wait()
			if ti.Raft != nil {
				ti.Raft.recovering.running.Wait()
			}
			if attached(ti) {
				t.Fatal("the recovery quorum attached the tenant after CloseAll")
			}
		})
	}
}

// TestRecoveryAttach_AwaitAndStop: a barrier already open attaches at once, a
// stop cancels an attach that runs and waits for it, and a stopped one starts
// nothing more.
func TestRecoveryAttach_AwaitAndStop(t *testing.T) {
	_, reg, _ := newFreshRegistryFixture(t, &quota.Entitlements{})
	tb, err := reg.RegisterTenantDefault("open")
	if err != nil {
		t.Fatalf("RegisterTenant: %v", err)
	}
	if err := tb.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	var a recoveryAttach
	started := make(chan struct{})
	ended := false
	a.await(context.Background(), tb, func(ctx context.Context) {
		close(started)
		<-ctx.Done()
		ended = true
	})
	<-started
	a.stop()
	if !ended {
		t.Fatal("stop returned before the running attach did")
	}
	a.await(context.Background(), tb, func(context.Context) { t.Error("attach ran after stop") })
	a.stop()
}

// TestAwaitsRecovery_OrdinaryRecord: a record that holds the strategy's wrap of
// the root key does not wait for a recovery quorum.
func TestAwaitsRecovery_OrdinaryRecord(t *testing.T) {
	ctx := context.Background()
	_, cfg := restartedAutoUnsealVolumeTenant(t, "vordinary")
	if err := cfg.BarrierReg.RestoreVolumeTenants(ctx); err != nil {
		t.Fatalf("RestoreVolumeTenants: %v", err)
	}
	tb, err := cfg.BarrierReg.GetTenant("vordinary")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if awaits, err := awaitsRecovery(ctx, tb); awaits || err != nil {
		t.Errorf("awaitsRecovery = %v, %v for a record holding the strategy's wrap; want false", awaits, err)
	}
}
