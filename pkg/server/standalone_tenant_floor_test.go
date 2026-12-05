package server

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

type prefixCompactor interface {
	CompactPrefix(ctx context.Context, prefix string, revision int64) error
}

// leasedOver opens an engine with a lessor over stg, as the node does.
func leasedOver(t *testing.T, stg storage.Storage) (service.MVCCKVServicer, service.LeaseServicer, *lease.Lessor) {
	t.Helper()
	lr := lease.NewLessor()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lr))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	return service.NewMVCCKVService(host, 1), service.NewLeaseService(host, 1), lr
}

// writeAndCompact puts three revisions of key and compacts prefix at the
// second; it returns the revisions.
func writeAndCompact(ctx context.Context, t *testing.T, kv service.MVCCKVServicer, prefix, key string) []int64 {
	t.Helper()
	var revs []int64
	for _, v := range []string{"v1", "v2", "v3"} {
		got, err := kv.PutWithLease(ctx, key, []byte(v), 0)
		if err != nil {
			t.Fatalf("Put %s: %v", v, err)
		}
		revs = append(revs, got.ModRevision)
	}
	c, ok := kv.(prefixCompactor)
	if !ok {
		t.Fatal("the MVCC service does not compact a prefix")
	}
	if err := c.CompactPrefix(ctx, prefix, revs[1]); err != nil {
		t.Fatalf("CompactPrefix: %v", err)
	}
	return revs
}

// checkFloorRestored: the target refuses a read below the source's floor
// and serves the pinned value above it.
func checkFloorRestored(ctx context.Context, t *testing.T, kv service.MVCCKVServicer, key string, revs []int64) {
	t.Helper()
	if _, err := kv.GetAtRevision(ctx, key, revs[0]); !compacted(err) {
		t.Fatalf("the target's read below the restored floor at %d = %v, want a compacted-revision error", revs[0], err)
	}
	got, err := kv.GetAtRevision(ctx, key, revs[2])
	if err != nil || string(got.Value) != "v3" {
		t.Fatalf("read at the pinned revision %d = %v, %v; want v3", revs[2], got, err)
	}
}

// TestStandaloneBackup_TenantUnitFloorsHoldDuringExport: a barrier tenant's
// unit and a volume tenant's unit export the compaction floor over their
// prefixes with the pinned snapshot, and a later compaction of the source
// changes nothing in it; the restore takes the floor up on the target, so
// no read below it answers there.
func TestStandaloneBackup_TenantUnitFloorsHoldDuringExport(t *testing.T) {
	ctx := context.Background()

	t.Run("barrier", func(t *testing.T) {
		src, srcStore, srcReg := barrierTenantNode(t)
		if _, err := srcReg.RegisterBarrierTenant(ctx, "acme", true); err != nil {
			t.Fatalf("RegisterBarrierTenant: %v", err)
		}
		if err := srcReg.InitializeTenant(ctx, "acme", seal.Credentials{}); err != nil {
			t.Fatalf("InitializeTenant: %v", err)
		}
		ns := tenant.ComposeNamespace("acme", "sales")
		key := ns + "k"
		kv, _, _ := leasedOver(t, srcStore)
		revs := writeAndCompact(ctx, t, kv, ns, key)

		unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme"}
		capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		if err := kv.(prefixCompactor).CompactPrefix(ctx, ns, revs[2]); err != nil {
			t.Fatalf("CompactPrefix after the pin: %v", err)
		}

		dst, dstStore, _ := barrierTenantNode(t)
		if err := dst.Provider("").RestoreUnit(ctx, capture.Units[0].Unit, capture.Units[0].Data); err != nil {
			t.Fatalf("RestoreUnit: %v", err)
		}
		restored, _, _ := leasedOver(t, dstStore)
		checkFloorRestored(ctx, t, restored, key, revs)
	})

	t.Run("volume", func(t *testing.T) {
		reg := newVolumePooledRegistry(t)
		registerVolumeTenant(t, reg, "acme")
		hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
		t.Cleanup(func() { _ = hostReg.CloseAll() })
		src, err := hostReg.Services(ctx, "acme")
		if err != nil {
			t.Fatalf("Services acme: %v", err)
		}
		prefix := string(TenantDatabasePrefix("acme")("default")[0])
		key := prefix + "k"
		revs := writeAndCompact(ctx, t, src.MVCC, prefix, key)

		hooks := StandaloneTenantHooks(reg, hostReg)
		hooks.Databases = func(context.Context, string) ([]string, error) { return []string{"default"}, nil }
		noFence := service.BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
		provider := service.NewLocalUnitProvider(noFence,
			func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
				return TenantShardSources(ctx, hostReg, []string{"acme"}, create, hooks)
			}, "")
<<<<<<< 8e1bd909d4e6fe49caa98ddbc4a76e7baf65fcc9
<<<<<<< 2bef4eb6967db857ae6ee14744f35156181e5211
		// A database selection: the unit reads its records by prefix, so the
		// floor travels only if the selection carries it.
		unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}
=======
		unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme"}
>>>>>>> b3e3766a2c34dd6034bb0963d7a20aa853d45616
=======
		// A database selection: the unit reads its records by prefix, so the
		// floor travels only if the selection carries it.
		unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}
>>>>>>> c13a78021afa1d5c20ff5dabf3b43c0a2e62f5d1
		capture, err := provider.Capture(ctx, []service.BackupUnit{unit})
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		if err := src.MVCC.(prefixCompactor).CompactPrefix(ctx, prefix, revs[2]); err != nil {
			t.Fatalf("CompactPrefix after the pin: %v", err)
		}

		reg2 := newVolumePooledRegistry(t)
		hostReg2 := NewTenantHostRegistry(reg2, &lookupDataRootSource{registry: reg2}, volTestLogger())
		t.Cleanup(func() { _ = hostReg2.CloseAll() })
		hooks2 := StandaloneTenantHooks(reg2, hostReg2)
		hooks2.Databases = func(context.Context, string) ([]string, error) { return nil, nil }
		target := service.NewLocalUnitProvider(noFence,
			func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
				return TenantShardSources(ctx, hostReg2, nil, create, hooks2)
			}, "")
		if err := target.RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
			t.Fatalf("RestoreUnit: %v", err)
		}
		dst, err := hostReg2.Services(ctx, "acme")
		if err != nil {
			t.Fatalf("Services acme on the target: %v", err)
		}
		if _, err := getWhenReadable(ctx, t, dst.KV.Get, key); err != nil {
			t.Fatalf("restored key: %v", err)
		}
		checkFloorRestored(ctx, t, dst.MVCC, key, revs)
	})
}

// TestStandaloneBackup_BarrierTenantLessorGrantsAndRevokes: a barrier
// tenant's key bound to a lease travels with its tenant unit; the target's
// lessor holds the lease after the restore and revoking it deletes the key.
func TestStandaloneBackup_BarrierTenantLessorGrantsAndRevokes(t *testing.T) {
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	if _, err := srcReg.RegisterBarrierTenant(ctx, "acme", true); err != nil {
		t.Fatalf("RegisterBarrierTenant: %v", err)
	}
	if err := srcReg.InitializeTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	key := tenant.ComposeNamespace("acme", "sales") + "k"
	kv, leases, _ := leasedOver(t, srcStore)
	l, err := leases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := kv.PutWithLease(ctx, key, []byte("v"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme"}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dst, dstStore, _ := barrierTenantNode(t)
	if err := dst.Provider("").RestoreUnit(ctx, capture.Units[0].Unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	dstKV, dstLeases, lr := leasedOver(t, dstStore)
	bound := lr.LeaseOf([]byte(key))
	if bound == lease.NoLease {
		t.Fatal("the restored barrier tenant key is bound to no lease")
	}
	if _, err := lr.TimeToLive(bound); err != nil {
		t.Fatalf("the target's lessor does not hold the restored lease %d: %v", bound, err)
	}
	if err := dstLeases.Revoke(ctx, bound); err != nil {
		t.Fatalf("Revoke(%d): %v", bound, err)
	}
	if _, err := dstKV.GetRevision(ctx, key); err == nil {
		t.Fatal("revoking the restored lease left its key")
	}
}
