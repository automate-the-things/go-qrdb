package server

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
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
		createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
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
		hooks.Records = mapRecords{"acme": []byte(`{"id":"acme","barrier_auto_unseal":true}`)}
		noFence := service.BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
		provider := service.NewLocalUnitProvider(noFence,
			func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
				return TenantShardSources(ctx, hostReg, []string{"acme"}, create, hooks)
			}, "")
		// A database selection: the unit reads its records by prefix, so the
		// floor travels only if the selection carries it.
		unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}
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
		hooks2.Records = mapRecords{}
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
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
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

// raftTenantStoreShard is the shard a raft test's shared store and
// dedicated tenant database run as.
const raftTenantStoreShard = uint64(1000)

// raftWriteAndCompact writes v1, v2, v3 to key through any replica and
// compacts prefix at the second revision, as writeAndCompact does on a
// standalone node.
func raftWriteAndCompact(ctx context.Context, t *testing.T, svcs []*DatabaseServices, prefix, key string) []int64 {
	t.Helper()
	var revs []int64
	for _, v := range []string{"v1", "v2", "v3"} {
		onAnyReplica(t, "Put "+v, svcs, func(s *DatabaseServices) error {
			got, err := s.MVCC.PutWithLease(ctx, key, []byte(v), 0)
			if err == nil {
				revs = append(revs, got.ModRevision)
			}
			return err
		})
	}
	raftCompact(ctx, t, svcs, prefix, revs[1])
	return revs
}

// raftCompact compacts prefix at rev through any replica.
func raftCompact(ctx context.Context, t *testing.T, svcs []*DatabaseServices, prefix string, rev int64) {
	t.Helper()
	onAnyReplica(t, fmt.Sprintf("CompactPrefix at %d", rev), svcs, func(s *DatabaseServices) error {
		c, ok := s.MVCC.(prefixCompactor)
		if !ok {
			t.Fatal("the MVCC service does not compact a prefix")
		}
		return c.CompactPrefix(ctx, prefix, rev)
	})
}

// raftCheckFloorRestored checks on every replica of the restored group that
// the floor the backup pinned holds: a read below it is refused as
// compacted, and the revisions at and above it read as written, so the
// compaction made after the pin did not reach the backup.
func raftCheckFloorRestored(ctx context.Context, t *testing.T, svcs []*DatabaseServices, key string, revs []int64) {
	t.Helper()
	for i, s := range svcs {
		one := []*DatabaseServices{s}
		// A floor discards history at and below it: the floor pinned at
		// export is revs[1], so revs[0] and revs[1] are gone...
		for _, rev := range revs[:2] {
			onAnyReplica(t, fmt.Sprintf("replica %d: read at or below the restored floor at %d", i+1, rev), one, func(s *DatabaseServices) error {
				if _, err := s.MVCC.GetAtRevision(ctx, key, rev); !compacted(err) {
					return fmt.Errorf("= %v, want a compacted-revision error", err)
				}
				return nil
			})
		}
		// ...and revs[2], compacted on the source only after the export,
		// is still readable on the target.
		onAnyReplica(t, fmt.Sprintf("replica %d: read at %d", i+1, revs[2]), one, func(s *DatabaseServices) error {
			got, err := s.MVCC.GetAtRevision(ctx, key, revs[2])
			if err != nil {
				return err
			}
			if string(got.Value) != "v3" {
				return fmt.Errorf("= %q, want %q", got.Value, "v3")
			}
			return nil
		})
	}
}

// TestRaftBackup_TenantUnitFloorsHoldDuringExport is the raft variant of
// TestStandaloneBackup_TenantUnitFloorsHoldDuringExport (ruling 1350). A
// raft backup is a shard snapshot, restored offline onto the replicas the
// snapshot's membership names; a barrier tenant's records live in the
// node's shared state machine and a volume tenant's database in its own
// shard on the raft tenant host (RaftBackendFactory). On three replicas,
// the compaction floor the export pinned is the floor the restored group
// holds on every replica, and a compaction after the pin does not reach
// the backup.
func TestRaftBackup_TenantUnitFloorsHoldDuringExport(t *testing.T) {
	ctx := context.Background()

	t.Run("barrier", func(t *testing.T) {
		trio := newRaftTrio(t)
		srcHosts := trio.start(t)
		src := startRaftSharedStore(t, trio, srcHosts, raftTenantStoreShard)
		ns := tenant.ComposeNamespace("acme", "sales")
		key := ns + "k"
		revs := raftWriteAndCompact(ctx, t, src.svcs, ns, key)

		data := snapshotShard(t, srcHosts, src.shardID)
		raftCompact(ctx, t, src.svcs, ns, revs[2])
		srcHosts.close()

		dstHosts := trio.start(t)
		dst := startRaftSharedStore(t, trio, dstHosts, raftTenantStoreShard)
		dst.restore(t, data)
		raftCheckFloorRestored(ctx, t, dst.svcs, key, revs)
	})

	t.Run("volume", func(t *testing.T) {
		trio := newRaftTrio(t)
		srcHosts := trio.start(t)
		src := foundRaftVolumeTenant(t, trio, srcHosts, "acme", "sales", raftTenantStoreShard)
		// A volume tenant's dedicated group holds exactly one database,
		// so that database's keyspace is the empty prefix.
		const prefix = ""
		key := "orders/k"
		revs := raftWriteAndCompact(ctx, t, src.svcs, prefix, key)

		data := snapshotShard(t, srcHosts, src.shardID)
		raftCompact(ctx, t, src.svcs, prefix, revs[2])
		srcHosts.close()

		dstHosts := trio.start(t)
		dst := foundRaftVolumeTenant(t, trio, dstHosts, "acme", "sales", raftTenantStoreShard)
		dst.restore(t, data)
		raftCheckFloorRestored(ctx, t, dst.svcs, key, revs)
	})
}

// TestRaftBackup_BarrierTenantLessorGrantsAndRevokes is the raft variant
// of TestStandaloneBackup_BarrierTenantLessorGrantsAndRevokes (ruling
// 1350): a barrier tenant's leased key, backed up from a three-replica
// shared state machine and restored onto a fresh trio, is bound to its
// lease in every replica's lessor, and revoking that lease deletes the key.
func TestRaftBackup_BarrierTenantLessorGrantsAndRevokes(t *testing.T) {
	ctx := context.Background()
	trio := newRaftTrio(t)
	srcHosts := trio.start(t)
	src := startRaftSharedStore(t, trio, srcHosts, raftTenantStoreShard)
	key := tenant.ComposeNamespace("acme", "sales") + "k"
	var leaseID int64
	onAnyReplica(t, "Grant", src.svcs, func(s *DatabaseServices) error {
		l, err := s.Lease.Grant(ctx, 600)
		if err == nil {
			leaseID = l.ID
		}
		return err
	})
	onAnyReplica(t, "PutWithLease", src.svcs, func(s *DatabaseServices) error {
		_, err := s.MVCC.PutWithLease(ctx, key, []byte("v"), leaseID)
		return err
	})
	data := snapshotShard(t, srcHosts, src.shardID)
	srcHosts.close()

	dstHosts := trio.start(t)
	dst := startRaftSharedStore(t, trio, dstHosts, raftTenantStoreShard)
	dst.restore(t, data)

	// Every replica recovers its lessor from the snapshot: whichever holds
	// the lease primary next must expire the key.
	for i, s := range dst.svcs {
		onAnyReplica(t, fmt.Sprintf("replica %d: restored key readable", i+1), []*DatabaseServices{s}, func(s *DatabaseServices) error {
			_, err := s.MVCC.GetRevision(ctx, key)
			return err
		})
		if bound := dst.lessors[i].LeaseOf([]byte(key)); bound != leaseID {
			t.Fatalf("replica %d: the restored barrier tenant key is bound to lease %d, want %d", i+1, bound, leaseID)
		}
		if _, err := dst.lessors[i].TimeToLive(leaseID); err != nil {
			t.Fatalf("replica %d: the lessor does not hold the restored lease %d: %v", i+1, leaseID, err)
		}
	}
	if leaseID == lease.NoLease {
		t.Fatal("the source granted no lease")
	}
	onAnyReplica(t, fmt.Sprintf("Revoke(%d)", leaseID), dst.svcs, func(s *DatabaseServices) error {
		return s.Lease.Revoke(ctx, leaseID)
	})
	for i, s := range dst.svcs {
		onAnyReplica(t, fmt.Sprintf("replica %d: revoked lease's key gone", i+1), []*DatabaseServices{s}, func(s *DatabaseServices) error {
			_, err := s.MVCC.GetRevision(ctx, key)
			var nf *service.KeyNotFoundError
			if errors.As(err, &nf) {
				return nil
			}
			return fmt.Errorf("GetRevision after the revoke = %v, want key not found", err)
		})
	}
}
