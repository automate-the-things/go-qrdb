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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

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
		c, ok := s.MVCC.(service.PrefixCompactor)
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
