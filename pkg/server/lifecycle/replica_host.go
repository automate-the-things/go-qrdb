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

package lifecycle

import (
	"context"
	"errors"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// replicaHost adapts *quicraft.Host to the service.RaftHost interface.
// Each membership change is a single blocking call that returns only an error,
// shielding DatabaseService from the quicraft import and from RequestState
// lifecycle management.
type replicaHost struct {
	host *quicraft.Host
	gate *featuregate.Gate
}

var _ service.ReplicaAdmitter = (*replicaHost)(nil)

// AdmitReplica refuses to add a replica of shardID on raftAddr when the node
// does not advertise every feature the group uses (see
// featuregate.Gate.AdmitReplica). DatabaseService and RebalanceService ask it
// before they persist a placement change; AddObserver asks again before the
// config change, so no caller can add around it.
func (a *replicaHost) AdmitReplica(shardID uint64, raftAddr string) error {
	if a.gate == nil {
		return nil
	}
	return a.gate.AdmitReplica(shardID, raftAddr)
}

// AddObserver adds replicaID to shardID as a NON-VOTING observer and blocks
// until the config change commits or ctx is cancelled, so an add never changes
// the group's voting quorum. It is used by the scale-up and move paths of
// DatabaseService and RebalanceService. The group's leader promotes the
// observer to a voter once it has caught up (server.TenantShardReconciler).
//
// That leader also adds every replica the placement lists, and the placement
// lists this one before AddObserver is called. A replica the leader added
// first is a member at raftAddr already, which is what the caller asked for,
// so it is reported as added. A group takes one membership change at a time,
// so an add that meets one of the leader's is refused and made again, a few
// times within ctx.
func (a *replicaHost) AddObserver(ctx context.Context, shardID, replicaID uint64, raftAddr string) error {
	if err := a.AdmitReplica(shardID, raftAddr); err != nil {
		return err
	}
	identity, err := service.ResolveMemberIdentity(ctx, a.host, shardID, replicaID, raftAddr, "")
	if err != nil {
		return err
	}
	for attempt := 1; ; attempt++ {
		err = a.host.SyncRequestAddObserverWithIdentity(ctx, shardID, replicaID, raftAddr, identity, 0)
		if errors.Is(err, quicraft.ErrNodeAlreadyExists) {
			if a.isMemberAt(ctx, shardID, replicaID, raftAddr) {
				return nil
			}
			return err
		}
		if err == nil || attempt == addObserverAttempts || errors.Is(err, quicraft.ErrNodeRemoved) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(addObserverRetryInterval):
		}
	}
}

// An add refused because the group's leader has a membership change of its own
// in flight is made addObserverAttempts times in all, this far apart.
const (
	addObserverAttempts      = 5
	addObserverRetryInterval = 100 * time.Millisecond
)

// isMemberAt reports whether shardID's committed membership, read
// linearizably, holds replicaID at raftAddr as an observer or a voter.
func (a *replicaHost) isMemberAt(ctx context.Context, shardID, replicaID uint64, raftAddr string) bool {
	m, err := a.host.SyncGetShardMembership(ctx, shardID)
	if err != nil || m == nil {
		return false
	}
	return m.Observers[replicaID] == raftAddr || m.Nodes[replicaID] == raftAddr
}

// RemoveFollowerNode calls RequestRemoveNode on the shared Raft host and
// blocks until the config change commits or ctx is cancelled. Used by
// DatabaseService.ScaleForTenant's scale-down path.
func (a *replicaHost) RemoveFollowerNode(ctx context.Context, shardID, replicaID uint64) error {
	rs, err := a.host.RequestRemoveNode(ctx, shardID, replicaID, 0)
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		rs.Release()
		return ctx.Err()
	case result := <-rs.ResultC():
		return result.Err
	}
}

// LeaderReplicaID returns the shard's current leader replica ID via the
// shared Raft host. Used by DatabaseService.ScaleForTenant's scale-down
// replica-selection policy so the current leader is removed last.
func (a *replicaHost) LeaderReplicaID(_ context.Context, shardID uint64) (uint64, bool, error) {
	return a.host.LeaderID(shardID)
}

// RequestLeaderTransfer calls RequestLeaderTransfer on the shared Raft host.
// Used by service.RemoveFollowerNode's caller (removeReplicaFromGroup, see
// database_service.go's transferLeadershipAwayFromRemoved) to move
// leadership away from a replica before evicting it, so the config change
// removing it is driven to full replication by a leader that survives the
// removal rather than the replica being removed.
func (a *replicaHost) RequestLeaderTransfer(ctx context.Context, shardID, targetReplicaID uint64) error {
	return a.host.RequestLeaderTransfer(ctx, shardID, targetReplicaID)
}
