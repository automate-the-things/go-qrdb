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

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// raftPromoter adapts the shared *quicraft.Host to the Promoter interface
// TenantShardReconciler uses to promote a caught-up (ReplicaStateObserverReady)
// non-voting observer to a full voting member. It wraps RequestAddNodeWithIdentity +
// rs.ResultC() into a single blocking call, mirroring
// cmd/qrdbd's raftFollowerAdder (the DatabaseService.RaftHost adapter) --
// PromoteObserver reuses the exact same RequestAddNodeWithIdentity config change
// AddFollowerNode issues for a founding member, because go-quicraft treats
// RequestAddNodeWithIdentity targeting an EXISTING observer's replica ID as an
// observer -> voter promotion rather than a fresh add (see go-quicraft
// host.go's requestConfigChange pre-registration comment).
type raftPromoter struct {
	host *quicraft.Host
	gate *featuregate.Gate
}

var _ service.ReplicaAdmitter = (*raftPromoter)(nil)

// newRaftPromoter creates a raftPromoter over the shared host, which must be
// non-nil, and the node's feature gate, nil when it has none.
func newRaftPromoter(host *quicraft.Host, gate *featuregate.Gate) *raftPromoter {
	return &raftPromoter{host: host, gate: gate}
}

// LeaderReplicaID returns shardID's current leader replica ID via the
// shared Raft host.
func (p *raftPromoter) LeaderReplicaID(_ context.Context, shardID uint64) (uint64, bool, error) {
	return p.host.LeaderID(shardID)
}

// PromoteObserver calls RequestAddNodeWithIdentity on the shared Raft host, targeting an
// existing observer's replicaID, and blocks until the config change commits
// or ctx is cancelled. Only the shard's current leader can successfully
// issue this call; TenantShardReconciler.maybePromoteReadyObservers confirms
// local leadership via LeaderReplicaID before calling it.
//
// The observer is already in the shard's committed membership, so its
// committed identity is carried into the promotion.
func (p *raftPromoter) PromoteObserver(ctx context.Context, shardID, replicaID uint64, raftAddr string) error {
	identity, err := service.ResolveMemberIdentity(ctx, p.host, shardID, replicaID, raftAddr, "")
	if err != nil {
		return err
	}
	rs, err := p.host.RequestAddNodeWithIdentity(ctx, shardID, replicaID, raftAddr, identity, 0)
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

// AdmitReplica asks the node's feature gate, which holds the join gate
// (joinattest.Gate), whether a replica of shardID may run on the node at
// raftAddr. A promoter without a gate admits it.
func (p *raftPromoter) AdmitReplica(shardID uint64, raftAddr string) error {
	if p.gate == nil {
		return nil
	}
	return p.gate.AdmitReplica(shardID, raftAddr)
}
