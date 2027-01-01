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

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// raftPromoter adapts the shared *quicraft.Host to the Promoter interface and
// the optional capabilities TenantShardReconciler uses as a group's leader: to
// read the group's members, to add a placed replica as a non-voting observer
// and to promote a caught-up one (ReplicaStateObserverReady) to a voter. Each
// change is a single blocking call. A promotion is a
// RequestAddNodeWithIdentity: go-quicraft treats one that targets an EXISTING
// observer's replica ID as an observer -> voter promotion rather than a fresh
// add (see go-quicraft host.go's requestConfigChange pre-registration comment).
type raftPromoter struct {
	host *quicraft.Host
	gate *featuregate.Gate
}

var _ groupMemberAdder = (*raftPromoter)(nil)

// newRaftPromoter creates a raftPromoter over the shared host. host must be
// non-nil. A nil gate checks no features before a replica is added.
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
// issue this call; TenantShardReconciler.leadGroup confirms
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

// members reads shardID's committed voters and observers linearizably.
func (p *raftPromoter) members(ctx context.Context, shardID uint64) (groupMembers, error) {
	m, err := p.host.SyncGetShardMembership(ctx, shardID)
	if err != nil || m == nil {
		return groupMembers{}, err
	}
	return groupMembers{voters: m.Nodes, observers: m.Observers}, nil
}

// addObserver adds a placed replica to shardID as a non-voting observer, so
// the add never changes the group's voting quorum. The replica's host is an
// existing cluster node, so the identity committed with it is the one the
// cluster already committed for that host.
//
// The gate's attestation, release and feature checks all apply, with one
// refusal set aside: a feature that is not activated, and that the node lacks
// while the group's present members all have it. A group is founded on one
// node, so while a cluster runs two releases a founder on the newer one has
// every feature of that release, and a replica the placement entry already
// lists on a node of the older release would wait until the upgrade ends. The
// group founded from its whole list would have had that replica from the start.
//
// Setting it aside is safe because activation, and not the group's membership,
// decides what the group's entries hold. A writer uses a feature only after
// its activation, and the activation completes only once every committed
// member of the system shard has acknowledged it. The gate gives this refusal
// for such a member alone (see unusedFeatureError in package featuregate), so
// an activation that starts between the check and the add waits for this node
// too, and the node acknowledges it only on a release that has the feature. An
// activated feature, and one decided activated whose round still runs, refuse
// the node here as everywhere else.
func (p *raftPromoter) addObserver(ctx context.Context, shardID, replicaID uint64, raftAddr string) error {
	if p.gate != nil {
		err := p.gate.AdmitReplica(shardID, raftAddr)
		var unused interface {
			error
			FeatureUnused() bool
		}
		if err != nil && (!errors.As(err, &unused) || !unused.FeatureUnused()) {
			return err
		}
	}
	identity, err := service.ResolveMemberIdentity(ctx, p.host, shardID, replicaID, raftAddr, "")
	if err != nil {
		return err
	}
	return p.host.SyncRequestAddObserverWithIdentity(ctx, shardID, replicaID, raftAddr, identity, 0)
}

// CommittedVoter reads shardID's committed membership linearizably and
// reports whether replicaID is a voter in it, with its committed Raft
// address and identity.
func (p *raftPromoter) CommittedVoter(ctx context.Context, shardID, replicaID uint64) (string, string, bool, error) {
	m, err := p.host.SyncGetShardMembership(ctx, shardID)
	if err != nil || m == nil {
		return "", "", false, err
	}
	addr, ok := m.Nodes[replicaID]
	if !ok {
		return "", "", false, nil
	}
	return addr, m.Identities[replicaID], true, nil
}
