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
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
)

const (
	// convergeInterval is how often a node looks at the groups it leads.
	convergeInterval = 10 * time.Second

	// convergeStepTimeout bounds one step of one group, so a group that
	// cannot commit does not hold the others.
	convergeStepTimeout = 30 * time.Second
)

// errConvergeQuorum holds a removal that would leave the group without a
// majority of voters its leader hears from, or with fewer than its replication
// factor.
var errConvergeQuorum = errors.New("placement: removing the replica would leave too few live voters")

// PlacementConverger moves the replicas of a tenant's groups off the nodes its
// placement policy, or the NodeAdmission, no longer admits. Every node runs
// one, and it acts only on the groups the node leads.
//
// It changes one member at a time: it adds one admitted node as an observer,
// waits until the placement reconciler has made it a voter, removes one
// refused replica, and repeats. A replica with no replacement stays, so
// neither a policy the cluster cannot satisfy nor an attestation outage takes
// a group down.
//
// The replacement in progress is recorded in the placement and nowhere else:
// the added replica does not raise RF (replacingReplica). A pass does at most
// one step per group from what it reads, so a new leader goes on where the last
// one stopped.
type PlacementConverger struct {
	db         *DatabaseService
	host       AdminHost
	selfNodeID string
	logger     *slog.Logger
}

// NewPlacementConverger returns the converger of the node at selfNodeID over
// the groups db places, whose membership and followers host reports.
func NewPlacementConverger(db *DatabaseService, host AdminHost, selfNodeID string) *PlacementConverger {
	return &PlacementConverger{db: db, host: host, selfNodeID: selfNodeID, logger: db.logger}
}

// Run converges the groups this node leads until ctx is done. It returns at
// once on a node that places no dedicated group.
func (c *PlacementConverger) Run(ctx context.Context) {
	if c.host == nil || c.db.raftHost == nil || c.db.placementStore == nil || c.db.placementScheduler == nil {
		return
	}
	ticker := time.NewTicker(convergeInterval)
	defer ticker.Stop()
	for {
		c.convergeOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// convergeOnce takes at most one step for every group this node leads. A
// group whose step fails is tried again at the next pass.
func (c *PlacementConverger) convergeOnce(ctx context.Context) {
	placements, err := c.db.placementStore.List(ctx)
	if err != nil {
		c.logger.Warn("placement converger: placements not read", slog.Any("error", err))
		return
	}
	for _, p := range placements {
		if ctx.Err() != nil {
			return
		}
		stepCtx, cancel := context.WithTimeout(ctx, convergeStepTimeout)
		err := c.step(stepCtx, p)
		cancel()
		if err != nil {
			c.logger.Warn("placement converger: group keeps its replicas for now",
				slog.String("tenant", p.TenantID),
				slog.String("database", p.Database),
				slog.Uint64("shard_id", p.ShardID),
				slog.Any("error", err))
		}
	}
}

// step takes p's group one member change closer to a replica set the tenant's
// policy admits, when this node leads the group and there is one to make.
func (c *PlacementConverger) step(ctx context.Context, p *placement.Placement) error {
	store := c.db.placementStore
	self, member := p.ReplicaForNode(c.selfNodeID)
	if !member || p.Dropping {
		return nil
	}
	if !replacingReplica(p) && !store.AdmissionAnswersJoins() {
		confined, err := store.HasAdmissionRecord(ctx, p.TenantID)
		if err != nil || !confined {
			return err
		}
	}
	// Only the known leader acts: resolveGroupLeader's "assume local" for an
	// unknown leader would let two nodes change one group.
	leaderID, known, err := c.db.raftHost.LeaderReplicaID(ctx, p.ShardID)
	if err != nil || !known || leaderID != self.ReplicaID {
		return nil
	}
	refused, err := c.refusals(ctx, p)
	if err != nil {
		return err
	}
	if len(refused) == 0 && !replacingReplica(p) {
		return nil
	}
	// A tenant mid volume pool move keeps its replica set, as it does for a
	// scale and a rebalance.
	if err := c.db.checkMoveFence(ctx, p.TenantID); err != nil {
		return err
	}
	members, err := c.host.SyncGetShardMembership(ctx, p.ShardID)
	if err != nil {
		return err
	}
	if replacingReplica(p) {
		return c.finishReplacement(ctx, p, members, self, refused)
	}
	enough, err := c.homeHasEnough(ctx, p, refused)
	if err != nil {
		return err
	}
	if enough {
		return c.remove(ctx, p, members, self, refusedReplica(p, self, refused))
	}
	return c.startReplacement(ctx, p, members, refused)
}

// refusals returns why each replica of p may not be where it is, by replica
// ID. A policy that cannot be read or verified says nothing about any of them,
// so it is an error and the group waits.
func (c *PlacementConverger) refusals(ctx context.Context, p *placement.Placement) (map[uint64]error, error) {
	refused := make(map[uint64]error)
	for _, r := range p.Replicas {
		err := c.db.placementStore.AdmitReplica(ctx, p.TenantID, r.RaftAddr)
		if err == nil {
			continue
		}
		var why *placementpolicy.NodeRefusedError
		if !errors.As(err, &why) || why.Reason == placementpolicy.ReasonPolicyUnreadable || why.Reason == placementpolicy.ReasonPolicyUnverified {
			return nil, err
		}
		refused[r.ReplicaID] = err
	}
	return refused, nil
}

// startReplacement adds one admitted node to p's group as an observer. The
// placement keeps its RF: that is what marks the replica as a replacement. An
// admitted observer a scale-up placed comes first, so the group has one member
// change in flight at a time.
func (c *PlacementConverger) startReplacement(ctx context.Context, p *placement.Placement, members *quicraft.Membership, refused map[uint64]error) error {
	if r, ok := pendingReplica(p, refused); ok {
		return c.resume(ctx, p, members, r)
	}
	added, err := c.pickReplacement(ctx, p, members)
	if err != nil {
		return err
	}
	next := clonePlacementWithReplica(p, added)
	next.RF = p.RF
	_, keyErr, _, err := placeObserver(ctx, c.db.raftHost, c.db.placementStore, c.db.keyDistributor,
		c.db.barrierLookup, p, next, added, c.selfNodeID, c.db.joinAttestation)
	c.logKeyDelivery(p, added, keyErr)
	return err
}

// pickReplacement returns the replica to add to p's group: on the node the
// scheduler picks among those the group can still take, under a replica ID the
// group has not used. Raft never readmits a removed replica ID, nor the host
// of a removed replica, so a node the group once left is no replacement even
// when the policy admits it again.
func (c *PlacementConverger) pickReplacement(ctx context.Context, p *placement.Placement, members *quicraft.Membership) (placement.Replica, error) {
	var skipped error
	for tried := p; ; {
		plan, err := c.db.placementScheduler.PlaceAdditional(ctx, tried, 1)
		if err != nil {
			return placement.Replica{}, errors.Join(c.db.placementRefusal(ctx, p.TenantID, err), skipped)
		}
		r := plan.Replicas[len(plan.Replicas)-1]
		barred, err := c.barred(ctx, p.ShardID, members, r.RaftAddr)
		if err == nil && !barred {
			r.ReplicaID = nextReplicaID(p, members)
			return r, nil
		}
		// Planned again as if the group had a replica there.
		skipped = errors.Join(skipped, err)
		tried = plan
	}
}

// barred reports whether the node at raftAddr was removed from the group.
func (c *PlacementConverger) barred(ctx context.Context, shardID uint64, members *quicraft.Membership, raftAddr string) (bool, error) {
	identity, err := ResolveMemberIdentity(ctx, c.host, shardID, 0, raftAddr, "")
	if err != nil || identity == "" {
		return false, err
	}
	for _, removed := range members.RemovedIdentities {
		if removed == identity {
			return true, nil
		}
	}
	return false, nil
}

// finishReplacement takes the next step of the replacement p records: it
// removes a refused replica once the added one is a voter. A replacement no
// refused replica is left for -- the policy admits them all again -- is undone.
func (c *PlacementConverger) finishReplacement(ctx context.Context, p *placement.Placement, members *quicraft.Membership, self placement.Replica, refused map[uint64]error) error {
	if len(refused) == 0 {
		return c.remove(ctx, p, members, self, newestReplica(p, self))
	}
	// A refused observer has no vote to replace.
	for _, r := range p.Replicas {
		if refused[r.ReplicaID] != nil && r.State != placement.ReplicaStateActive {
			return c.remove(ctx, p, members, self, r)
		}
	}
	if r, ok := pendingReplica(p, refused); ok {
		return c.resume(ctx, p, members, r)
	}
	return c.remove(ctx, p, members, self, refusedReplica(p, self, refused))
}

// resume waits for r, an admitted observer, to become a voter. One that was
// placed but never reached the group, because its add failed or the leader
// that placed it is gone, is added again. One the group can never take is
// dropped from the placement, so the next pass picks another.
func (c *PlacementConverger) resume(ctx context.Context, p *placement.Placement, members *quicraft.Membership, r placement.Replica) error {
	if _, voter := members.Nodes[r.ReplicaID]; voter {
		return nil
	}
	if _, observer := members.Observers[r.ReplicaID]; observer {
		return nil
	}
	barred, err := c.barred(ctx, p.ShardID, members, r.RaftAddr)
	if err != nil {
		return err
	}
	if _, gone := members.Removed[r.ReplicaID]; gone || barred {
		_, err := c.db.placementStore.RemoveReplica(ctx, p, r.ReplicaID)
		return err
	}
	if gate := tenantJoinGate(c.db.placementStore, c.db.joinAttestation); gate != nil {
		return gate.Admit(ctx, p.ShardID, r.ReplicaID, r.RaftAddr, "", nil)
	}
	keyErr, err := admitPlacedObserver(ctx, c.db.raftHost, c.db.keyDistributor, c.db.barrierLookup, p, r, c.selfNodeID)
	c.logKeyDelivery(p, r, keyErr)
	return err
}

// remove takes victim out of the group and then out of the placement. When
// victim is this node, it hands the leadership over instead, and the new leader
// removes it.
func (c *PlacementConverger) remove(ctx context.Context, p *placement.Placement, members *quicraft.Membership, self, victim placement.Replica) error {
	_, voter := members.Nodes[victim.ReplicaID]
	_, observer := members.Observers[victim.ReplicaID]
	if !voter && !observer {
		// The group removed it already; the placement did not record it.
		_, err := c.db.placementStore.RemoveReplica(ctx, p, victim.ReplicaID)
		return err
	}
	if voter && !c.keepsQuorum(p, members, self, victim) {
		return errConvergeQuorum
	}
	if victim.ReplicaID == self.ReplicaID {
		return transferLeadershipAwayFromRemoved(ctx, c.db.raftHost, c.host, c.logger, p, p.ShardID, self.ReplicaID)
	}
	if _, _, err := removeReplicaFromGroup(ctx, c.db.raftHost, c.db.placementStore, p, victim.ReplicaID); err != nil {
		return err
	}
	c.logger.Info("placement converger: replica removed",
		slog.String("tenant", p.TenantID),
		slog.String("database", p.Database),
		slog.Uint64("replica_id", victim.ReplicaID),
		slog.String("node", victim.NodeID))
	return nil
}

// keepsQuorum reports whether the group without the voter victim still has a
// majority of voters this node, its leader, hears from. While a replacement is
// in progress the group also keeps RF voters: the replacement's vote is
// committed, not only recorded in the placement.
func (c *PlacementConverger) keepsQuorum(p *placement.Placement, members *quicraft.Membership, self, victim placement.Replica) bool {
	remaining := len(members.Nodes) - 1
	if replacingReplica(p) && remaining < p.RF {
		return false
	}
	active := map[uint64]bool{self.ReplicaID: true}
	info, _ := findShardInfo(c.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true}), p.ShardID)
	for _, r := range info.Replicas {
		if r.Active {
			active[r.ReplicaID] = true
		}
	}
	live := 0
	for id := range members.Nodes {
		if id != victim.ReplicaID && active[id] {
			live++
		}
	}
	return live > remaining/2
}

// homeHasEnough reports whether p is a home group whose admitted voters
// already make up its size, so a refused replica goes without a replacement:
// the home group spans the admitted nodes, and a narrower policy means a
// smaller group. Only a refusal the policy itself decides counts. One from a
// seam, which may have failed, or from a policy that could not be read never
// shrinks the group.
func (c *PlacementConverger) homeHasEnough(ctx context.Context, p *placement.Placement, refused map[uint64]error) (bool, error) {
	if p.Database != database.TenantHomeName {
		return false, nil
	}
	voters := 0
	for _, r := range p.Replicas {
		err := refused[r.ReplicaID]
		if err != nil && !refusedByPolicy(err) {
			return false, nil
		}
		if err == nil && r.State == placement.ReplicaStateActive {
			voters++
		}
	}
	want, err := c.db.homeReplicas(ctx, p.TenantID)
	return err == nil && voters >= want, err
}

// logKeyDelivery logs a failed best-effort key delivery to an added replica,
// whose own reconciler asks for the key again.
func (c *PlacementConverger) logKeyDelivery(p *placement.Placement, r placement.Replica, err error) {
	if err == nil {
		return
	}
	c.logger.Warn("placement converger: key delivery to the replacement failed, it will reconcile",
		slog.String("tenant", p.TenantID),
		slog.String("database", p.Database),
		slog.String("node", r.NodeID),
		slog.Any("error", err))
}

// refusedByPolicy reports whether err is the policy's own answer about a node
// whose identity, and attributes where it selects by them, are known.
func refusedByPolicy(err error) bool {
	var refused *placementpolicy.NodeRefusedError
	if !errors.As(err, &refused) {
		return false
	}
	switch refused.Reason {
	case placementpolicy.ReasonNotInSet, placementpolicy.ReasonSelectorMismatch, placementpolicy.ReasonSpreadKeyMissing:
		return true
	default:
		return false
	}
}

// replacingReplica reports whether a replica of p is being replaced: p then
// has the refused replica and its replacement, one more than its RF.
func replacingReplica(p *placement.Placement) bool {
	return p.RF > 0 && len(p.Replicas) > p.RF
}

// replacementConflict is the refusal of another replica change to p while a
// replica of it is being replaced. The caller retries once that is done.
func replacementConflict(p *placement.Placement, op string) error {
	return &placement.StoreError{TenantID: p.TenantID, Database: p.Database, Op: op, Err: &placement.ConflictError{}}
}

// nextReplicaID returns a replica ID neither p nor its group has used.
func nextReplicaID(p *placement.Placement, members *quicraft.Membership) uint64 {
	id := placement.MaxReplicaID(p)
	for used := range members.Nodes {
		id = max(id, used)
	}
	for used := range members.Observers {
		id = max(id, used)
	}
	for used := range members.Removed {
		id = max(id, used)
	}
	return id + 1
}

// pendingReplica returns a replica of p that is admitted and not a voter yet.
func pendingReplica(p *placement.Placement, refused map[uint64]error) (placement.Replica, bool) {
	for _, r := range p.Replicas {
		if refused[r.ReplicaID] == nil && r.State != placement.ReplicaStateActive {
			return r, true
		}
	}
	return placement.Replica{}, false
}

// refusedReplica returns the refused replica of p to remove next: self, the
// leader, only when it is the last one.
func refusedReplica(p *placement.Placement, self placement.Replica, refused map[uint64]error) placement.Replica {
	for _, r := range p.Replicas {
		if refused[r.ReplicaID] != nil && r.ReplicaID != self.ReplicaID {
			return r
		}
	}
	return self
}

// newestReplica returns the replica of p added last, other than self.
func newestReplica(p *placement.Placement, self placement.Replica) placement.Replica {
	var newest placement.Replica
	for _, r := range p.Replicas {
		if r.ReplicaID != self.ReplicaID && r.ReplicaID > newest.ReplicaID {
			newest = r
		}
	}
	return newest
}
