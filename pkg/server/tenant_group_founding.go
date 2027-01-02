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
	"fmt"
	"slices"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// unansweredReplicaError refuses a database whose group is founded, on a node
// that holds no log of it and that no leader of the group has answered. The
// node cannot tell why: every replica with the log may be down, or none may
// have been started under the release that wrote the placement entry. It does
// not found the group a second time in either case. It wraps
// ErrTenantShardNoLeader.
type unansweredReplicaError struct {
	shardID, replicaID uint64
}

// Error implements error.
func (e *unansweredReplicaError) Error() string {
	return fmt.Sprintf("server: replica %d of shard %d has no log of the group on this node, and no leader of the group has answered it; "+
		"start a node that holds the group's log", e.replicaID, e.shardID)
}

// Unwrap returns ErrTenantShardNoLeader.
func (e *unansweredReplicaError) Unwrap() error { return ErrTenantShardNoLeader }

// unansweredRefusal returns the refusal of rs, and nil for a replica that may
// still be answered or has been. The replica stays started, so the refusal
// ends with the first message of a leader.
func (f *RaftBackendFactory) unansweredRefusal(rs *raftShard) error {
	if rs.unansweredFrom.IsZero() || time.Now().Before(rs.unansweredFrom) || !f.IsShardJoining(rs.shardID) {
		return nil
	}
	if _, known, err := f.host.LeaderID(rs.shardID); err == nil && known {
		return nil
	}
	return &RaftBackendError{TenantID: rs.tenantID, Database: rs.database, Op: "await-leader",
		Err: &unansweredReplicaError{shardID: rs.shardID, replicaID: rs.replicaID}}
}

// foundingReplica returns the replica that took the founding of p's group,
// which is not founded yet, and false while none has: until then every replica
// of the entry is an observer.
func foundingReplica(p *placement.Placement) (uint64, bool) {
	if p.Founded() {
		return 0, false
	}
	for _, r := range p.Replicas {
		if r.State == placement.ReplicaStateActive {
			return r.ReplicaID, true
		}
	}
	return 0, false
}

// founderOf returns p, whose group is not founded yet, with the founding taken:
// by this node when no node has it, and otherwise by the node that was first.
// honorFence refuses an entry a drop has marked, so a database being dropped is
// founded only for the drop itself.
func (s *placementRaftInfoSource) founderOf(ctx context.Context, p *placement.Placement, honorFence bool) (*placement.Placement, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for {
		if honorFence {
			if err := refusalFromPlacement(p.Database, p); err != nil {
				return nil, err
			}
		}
		if _, taken := foundingReplica(p); taken || p.Founded() {
			return p, nil
		}
		claimed, err := s.claimFounding(ctx, p)
		if claimed != nil || err != nil {
			return claimed, err
		}
		shardID := p.ShardID
		if p, err = s.store.Get(ctx, p.TenantID, p.Database); err != nil {
			return nil, err
		}
		if refusal, refused := p.RefusalForNode(s.localNodeID); refused {
			return nil, refusal
		}
		if p.ShardID != shardID {
			return nil, &placement.StoreError{TenantID: p.TenantID, Database: p.Database, Op: "claim-founding", Err: &placement.ConflictError{}}
		}
	}
}

// claimFounding takes the founding of p's group for the local node: it makes
// the node's replica the entry's only voter, in one compare-and-swap against
// p. It returns the entry as stored, or nil when the entry is no longer p, and
// the caller then reads it again: another node has the founding, or the entry
// was dropped or scaled.
//
// The claim is never handed on. Its node may have started the group before it
// went away, and a second founder would make a second group of the same shard.
func (s *placementRaftInfoSource) claimFounding(ctx context.Context, p *placement.Placement) (*placement.Placement, error) {
	claimed := *p
	claimed.Replicas = slices.Clone(p.Replicas)
	for i := range claimed.Replicas {
		if claimed.Replicas[i].NodeID == s.localNodeID {
			claimed.Replicas[i].State = placement.ReplicaStateActive
		}
	}
	swapped, err := s.store.CompareAndSwapPlacement(ctx, p, &claimed)
	if err != nil || !swapped {
		return nil, err
	}
	return &claimed, nil
}

// markFounded records that the group replicaID founded for (tenantID, db)
// serves, by naming the founder as the entry's first leader. From then on no
// node starts it anew, and its leader adds the placed
// observers. An entry of another shard, or one another replica is founding, is
// a conflict: the shard started here is not the entry's group.
func (s *placementRaftInfoSource) markFounded(ctx context.Context, tenantID, db string, shardID, replicaID uint64) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for {
		p, err := s.store.Get(ctx, tenantID, db)
		if err != nil {
			return err
		}
		founder, founding := foundingReplica(p)
		switch {
		case p.ShardID == shardID && p.Founded():
			return nil
		case p.ShardID != shardID || !founding || founder != replicaID:
			return &placement.StoreError{TenantID: tenantID, Database: db, Op: "mark-founded", Err: &placement.ConflictError{}}
		}
		founded := *p
		founded.LeaderReplicaID = replicaID
		swapped, err := s.store.CompareAndSwapPlacement(ctx, p, &founded)
		if err != nil {
			return err
		}
		if swapped {
			return nil
		}
	}
}
