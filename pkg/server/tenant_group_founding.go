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
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// groupFounded reports whether p's group exists. An entry that carries no
// wanted number of voters lists the members its group was founded from.
func groupFounded(p *placement.Placement) bool {
	return p.Founded || p.WantedVoters == 0
}

// wantedVoters is the number of voters p's group is to have: every listed
// replica where the entry carries no number.
func wantedVoters(p *placement.Placement) int {
	if p.WantedVoters == 0 {
		return len(p.Replicas)
	}
	return p.WantedVoters
}

// foundingReplica returns the replica that took the founding of p's group,
// which is not founded yet, and false while none has: until then every replica
// of the entry is an observer.
func foundingReplica(p *placement.Placement) (uint64, bool) {
	if groupFounded(p) {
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
		if _, taken := foundingReplica(p); taken || groupFounded(p) {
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
			claimed.LeaderReplicaID = claimed.Replicas[i].ReplicaID
		}
	}
	swapped, err := s.store.CompareAndSwapPlacement(ctx, p, &claimed)
	if err != nil || !swapped {
		return nil, err
	}
	return &claimed, nil
}

// markFounded records that the group replicaID founded for (tenantID, db)
// serves. From then on no node starts it anew, and its leader adds the placed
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
		case p.ShardID == shardID && groupFounded(p):
			return nil
		case p.ShardID != shardID || !founding || founder != replicaID:
			return &placement.StoreError{TenantID: tenantID, Database: db, Op: "mark-founded", Err: &placement.ConflictError{}}
		}
		founded := *p
		founded.Founded = true
		swapped, err := s.store.CompareAndSwapPlacement(ctx, p, &founded)
		if err != nil {
			return err
		}
		if swapped {
			return nil
		}
	}
}
