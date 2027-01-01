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
	"sync"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// systemVotes counts, by replica number, the adds of a voter of the system
// shard whose outcome is not settled. A withdrawal of the system-node record
// holds mu while it reads the membership and writes the ledger, so an add
// either is seen by it or reads the ledger after it.
type systemVotes struct {
	mu       sync.Mutex
	underWay map[uint64]int
}

// beginSystemVote announces an add of a voter before its ledger check and
// returns what ends the announcement once the outcome is settled. Only the
// system shard is concerned.
func (s *AdminService) beginSystemVote(shardID, replicaID uint64) (settled func()) {
	if shardID != shard.ShardKV {
		return func() {}
	}
	v := &s.systemVotes
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.underWay == nil {
		v.underWay = make(map[uint64]int)
	}
	v.underWay[replicaID]++
	return func() {
		v.mu.Lock()
		defer v.mu.Unlock()
		if v.underWay[replicaID]--; v.underWay[replicaID] <= 0 {
			delete(v.underWay, replicaID)
		}
	}
}

// checkSystemVote refuses a vote in the system shard with *NotSystemNodeError
// unless the join ledger records the replica's node as a system node. Every
// proposal that ends in a vote there passes it, on the node that proposes. A
// node with no ledger bound vouches for nobody. Other shards have no such rule.
// A standalone node has no vote to give and refuses the add as its host does.
func (s *AdminService) checkSystemVote(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
	if shardID != shard.ShardKV {
		return nil
	}
	if err := refuseStandalone(s.host, "AddNode"); err != nil {
		return err
	}
	refusal := &NotSystemNodeError{ShardID: shardID, ReplicaID: replicaID}
	ledger := s.memberLedger.Load()
	if ledger == nil {
		return refusal
	}
	systemNode, err := ledger.IsSystemNode(ctx, replicaID, raftAddr, identity)
	if err != nil {
		return err
	}
	if !systemNode {
		return refusal
	}
	return nil
}

// membershipHolds reports whether m holds replicaID as a voter, observer or witness.
func membershipHolds(m *quicraft.Membership, replicaID uint64) bool {
	if m == nil {
		return false
	}
	for _, roster := range []map[uint64]string{m.Nodes, m.Observers, m.Witnesses} {
		if _, ok := roster[replicaID]; ok {
			return true
		}
	}
	return false
}
