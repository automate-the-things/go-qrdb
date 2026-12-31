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

package protection

import (
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// raftShardSource lists the Raft shards that hold a tenant's own store, its
// home group and its databases, and run on this node. A shard that does not
// run has no route in the log, so it must not be listed.
type raftShardSource interface {
	TenantShards(tenantID string) []uint64
}

// raftLog reports the Raft log that tenantID's store is written to. It is
// encrypted only when every shard of the store writes through a barrier that
// has a key: its dedicated WAL's, else the node barrier.
//
// It is nil, not stated, on a node that runs no Raft log, and for a tenant
// with a store of its own (tenant.IAMBehindTenantBarrier) none of whose shards
// runs here: which log they write to is then not known.
//
// The answer describes the moment of the call: a shard can start, stop or take
// a dedicated log afterwards.
func (r *Reporter) raftLog(tenantID string, isolation tenant.IsolationType) *RaftLogProtection {
	if r.RaftLog == nil {
		return nil
	}
	if !tenant.IAMBehindTenantBarrier(isolation) {
		// The store is in the system shard, whose route is the shared WAL:
		// only RaftBackendFactory.openAndRegisterDedicatedWAL (pkg/server)
		// registers a dedicated one, for a shard of a tenant's own store, and
		// those shard IDs are issued from shard.UserMin up, above the system
		// shard's.
		return &RaftLogProtection{Encrypted: keyed(r.sharedStrategy())}
	}
	if r.RaftShards == nil {
		return nil
	}
	shards := r.RaftShards.TenantShards(tenantID)
	if len(shards) == 0 {
		return nil
	}
	for _, shardID := range shards {
		if !keyed(r.routeStrategy(shardID)) {
			return &RaftLogProtection{}
		}
	}
	return &RaftLogProtection{Encrypted: true}
}

// routeStrategy returns the sealing strategy of the barrier shardID's log
// records are written through; empty when that barrier has no key.
func (r *Reporter) routeStrategy(shardID uint64) seal.StrategyID {
	if mux := r.RaftLog.Multiplex; mux != nil {
		if dedicated := mux.BarrierForShard(shardID); dedicated != nil {
			if sealed := dedicated.SealedRootKeyData(); sealed != nil {
				return sealed.Strategy
			}
			return ""
		}
	}
	return r.sharedStrategy()
}

// sharedStrategy returns the sealing strategy of the barrier the shared WAL is
// written through; empty when it is written without one, or that barrier has
// no key.
func (r *Reporter) sharedStrategy() seal.StrategyID {
	if r.RaftLog.Format != database.WALFormatBarrier {
		return ""
	}
	return r.NodeBarrier.Status().Strategy
}

// keyed reports whether a barrier under strategy encrypts what is written
// through it: it is initialized, and not with the strategy that has no key.
func keyed(strategy seal.StrategyID) bool {
	return strategy != "" && strategy != seal.StrategyNone
}
