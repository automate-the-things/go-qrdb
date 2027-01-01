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
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// maxRouteReads bounds how often a report reads the routes of a tenant's
// shards again because a shard stopped meanwhile.
const maxRouteReads = 4

// raftShardSource lists the Raft shards that hold a tenant's own store, its
// home group and its databases, and run on this node's Raft host.
type raftShardSource interface {
	// TenantShards returns the running shards of tenantID, and a count that
	// has moved whenever a shard was taken off the list; removals of other
	// tenants' shards may move it too. Both are read under one lock.
	//
	// A shard is listed only while its route in the log stands: a dedicated
	// WAL is registered before its shard is listed, and the shard is taken off
	// the list, and the count moved, before that WAL is unregistered. Two calls
	// that return the same count therefore prove that every route read between
	// them, for a shard the first call listed, was a running shard's.
	TenantShards(tenantID string) (shards []uint64, removals uint64)
}

// raftLog reports the Raft log that tenantID's store is written to. It is
// encrypted only when every shard of the store writes through a barrier that
// has a key: its dedicated WAL's, else the node barrier.
//
// It is nil, not stated, on a node that runs no Raft log, and for a tenant
// with a store of its own (tenant.IAMBehindTenantBarrier) none of whose shards
// runs here, or whose shards kept stopping while their routes were read: which
// log they write to is then not known.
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
	routes, known := r.shardRoutes(tenantID)
	if !known || len(routes) == 0 {
		return nil
	}
	return &RaftLogProtection{Encrypted: !slices.ContainsFunc(routes, unkeyed)}
}

// shardRoutes returns the sealing strategy of the barrier each of tenantID's
// running shards writes its log through. A shard that stops loses its
// dedicated route, and a lookup then answers the shared one, so the routes are
// read again when a shard was taken off the list meanwhile. It reports false
// when that happened on every one of maxRouteReads reads.
func (r *Reporter) shardRoutes(tenantID string) ([]seal.StrategyID, bool) {
	shards, removals := r.RaftShards.TenantShards(tenantID)
	for range maxRouteReads {
		routes := make([]seal.StrategyID, 0, len(shards))
		for _, shardID := range shards {
			routes = append(routes, r.routeStrategy(shardID))
		}
		listed, now := r.RaftShards.TenantShards(tenantID)
		if now == removals {
			return routes, true
		}
		shards, removals = listed, now
	}
	return nil, false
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

// unkeyed is the opposite of keyed.
func unkeyed(strategy seal.StrategyID) bool { return !keyed(strategy) }
