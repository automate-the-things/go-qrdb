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

// raftShardSource knows where a tenant's own store runs on this node: in the
// shards of the node's shared Raft host, which hold its home group and its
// databases, and, for a tenant with a volume of its own, in a Raft host of the
// tenant's. Shard IDs are per host, so the two are asked separately.
type raftShardSource interface {
	// TenantShards returns the shards of tenantID that run on the shared
	// host, never the one on the tenant's own, and a count that
	// has moved whenever a shard was taken off the list; removals of other
	// tenants' shards may move it too. Both are read under one lock.
	//
	// A shard is listed only while its route in the log stands: a dedicated
	// WAL is registered before its shard is listed, and the shard is taken off
	// the list, and the count moved, before that WAL is unregistered. Two calls
	// that return the same count therefore prove that every route read between
	// them, for a shard the first call listed, was a running shard's.
	TenantShards(tenantID string) (shards []uint64, removals uint64)

	// TenantHostBarrier returns the barrier the log of tenantID's own Raft
	// host is written through, and nil when no such host runs here. It starts
	// no host.
	TenantHostBarrier(tenantID string) *seal.EpochBarrier
}

// raftLog reports the Raft log that tenantID's store is written to. It is
// encrypted only when every log of the store is written through a barrier that
// has a key: a shard on the shared host writes through its dedicated WAL's
// barrier, else the node barrier, and a volume tenant's own host through the
// tenant's.
//
// It is nil, not stated, while the log is not known: on a node without a Raft
// log, unless the store is on the tenant's own host alone; and for a tenant
// with a store of its own (tenant.IAMBehindTenantBarrier) that runs nowhere
// here, or whose shards kept stopping while their routes were read. A volume
// tenant's own host starts apart from its home group, on first use: while only
// one of the two runs here, the report states the log of that one.
//
// The answer describes the moment of the call: a shard or the tenant's own
// host can start, stop or take a dedicated log afterwards.
func (r *Reporter) raftLog(tenantID string, isolation tenant.IsolationType) *RaftLogProtection {
	if !tenant.IAMBehindTenantBarrier(isolation) {
		if r.RaftLog == nil {
			return nil
		}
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
	if !known {
		return nil
	}
	if isolation == tenant.IsolationVolume {
		if host := r.RaftShards.TenantHostBarrier(tenantID); host != nil {
			routes = append(routes, barrierStrategy(host))
		}
	}
	if len(routes) == 0 {
		return nil
	}
	return &RaftLogProtection{Encrypted: !slices.ContainsFunc(routes, unkeyed)}
}

// shardRoutes returns the sealing strategy of the barrier each of tenantID's
// running shards on the shared host writes its log through. A shard that stops
// loses its dedicated route, and a lookup then answers the shared one, so the
// routes are read again when a shard was taken off the list meanwhile. It
// reports false when that happened on every one of maxRouteReads reads, and
// for shards on a node whose shared log is not known.
func (r *Reporter) shardRoutes(tenantID string) ([]seal.StrategyID, bool) {
	shards, removals := r.RaftShards.TenantShards(tenantID)
	if r.RaftLog == nil {
		return nil, len(shards) == 0
	}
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

// routeStrategy returns the sealing strategy of the barrier that the log
// records of shardID, on the shared host, are written through; empty when that
// barrier has no key.
func (r *Reporter) routeStrategy(shardID uint64) seal.StrategyID {
	if mux := r.RaftLog.Multiplex; mux != nil {
		if dedicated := mux.BarrierForShard(shardID); dedicated != nil {
			return barrierStrategy(dedicated)
		}
	}
	return r.sharedStrategy()
}

// barrierStrategy returns barrier's sealing strategy; empty when it has no key.
func barrierStrategy(barrier *seal.EpochBarrier) seal.StrategyID {
	if sealed := barrier.SealedRootKeyData(); sealed != nil {
		return sealed.Strategy
	}
	return ""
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
