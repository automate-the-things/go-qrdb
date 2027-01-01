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

// maxRouteReads bounds how often a report reads the routes of a tenant's store
// again because a shard or the tenant's own host started or stopped meanwhile.
const maxRouteReads = 4

// raftShardSource knows where a tenant's own store runs on this node: in the
// shards of the node's shared Raft host, which hold its home group and its
// databases, and, for a tenant with a volume of its own, in a Raft host of the
// tenant's. Shard IDs are per host, so the two are listed apart.
type raftShardSource interface {
	// TenantShards returns, read under one lock, where tenantID's store runs
	// on this node. It starts no host.
	//
	// shards are the tenant's shards that run on the shared host, never the
	// one on the tenant's own. host is the barrier that the log of the
	// tenant's own Raft host is written through, and nil while no such host
	// runs here.
	//
	// generation moves, under that lock, on every start and every stop of a
	// shard of the tenant on the shared host and of the tenant's own host, and
	// never returns to an earlier value; those of other tenants may move it
	// too. Two calls that return the same generation therefore prove that what
	// the first one listed ran, and nothing else of the tenant did, all the
	// time between them.
	//
	// A shard is listed only while its route in the log stands: a dedicated
	// WAL is registered before its shard is listed, and the shard is taken off
	// the list, and the generation moved, before that WAL is unregistered. A
	// route read between two such calls is therefore a running shard's.
	TenantShards(tenantID string) (shards []uint64, host *seal.EpochBarrier, generation uint64)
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
// here, that has a shard on a shared host whose log is not known, or whose
// shards or own host kept starting and stopping during the read. A volume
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
	routes := r.storeRoutes(tenantID)
	if len(routes) == 0 {
		return nil
	}
	return &RaftLogProtection{Encrypted: !slices.ContainsFunc(routes, unkeyed)}
}

// storeRoutes returns the sealing strategy of each barrier that the log of
// tenantID's own store is written through: one for each running shard on the
// shared host, and one for the tenant's own host while it runs. They are the
// routes of one moment: a shard that stops loses its dedicated route, and a
// lookup then answers the shared one, so they are read again when a shard or
// the tenant's own host started or stopped meanwhile.
//
// It returns none when nothing of the tenant runs here, when that happened on
// every one of maxRouteReads reads, and for shards on a node whose shared log
// is not known.
func (r *Reporter) storeRoutes(tenantID string) []seal.StrategyID {
	shards, host, generation := r.RaftShards.TenantShards(tenantID)
	for range maxRouteReads {
		if r.RaftLog == nil && len(shards) > 0 {
			return nil
		}
		routes := make([]seal.StrategyID, 0, len(shards)+1)
		for _, shardID := range shards {
			routes = append(routes, r.routeStrategy(shardID))
		}
		if host != nil {
			routes = append(routes, barrierStrategy(host))
		}
		listed, hostNow, now := r.RaftShards.TenantShards(tenantID)
		if now == generation {
			return routes
		}
		shards, host, generation = listed, hostNow, now
	}
	return nil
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
