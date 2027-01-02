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

package node

import (
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// protectionReporter builds the reporter behind the protection reads of the
// embedded transport and of the node's servers from the objects this node was composed with, or returns
// nil when the node has no barrier to report on. The reporter authorizes
// nobody: the transport checks its caller first.
//
// What this node does not run stays unset, so a report leaves it out rather
// than guessing.
func (n *Node) protectionReporter(svcNode *lifecycle.Node) *protection.Reporter {
	barrier := n.barrier.Load()
	if barrier == nil || svcNode.Tenant == nil || svcNode.BarrierInit == nil {
		return nil
	}
	reporter := &protection.Reporter{
		NodeID:      n.nodeID,
		Tenants:     svcNode.Tenant,
		InitBook:    svcNode.BarrierInit,
		NodeBarrier: barrier,
		VolumeKeys:  n.volumeKeys,
		RaftLog:     n.raftWAL,
	}
	if barrierRegistry := n.barrierRegistry.Load(); barrierRegistry != nil {
		if volumeSvc, ok := barrierRegistry.VolumeService(); ok {
			reporter.VolumePools = volumeSvc
		}
	}
	// A nil pointer in an interface field would not read as unset.
	if n.volumeRegistry != nil {
		reporter.VolumeProviders = n.volumeRegistry
	}
	if n.raftBackend != nil {
		reporter.RaftShards = localTenantShards{n.raftBackend}
	}
	if n.credCoreSvc != nil {
		reporter.Credentials = n.credCoreSvc
	}
	return reporter
}

// localTenantShards lists the shards of a tenant's own store that run on this
// node's Raft host.
type localTenantShards struct {
	shards server.MoveSnapshotShards
}

// TenantShards returns the ids of tenantID's shards on this node. It returns
// none when they cannot all be listed: a report then leaves the tenant's log
// out, where a partial list could call it encrypted wrongly.
func (l localTenantShards) TenantShards(tenantID string) []uint64 {
	shards, err := l.shards.SnapshotShards(tenantID)
	if err != nil {
		return nil
	}
	ids := make([]uint64, len(shards))
	for i, shard := range shards {
		ids[i] = shard.ShardID
	}
	return ids
}
