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

package main

import (
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// protectionSources are the parts of this daemon a protection report reads.
// Any of them may be nil.
type protectionSources struct {
	nodeID          string
	barrier         *seal.StorageBarrier
	barrierRegistry *seal.BarrierRegistry
	tenants         tenant.TenantServicer
	init            *lifecycle.BarrierInit
	volumes         volume.Registry
	credentials     *credentials.CredentialService
	raftLog         *database.RaftWAL
	raftBackends    *server.RaftBackendFactory
}

// protectionReporter builds the reporter the daemon's transports answer
// protection reports from, or returns nil when the node has no barrier to
// report on. What the daemon does not run stays unset, so a report leaves it
// out rather than guessing. A nil pointer in an interface field would not read
// as unset, so a pointer is set only when it is there.
func protectionReporter(src protectionSources) *protection.Reporter {
	if src.barrier == nil || src.tenants == nil || src.init == nil {
		return nil
	}
	reporter := &protection.Reporter{
		NodeID:      src.nodeID,
		Tenants:     src.tenants,
		InitBook:    src.init,
		NodeBarrier: src.barrier,
		RaftLog:     src.raftLog,
	}
	if src.barrierRegistry != nil {
		if volumeSvc, ok := src.barrierRegistry.VolumeService(); ok {
			reporter.VolumePools = volumeSvc
		}
	}
	if src.volumes != nil {
		reporter.VolumeProviders = src.volumes
	}
	if src.raftBackends != nil {
		reporter.RaftShards = localTenantShards{src.raftBackends}
	}
	if src.credentials != nil {
		reporter.Credentials = src.credentials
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
