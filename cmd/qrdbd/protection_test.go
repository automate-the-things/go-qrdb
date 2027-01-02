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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// What the daemon runs is handed to the reporter; what it does not run is left
// unset, never a nil pointer in an interface the reporter would call.
func TestProtectionReporter_LeavesOutWhatTheDaemonDoesNotRun(t *testing.T) {
	tenants, registry := newReattachFixture(t)
	pools, ok := registry.VolumeService()
	require.True(t, ok)
	bare := protectionSources{
		nodeID: "3", barrier: newRecodeSourceBarrier(t), tenants: tenants, init: &lifecycle.BarrierInit{},
	}

	reporter := protectionReporter(bare)
	require.NotNil(t, reporter)
	require.Equal(t, "3", reporter.NodeID)
	require.Same(t, bare.barrier, reporter.NodeBarrier)
	// Compared with nil as an interface: require.Nil passes a typed nil.
	require.True(t, reporter.Credentials == nil)
	require.True(t, reporter.RaftShards == nil)
	require.True(t, reporter.VolumePools == nil)
	require.True(t, reporter.VolumeProviders == nil)
	require.Nil(t, reporter.RaftLog)

	full := bare
	full.barrierRegistry = registry
	full.volumes = volume.NewRegistry()
	full.credentials = &credentials.CredentialService{}
	full.raftLog = &database.RaftWAL{}
	full.raftBackends = &server.RaftBackendFactory{}
	reporter = protectionReporter(full)
	require.Same(t, pools, reporter.VolumePools)
	require.Same(t, full.volumes, reporter.VolumeProviders)
	require.Same(t, full.credentials, reporter.Credentials)
	require.Same(t, full.raftLog, reporter.RaftLog)
	require.Equal(t, localTenantShards{full.raftBackends}, reporter.RaftShards)
}

// A daemon without a barrier, a tenant service or the record of how barriers
// were initialized has nothing to report from.
func TestProtectionReporter_NoneWithoutWhatEveryReportReads(t *testing.T) {
	tenants, _ := newReattachFixture(t)
	barrier, init := newRecodeSourceBarrier(t), &lifecycle.BarrierInit{}
	require.Nil(t, protectionReporter(protectionSources{tenants: tenants, init: init}))
	require.Nil(t, protectionReporter(protectionSources{barrier: barrier, init: init}))
	require.Nil(t, protectionReporter(protectionSources{barrier: barrier, tenants: tenants}))
}

// listedShards answers SnapshotShards with fixed values.
type listedShards struct {
	shards []server.SnapshotShard
	err    error
}

func (l listedShards) SnapshotShards(string) ([]server.SnapshotShard, error) { return l.shards, l.err }

// A list that is not complete is no list: a report that judged the log by part
// of a tenant's shards could call it encrypted wrongly.
func TestLocalTenantShards_NoneWhenTheListIsIncomplete(t *testing.T) {
	shards := []server.SnapshotShard{{ShardID: 7}, {ShardID: 9}}
	require.Equal(t, []uint64{7, 9}, localTenantShards{listedShards{shards: shards}}.TenantShards("acme"))
	require.Empty(t, localTenantShards{listedShards{shards: shards, err: errors.New("shard 11 not listed")}}.TenantShards("acme"))
}
