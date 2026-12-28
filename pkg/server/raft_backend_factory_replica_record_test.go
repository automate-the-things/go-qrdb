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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// startsAsJoiner reports whether f starts its replica of p as a joiner, by the
// record this host holds of it.
func startsAsJoiner(f *RaftBackendFactory, p *placement.Placement) bool {
	local, _ := p.ReplicaForNode(sharedHostRaftAddr)
	founder, founding := foundingReplica(p)
	plan := &shardStartPlan{
		shardID: p.ShardID, replicaID: local.ReplicaID, members: p.Members(),
		join: local.State == placement.ReplicaStateObserver, hadPlacement: true,
		founds: founding && founder == local.ReplicaID,
	}
	plan.startRole(f.HasReplicaRecord(plan.shardID, plan.replicaID))
	return plan.join
}

// threeVoterPlacement is a placement of shardID whose local replica is the
// shared host's, beside two remote voters.
func threeVoterPlacement(tenantID, db string, shardID uint64) *placement.Placement {
	return &placement.Placement{
		TenantID: tenantID, Database: db, ShardID: shardID, RF: 3, LeaderReplicaID: sharedHostReplicaID,
		Replicas: []placement.Replica{
			{ReplicaID: sharedHostReplicaID, NodeID: sharedHostRaftAddr, RaftAddr: sharedHostRaftAddr, State: placement.ReplicaStateActive},
			{ReplicaID: 2, NodeID: "remote:1", RaftAddr: "remote:1", State: placement.ReplicaStateActive},
			{ReplicaID: 3, NodeID: "remote:2", RaftAddr: "remote:2", State: placement.ReplicaStateActive},
		},
	}
}

// Issues #2327, #3260: the concrete RaftBackendFactory reads a replica's
// durable record, and starts the replica by it. A replica stopped here (as a
// promoted observer is stopped before it restarts as a voter) and a replica
// whose host process restarted, with ListStarted empty, both go on from their
// log; a replica of a founded group that this host never started joins it.
func TestRaftBackendFactory_ReplicaRecordSettlesTheStartRole(t *testing.T) {
	hostDir := t.TempDir()
	sysBarrier := newTestSystemBarrier(t)
	host, mux := newSharedTestHostAt(t, hostDir, sysBarrier)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))

	ctx := context.Background()
	root, _ := registerVolumeTenant(t, reg, "rr")
	const started, never = uint64(2500), uint64(2501)
	src.add("rr", "app", started, root)
	if _, err := f.Services(ctx, "rr", "app"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	if !startsAsJoiner(f, threeVoterPlacement("rr", "never", never)) {
		t.Fatal("a replica this host never started founds a group that is already founded")
	}

	// The promotion path: maybeRestartPromotedLocal closes the shard before
	// it restarts it as a voter, so ListStarted no longer names it.
	if err := f.Close("rr", "app"); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(f.ListStarted()) != 0 {
		t.Fatalf("ListStarted after Close = %v; want none", f.ListStarted())
	}
	if !f.HasReplicaRecord(started, sharedHostReplicaID) {
		t.Fatal("HasReplicaRecord = false for a replica that started on this host")
	}
	if startsAsJoiner(f, threeVoterPlacement("rr", "app", started)) {
		t.Fatal("a stopped replica with a durable record joins instead of going on from its log")
	}

	// The process restart: a new host over the same directory and a new
	// factory, which has started nothing.
	if err := f.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if err := host.Close(); err != nil {
		t.Fatalf("close the host: %v", err)
	}
	if err := sysBarrier.Seal(); err != nil {
		t.Fatalf("Seal system barrier: %v", err)
	}
	if err := sysBarrier.Unseal(ctx, seal.MustCredentials(ctx, []byte("mux-shared-wal-test"))); err != nil {
		t.Fatalf("Unseal system barrier: %v", err)
	}
	host2, mux2 := newSharedTestHostAt(t, hostDir, sysBarrier)
	f2 := NewRaftBackendFactory(host2, sharedHostReplicaID, sharedHostRaftAddr, reg, newFakeRaftInfoSource(),
		volTestLogger(), WithMultiplexLogDB(mux2))
	t.Cleanup(func() { _ = f2.CloseAll() })
	if len(f2.ListStarted()) != 0 {
		t.Fatalf("ListStarted after a restart = %v; want none", f2.ListStarted())
	}
	if startsAsJoiner(f2, threeVoterPlacement("rr", "app", started)) {
		t.Fatal("an established replica joins instead of going on from its log after the process restarted")
	}
	if !startsAsJoiner(f2, threeVoterPlacement("rr", "never", never)) {
		t.Fatal("after a restart, a replica this host never started founds a group that is already founded")
	}
	if f2.HasReplicaRecord(started, sharedHostReplicaID+1) {
		t.Fatal("HasReplicaRecord = true for another replica ID of the group")
	}
}
