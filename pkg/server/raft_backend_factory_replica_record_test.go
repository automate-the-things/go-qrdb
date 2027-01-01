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
	"errors"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// startsAsJoiner reports whether f starts its replica of p as a joiner, by the
// log this host holds of it.
func startsAsJoiner(t *testing.T, f *RaftBackendFactory, p *placement.Placement) bool {
	t.Helper()
	local, _ := p.ReplicaForNode(sharedHostRaftAddr)
	founder, founding := foundingReplica(p)
	plan := &shardStartPlan{
		shardID: p.ShardID, replicaID: local.ReplicaID, members: p.Members(),
		join: local.State == placement.ReplicaStateObserver, hadPlacement: true,
		founds: founding && founder == local.ReplicaID,
	}
	holdsLog, err := f.holdsReplicaLog(plan.shardID, plan.replicaID)
	if err != nil {
		t.Fatalf("holdsReplicaLog: %v", err)
	}
	plan.startRole(holdsLog)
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
	if !startsAsJoiner(t, f, threeVoterPlacement("rr", "never", never)) {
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
	if startsAsJoiner(t, f, threeVoterPlacement("rr", "app", started)) {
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
	if startsAsJoiner(t, f2, threeVoterPlacement("rr", "app", started)) {
		t.Fatal("an established replica joins instead of going on from its log after the process restarted")
	}
	if !startsAsJoiner(t, f2, threeVoterPlacement("rr", "never", never)) {
		t.Fatal("after a restart, a replica this host never started founds a group that is already founded")
	}
	if f2.HasReplicaRecord(started, sharedHostReplicaID+1) {
		t.Fatal("HasReplicaRecord = true for another replica ID of the group")
	}
}

// A replica of a founded group that joined and that no leader answered has a
// durable record and no log. It joins again after a stop and after a restart
// of its process, and its database stays refused: started as a member, it
// would begin a second group of the same shard.
func TestRaftBackendFactory_UnansweredReplicaJoinsAgain(t *testing.T) {
	hostDir := t.TempDir()
	sysBarrier := newTestSystemBarrier(t)
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "rr")
	store := newPlacementStore(t)
	ctx := context.Background()
	if err := store.Put(ctx, threeVoterPlacement("rr", "app", 2502)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	open := func() (*quicraft.Host, *RaftBackendFactory) {
		host, mux := newSharedTestHostAt(t, hostDir, sysBarrier)
		f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, newFakeRaftInfoSource(), volTestLogger(),
			WithMultiplexLogDB(mux), WithPlacementInfoSource(store, sharedHostRaftAddr, reg.LocalTenantDataRoot))
		t.Cleanup(func() { _ = f.CloseAll() })
		return host, f
	}
	requireRefused := func(f *RaftBackendFactory, start string) {
		t.Helper()
		if err := f.Attach(ctx, "rr", "app"); err != nil {
			t.Fatalf("%s: Attach: %v", start, err)
		}
		if !f.HasReplicaRecord(2502, sharedHostReplicaID) || !f.IsShardJoining(2502) {
			t.Fatalf("%s: the replica without a log started as a member of the group", start)
		}
		f.mu.Lock()
		f.shards[raftShardKey{tenantID: "rr", database: "app"}].unansweredFrom = time.Now()
		f.mu.Unlock()
		var refusal *unansweredReplicaError
		if _, err := f.Services(ctx, "rr", "app"); !errors.As(err, &refusal) {
			t.Fatalf("%s: Services = %v, want the refusal of the replica", start, err)
		}
	}

	host, f := open()
	requireRefused(f, "first start")
	if err := f.Close("rr", "app"); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireRefused(f, "start after a stop")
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
	_, f = open()
	requireRefused(f, "start after the process restarted")
}
