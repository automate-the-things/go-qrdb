// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// gatedReconcilerOver is a reconciler over the concrete factory f with the
// join-attestation gate set.
func gatedReconcilerOver(t *testing.T, f *RaftBackendFactory) *TenantShardReconciler {
	t.Helper()
	store, err := placement.NewStore(newMemKV())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	gate, err := cluster.NewJoinAttestationGate(cluster.JoinAttestationConfig{})
	if err != nil {
		t.Fatalf("NewJoinAttestationGate: %v", err)
	}
	return NewTenantShardReconciler(store, f, sharedHostRaftAddr, nil, WithReconcilerJoinAttestation(gate))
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

// Issue #2327: the concrete RaftBackendFactory reads a replica's durable
// record, so the join-attestation gate lets an established replica restart.
// A replica stopped here (as a promoted observer is stopped before it
// restarts as a voter) and a replica whose host process restarted, with
// ListStarted empty, both attach; a replica this host never started is
// still refused.
func TestRaftBackendFactory_ReplicaRecordLetsGatedRestartAttach(t *testing.T) {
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
	r := gatedReconcilerOver(t, f)
	if !r.refusesFoundingAttach(ctx, threeVoterPlacement("rr", "never", never)) {
		t.Fatal("a replica this host never started attached with the gate set")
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
	if r.refusesFoundingAttach(ctx, threeVoterPlacement("rr", "app", started)) {
		t.Fatal("a stopped replica with a durable record was refused its restart")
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
	r2 := gatedReconcilerOver(t, f2)
	if r2.refusesFoundingAttach(ctx, threeVoterPlacement("rr", "app", started)) {
		t.Fatal("an established replica was refused its restart after the process restarted")
	}
	if !r2.refusesFoundingAttach(ctx, threeVoterPlacement("rr", "never", never)) {
		t.Fatal("after a restart, a replica this host never started attached with the gate set")
	}
	if f2.HasReplicaRecord(started, sharedHostReplicaID+1) {
		t.Fatal("HasReplicaRecord = true for another replica ID of the group")
	}
}
