package server

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// gatedReconciler is a reconciler over lifecycle with the join-attestation
// gate set, for asking refusesFoundingAttach directly.
func gatedReconciler(t *testing.T, lifecycle ShardLifecycle) *TenantShardReconciler {
	t.Helper()
	store, err := placement.NewStore(newMemKV())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	gate, err := cluster.NewJoinAttestationGate(cluster.JoinAttestationConfig{})
	if err != nil {
		t.Fatalf("NewJoinAttestationGate: %v", err)
	}
	return NewTenantShardReconciler(store, lifecycle, sharedHostRaftAddr, nil,
		WithReconcilerJoinAttestation(gate))
}

// threeVoters is a founding placement of rr/app on shard whose local replica
// is the shared test host's.
func threeVoters(shard uint64) *placement.Placement {
	return &placement.Placement{
		TenantID: "rr", Database: "app", ShardID: shard, RF: 3, LeaderReplicaID: sharedHostReplicaID,
		Replicas: []placement.Replica{
			{ReplicaID: sharedHostReplicaID, NodeID: sharedHostRaftAddr, RaftAddr: sharedHostRaftAddr},
			{ReplicaID: sharedHostReplicaID + 1, NodeID: "remote:1", RaftAddr: "remote:1"},
			{ReplicaID: sharedHostReplicaID + 2, NodeID: "remote:2", RaftAddr: "remote:2"},
		},
	}
}

// The concrete RaftBackendFactory reads its replicas' durable records, so with
// the join-attestation gate set an established multi-voter placement
// re-attaches its local replica when nothing is started: after an attested
// observer's promotion closed its shard on the same host, and after a process
// restart. The replica's bootstrap record survives in the host's LogDB, or in
// the tenant's dedicated WAL. A replica that never started on this host is
// still held (#2327).
func TestRaftBackendFactory_ReplicaRecordLetsGatedRestartAttach(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dedicated bool
	}{
		{"shared WAL", false},
		{"dedicated WAL", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hostDir := t.TempDir()
			sysBarrier := newTestSystemBarrier(t)
			host, mux := newSharedTestHostAt(t, hostDir, sysBarrier)
			reg := newVolumePooledRegistry(t)
			src := newFakeRaftInfoSource()
			f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
				volTestLogger(), WithMultiplexLogDB(mux))

			ctx := context.Background()
			root, tb := registerVolumeTenant(t, reg, "rr")
			const shardID = uint64(2327)
			src.add("rr", "app", shardID, root)
			if tc.dedicated {
				src.setDedicated("rr", "app")
			}
			if _, err := f.Services(ctx, "rr", "app"); err != nil {
				t.Fatalf("Services: %v", err)
			}
			if !f.HasReplicaRecord("rr", "app", shardID, sharedHostReplicaID) {
				t.Fatal("HasReplicaRecord of a started replica = false")
			}

			// A promotion closes the shard and re-attaches it as a voter on
			// the same host: nothing is started in between.
			if err := f.CloseAll(); err != nil {
				t.Fatalf("CloseAll: %v", err)
			}
			if n := len(f.ListStarted()); n != 0 {
				t.Fatalf("ListStarted after CloseAll = %d shard(s); want none", n)
			}
			if gatedReconciler(t, f).refusesFoundingAttach(ctx, threeVoters(shardID)) {
				t.Fatal("the gate refused re-attaching a closed replica whose durable record this host holds")
			}
			if err := host.Close(); err != nil {
				t.Fatalf("host.Close: %v", err)
			}

			// The process restarts: a new host on the same directory, a new
			// factory with nothing started. Closing the host sealed the
			// system and tenant WAL barriers, so both are sealed and unsealed
			// again as a fresh process would find them (a restarted node
			// unseals its tenants before their shards attach).
			if !sysBarrier.IsSealed() {
				if err := sysBarrier.Seal(); err != nil {
					t.Fatalf("Seal system barrier: %v", err)
				}
			}
			if err := sysBarrier.Unseal(ctx,
				seal.MustCredentials(ctx, []byte("mux-shared-wal-test"))); err != nil {
				t.Fatalf("Unseal system barrier: %v", err)
			}
			host2, mux2 := newSharedTestHostAt(t, hostDir, sysBarrier)
			if !tb.IsSealed() {
				if err := tb.Seal(); err != nil {
					t.Fatalf("Seal tenant: %v", err)
				}
			}
			if err := reg.UnsealTenant(ctx, "rr", seal.Credentials{}); err != nil {
				t.Fatalf("UnsealTenant: %v", err)
			}
			f2 := NewRaftBackendFactory(host2, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
				volTestLogger(), WithMultiplexLogDB(mux2))
			t.Cleanup(func() { _ = f2.CloseAll() })
			if n := len(f2.ListStarted()); n != 0 {
				t.Fatalf("ListStarted after restart = %d shard(s); want none", n)
			}

			r := gatedReconciler(t, f2)
			if r.refusesFoundingAttach(ctx, threeVoters(shardID)) {
				t.Fatal("the gate refused the restart of an established replica whose durable record this host holds")
			}
			if !r.refusesFoundingAttach(ctx, threeVoters(shardID+1)) {
				t.Fatal("the gate let a founding replica with no durable record here attach")
			}
		})
	}
}
