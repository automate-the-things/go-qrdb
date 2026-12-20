//go:build qrdb_embedded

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

package main

import (
	"context"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestAdminBinding_StartShardEmbeddedRaft: the desktop's embedded raft
// server wires its state machine factory and base shard config into the
// admin service, so AdminBinding.StartShard starts a system-range shard,
// StateHashes digests it and StopShard stops it.
func TestAdminBinding_StartShardEmbeddedRaft(t *testing.T) {
	esb, conn := startEmbeddedWithMode(t, "pebble", true)
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	admin := NewAdminBinding(testLogger(t), conn)

	topo, err := admin.GetTopology()
	if err != nil {
		t.Fatalf("GetTopology: %v", err)
	}
	const id = shard.SystemMin + 7
	if err := admin.StartShard(&transport.StartShardRequest{
		ShardID:   id,
		ReplicaID: defaultReplicaID,
		Members:   map[uint64]string{defaultReplicaID: topo.RaftAddress},
	}); err != nil {
		t.Fatalf("StartShard(%d): %v", id, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := server.WaitForShardServing(ctx, esb.host, id); err != nil {
		t.Fatalf("WaitForShardServing(%d): %v", id, err)
	}

	hashes, err := admin.StateHashes([]uint64{id})
	if err != nil {
		t.Fatalf("StateHashes(%d): %v", id, err)
	}
	found := false
	for _, r := range hashes.Replicas {
		if r.ShardID == id {
			found = true
			if r.Error != "" {
				t.Fatalf("StateHashes(%d) replica error: %s", id, r.Error)
			}
		}
	}
	if !found {
		t.Fatalf("StateHashes(%d) = %+v; want a replica for the shard", id, hashes.Replicas)
	}

	if err := admin.StopShard(id); err != nil {
		t.Fatalf("StopShard(%d): %v", id, err)
	}
}

// TestAdminBinding_StartShardEmbeddedRaftSealed seals the desktop's
// embedded raft node and then asks AdminBinding to start a shard: the start
// is refused and the host brings up no replica, as on qrdbd -- a replica
// started behind the seal would run unpaused with the keys gone.
func TestAdminBinding_StartShardEmbeddedRaftSealed(t *testing.T) {
	esb, conn := startEmbeddedWithMode(t, "pebble", true)
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	admin := NewAdminBinding(testLogger(t), conn)

	topo, err := admin.GetTopology()
	if err != nil {
		t.Fatalf("GetTopology: %v", err)
	}
	if err := esb.svcNode.Barrier.BarrierSeal(context.Background()); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}
	const id = shard.SystemMin + 8
	err = admin.StartShard(&transport.StartShardRequest{
		ShardID:   id,
		ReplicaID: defaultReplicaID,
		Members:   map[uint64]string{defaultReplicaID: topo.RaftAddress},
	})
	if err == nil {
		t.Fatalf("StartShard(%d) on a sealed node succeeded; want it refused", id)
	}
	info := esb.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})
	for _, s := range info.ShardInfoList {
		if s.ShardID == id {
			t.Fatalf("the sealed node brought up a replica of shard %d (StartShard: %v)", id, err)
		}
	}
}

// TestAdminBinding_StartShardEmbeddedStandalone: the standalone embedded
// server hands the admin service no state machine factory (it has no Raft
// host to start a group on), so StartShard refuses before it reaches the
// LocalBackend, with NoStateMachineFactoryError.
func TestAdminBinding_StartShardEmbeddedStandalone(t *testing.T) {
	esb, conn := startEmbeddedWithMode(t, "memory", false)
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	admin := NewAdminBinding(testLogger(t), conn)

	err := admin.StartShard(&transport.StartShardRequest{
		ShardID:   shard.SystemMin + 7,
		ReplicaID: defaultReplicaID,
	})
	if err == nil {
		t.Fatal("StartShard on a standalone server = nil; want a refusal")
	}
	if !strings.Contains(err.Error(), (&service.NoStateMachineFactoryError{}).Error()) {
		t.Fatalf("StartShard on a standalone server = %v; want the no-factory refusal", err)
	}
}
