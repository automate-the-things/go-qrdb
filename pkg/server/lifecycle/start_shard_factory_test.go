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

package lifecycle_test

import (
	"context"
	"errors"
	"testing"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// raftAdminNode builds the service graph over a real single-node Raft host,
// with the admin service's state machine factory and base shard config set
// from infra (both left unset when withFactory is false).
func raftAdminNode(t *testing.T, withFactory bool) (*lifecycle.Node, *raftharness.Cluster) {
	t.Helper()
	c := raftharness.NewCluster(t, 1)
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	infra := lifecycle.Infra{
		Host:     raftbackend.New(c.Hosts[0]),
		WatchHub: hub,
		DataDir:  t.TempDir(),
	}
	if withFactory {
		infra.StateMachineFactory = c.CreateFn()
		infra.DefaultShardConfig = quicraftconfig.Config{}
	}
	n, err := lifecycle.BuildServices(context.Background(), infra)
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n, c
}

// TestBuildServices_StartShardWithFactory: a raft composer that passes its
// state machine factory and base shard config gets an admin service that
// starts a system-range shard on request; the shard then serves and shows in
// the topology.
func TestBuildServices_StartShardWithFactory(t *testing.T) {
	n, c := raftAdminNode(t, true)
	ctx := context.Background()
	const id = shard.SystemMin + 7

	err := n.Admin.StartShard(ctx, &service.StartShardRequest{
		ShardID:   id,
		ReplicaID: 1,
		Members:   map[uint64]string{1: c.Addrs[0]},
	})
	if err != nil {
		t.Fatalf("StartShard(%d): %v", id, err)
	}
	c.WaitReadable(t, id, c.Hosts[0])

	topo, err := n.Admin.GetTopology(ctx)
	if err != nil {
		t.Fatalf("GetTopology: %v", err)
	}
	found := false
	for _, s := range topo.Shards {
		if s.ShardID == id {
			found = true
		}
	}
	if !found {
		t.Fatalf("shard %d not in topology %+v", id, topo.Shards)
	}

	if err := n.Admin.StopShard(ctx, id); err != nil {
		t.Fatalf("StopShard(%d): %v", id, err)
	}
}

// TestBuildServices_SystemShardRestartsAfterAdminShard runs the admin
// sequence the qrdbd factory guards (cmd/qrdbd
// TestAdminShardDefaults_SystemShardRestartAfterAdminShard proves the
// lessor and hub split): AdminService StartShard of a shard, then
// StopShard plus StartShard of the system shard through the same
// configured factory. The system shard comes back readable on its own and
// the admin-started shard keeps serving.
func TestBuildServices_SystemShardRestartsAfterAdminShard(t *testing.T) {
	n, c := raftAdminNode(t, true)
	ctx := context.Background()
	const id = shard.SystemMin + 9
	members := map[uint64]string{1: c.Addrs[0]}

	if err := n.Admin.StartShard(ctx, &service.StartShardRequest{ShardID: id, ReplicaID: 1, Members: members}); err != nil {
		t.Fatalf("StartShard(%d): %v", id, err)
	}
	c.WaitReadable(t, id, c.Hosts[0])

	if err := n.Admin.StopShard(ctx, shard.ShardKV); err != nil {
		t.Fatalf("StopShard(system %d): %v", shard.ShardKV, err)
	}
	if err := n.Admin.StartShard(ctx, &service.StartShardRequest{ShardID: shard.ShardKV, ReplicaID: 1, Members: members}); err != nil {
		t.Fatalf("StartShard(system %d) after admin shard %d: %v", shard.ShardKV, id, err)
	}
	c.WaitReadable(t, shard.ShardKV, c.Hosts[0])
	c.WaitReadable(t, id, c.Hosts[0])

	topo, err := n.Admin.GetTopology(ctx)
	if err != nil {
		t.Fatalf("GetTopology: %v", err)
	}
	seen := map[uint64]bool{}
	for _, s := range topo.Shards {
		seen[s.ShardID] = true
	}
	if !seen[shard.ShardKV] || !seen[id] {
		t.Fatalf("topology %+v after the system shard restart; want system shard %d and admin shard %d", topo.Shards, shard.ShardKV, id)
	}
}

// TestBuildServices_StartShardWithoutFactory: a composer that passes no
// factory (a standalone composer's shape) leaves StartShard refusing with
// NoStateMachineFactoryError.
func TestBuildServices_StartShardWithoutFactory(t *testing.T) {
	n, c := raftAdminNode(t, false)
	err := n.Admin.StartShard(context.Background(), &service.StartShardRequest{
		ShardID:   shard.SystemMin + 8,
		ReplicaID: 1,
		Members:   map[uint64]string{1: c.Addrs[0]},
	})
	var nf *service.NoStateMachineFactoryError
	if !errors.As(err, &nf) {
		t.Fatalf("StartShard without a factory = %v; want *service.NoStateMachineFactoryError", err)
	}
}
