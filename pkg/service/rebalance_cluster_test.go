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

package service

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// TestRebalance_ThreeNodeClusterMovesASharedShard plans and executes a
// rebalance on a real three-node cluster. A shared shard has voters on nodes 1
// and 2; node 3, which hosts only the system shard, is where a replica has to
// go. The source leads the shard, so the first execution hands leadership over
// and names the node the move runs on. The operator's part, starting the
// replica on node 3, is done by the test once the move has added it.
func TestRebalance_ThreeNodeClusterMovesASharedShard(t *testing.T) {
	const shardID = uint64(9002)
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()

	c := raftharness.NewCluster(t, 3)
	config := func(replicaID uint64) quicraftconfig.Config {
		return quicraftconfig.Config{ShardID: shardID, ReplicaID: replicaID, MemberIdentities: c.Identities}
	}
	voters := map[uint64]string{1: c.Addrs[0], 2: c.Addrs[1]}
	for i, h := range c.Hosts[:2] {
		cfg := config(uint64(i + 1))
		cfg.MemberIdentities = map[uint64]string{1: c.Identities[1], 2: c.Identities[2]}
		if err := h.StartShard(voters, false, c.CreateFn(), cfg); err != nil {
			t.Fatalf("StartShard(node %d): %v", i+1, err)
		}
	}
	c.WaitReadable(t, shardID, c.Hosts[:2]...)

	host := func(i int) alwaysEnabledHost { return alwaysEnabledHost{raftbackend.New(c.Hosts[i])} }
	leader, _ := waitForLeaderExcept(t, c.Hosts[:2], shardID, nil)
	if err := NewKVService(host(leader), shardID).Put(ctx, "k", []byte("a value to give the shard some load")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Plan: one move, of the shared shard, to the only node without it.
	planner := NewRebalanceService(host(leader))
	plan, err := planner.CreateRebalancePlan(ctx, &RebalancePlanOptions{MaxMoves: 1, TargetBalance: 10})
	if err != nil {
		t.Fatalf("CreateRebalancePlan: %v", err)
	}
	if len(plan.Moves) != 1 || plan.Moves[0].ShardID != shardID || plan.Moves[0].ToNode != c.Addrs[2] {
		t.Fatalf("plan = %+v, want one move of shard %d to %s", plan.Moves, shardID, c.Addrs[2])
	}
	source := slices.Index(c.Addrs[:2], plan.Moves[0].FromNode)
	if source < 0 {
		t.Fatalf("plan source %s hosts no voter", plan.Moves[0].FromNode)
	}
	other := 1 - source
	before := shardVoters(t, ctx, c.Hosts[leader], shardID)
	if len(before) != 2 {
		t.Fatalf("voters before = %v, want 2", before)
	}

	// Lead from the source, the case that must not remove its own leader.
	if leader != source {
		if err := c.Hosts[leader].RequestLeaderTransfer(ctx, shardID, uint64(source+1)); err != nil {
			t.Fatalf("RequestLeaderTransfer: %v", err)
		}
		waitForLeaderExcept(t, c.Hosts[:2], shardID, map[uint64]bool{uint64(other + 1): true})
	}
	_, err = NewRebalanceService(host(source)).ExecuteRebalance(ctx, plan)
	var nle *NotLeaderError
	if !errors.As(err, &nle) || nle.LeaderAddress != c.Addrs[other] {
		t.Fatalf("ExecuteRebalance on the source = %v, want *NotLeaderError naming %s", err, c.Addrs[other])
	}

	// Start replica 3 on node 3 when, and only when, the move has added it.
	joined := make(chan error, 1)
	go func() {
		for {
			m, err := c.Hosts[other].SyncGetShardMembership(ctx, shardID)
			if err == nil && m.Observers[3] == c.Addrs[2] {
				joined <- c.Hosts[2].StartShard(nil, true, c.CreateFn(), config(3))
				return
			}
			select {
			case <-ctx.Done():
				joined <- ctx.Err()
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	result, err := NewRebalanceService(host(other)).ExecuteRebalance(ctx, plan)
	if err != nil || result.MovesCompleted != 1 || result.MovesFailed != 0 {
		t.Fatalf("ExecuteRebalance = (%+v, %v), want one completed move", result, err)
	}
	if err := <-joined; err != nil {
		t.Fatalf("StartShard(node 3): %v", err)
	}

	after := shardVoters(t, ctx, c.Hosts[other], shardID)
	want := []string{c.Addrs[other], c.Addrs[2]}
	slices.Sort(want)
	if !slices.Equal(after, want) {
		t.Fatalf("voters after = %v, want %v: as many as before, the source replaced by node 3", after, want)
	}

	// The moved shard still has its quorum, and node 3 its data.
	if err := NewKVService(host(other), shardID).Put(ctx, "k2", []byte("v2")); err != nil {
		t.Fatalf("Put after the move: %v", err)
	}
	c.WaitReadable(t, shardID, c.Hosts[2])
	got, err := c.Hosts[2].SyncRead(ctx, shardID, &statemachine.PrefixQuery{})
	if err != nil {
		t.Fatalf("SyncRead on node 3: %v", err)
	}
	if data, ok := got.(map[string][]byte); !ok || len(data) != 2 {
		t.Fatalf("node 3 holds %v, want both keys", got)
	}
}

// shardVoters returns the sorted addresses of shardID's voters, and fails if
// the shard has a member that is not one.
func shardVoters(t *testing.T, ctx context.Context, h *quicraft.Host, shardID uint64) []string {
	t.Helper()
	m, err := h.SyncGetShardMembership(ctx, shardID)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	if len(m.Observers) != 0 || len(m.Witnesses) != 0 {
		t.Fatalf("membership = %+v, want voters only", m)
	}
	var addrs []string
	for _, addr := range m.Nodes {
		addrs = append(addrs, addr)
	}
	slices.Sort(addrs)
	return addrs
}
