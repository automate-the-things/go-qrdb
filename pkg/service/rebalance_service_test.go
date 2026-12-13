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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// ---------------------------------------------------------------------------
// NewRebalanceService
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// GetShardStats: success
// ---------------------------------------------------------------------------

func TestRebalanceService_GetShardStats_ReturnsStats(t *testing.T) {
	host := &mockHost{
		getLeaderIDFn: func(shardID uint64) (uint64, bool, error) {
			return 2, true, nil
		},
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{
						ShardID:   1,
						ReplicaID: 1,
						Nodes: map[uint64]string{
							1: "127.0.0.1:9100",
							2: "127.0.0.1:9101",
							3: "127.0.0.1:9102",
						},
					},
				},
			}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{
				"key1": []byte("value1"),
				"key2": []byte("value2"),
			}, nil
		},
	}

	svc := NewRebalanceService(host)
	stats, err := svc.GetShardStats(context.Background(), 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.ShardID != 1 {
		t.Fatalf("expected ShardID 1, got %d", stats.ShardID)
	}
	if stats.KeyCount != 2 {
		t.Fatalf("expected KeyCount 2, got %d", stats.KeyCount)
	}
	if stats.ByteCount != 20 { // key1(4)+value1(6) + key2(4)+value2(6) = 20
		t.Fatalf("expected ByteCount 20, got %d", stats.ByteCount)
	}
	if stats.LeaderID != 2 {
		t.Fatalf("expected LeaderID 2, got %d", stats.LeaderID)
	}
	if stats.ReplicaCount != 3 {
		t.Fatalf("expected ReplicaCount 3, got %d", stats.ReplicaCount)
	}
}

// ---------------------------------------------------------------------------
// GetShardStats: error cases
// ---------------------------------------------------------------------------

func TestRebalanceService_GetShardStats_GetLeaderIDError(t *testing.T) {
	host := &mockHost{
		getLeaderIDFn: func(_ uint64) (uint64, bool, error) {
			return 0, false, errors.New("leader lookup failed")
		},
	}

	svc := NewRebalanceService(host)
	_, err := svc.GetShardStats(context.Background(), 99)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var sse *ShardStatsError
	if !errors.As(err, &sse) {
		t.Fatalf("expected ShardStatsError, got %T", err)
	}
	if sse.ShardID != 99 {
		t.Fatalf("expected ShardID 99 in error, got %d", sse.ShardID)
	}
}

func TestRebalanceService_GetShardStats_ShardNotLoaded(t *testing.T) {
	host := &mockHost{
		getLeaderIDFn: func(_ uint64) (uint64, bool, error) {
			return 1, true, nil
		},
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 999, Nodes: map[uint64]string{1: "addr"}},
				},
			}
		},
	}

	svc := NewRebalanceService(host)
	_, err := svc.GetShardStats(context.Background(), 1)
	if err == nil {
		t.Fatal("expected error for shard not loaded")
	}
	var sse *ShardStatsError
	if !errors.As(err, &sse) {
		t.Fatalf("expected ShardStatsError, got %T", err)
	}
}

func TestRebalanceService_GetShardStats_StaleReadError(t *testing.T) {
	host := &mockHost{
		getLeaderIDFn: func(_ uint64) (uint64, bool, error) {
			return 1, true, nil
		},
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, Nodes: map[uint64]string{1: "addr"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("read error")
		},
	}

	svc := NewRebalanceService(host)
	_, err := svc.GetShardStats(context.Background(), 1)
	if err == nil {
		t.Fatal("expected error from stale read failure")
	}
	var sse *ShardStatsError
	if !errors.As(err, &sse) {
		t.Fatalf("expected ShardStatsError, got %T", err)
	}
}

func TestRebalanceService_GetShardStats_EmptyData(t *testing.T) {
	host := &mockHost{
		getLeaderIDFn: func(_ uint64) (uint64, bool, error) {
			return 1, true, nil
		},
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, Nodes: map[uint64]string{1: "addr"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{}, nil
		},
	}

	svc := NewRebalanceService(host)
	stats, err := svc.GetShardStats(context.Background(), 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.KeyCount != 0 {
		t.Fatalf("expected KeyCount 0, got %d", stats.KeyCount)
	}
	if stats.ByteCount != 0 {
		t.Fatalf("expected ByteCount 0, got %d", stats.ByteCount)
	}
}

// ---------------------------------------------------------------------------
// CreateRebalancePlan: success
// ---------------------------------------------------------------------------

func TestRebalanceService_CreateRebalancePlan_SingleNodeNoop(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, Nodes: map[uint64]string{1: "node1:9100"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{"k": []byte("v")}, nil
		},
	}

	svc := NewRebalanceService(host)
	plan, err := svc.CreateRebalancePlan(context.Background(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(plan.Moves) != 0 {
		t.Fatalf("expected 0 moves for single node, got %d", len(plan.Moves))
	}
}

func TestRebalanceService_CreateRebalancePlan_NilOpts(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{}, nil
		},
	}

	svc := NewRebalanceService(host)
	plan, err := svc.CreateRebalancePlan(context.Background(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if plan == nil {
		t.Fatal("expected non-nil plan")
	}
}

func TestRebalanceService_CreateRebalancePlan_MaxMoves(t *testing.T) {
	host := newMultiNodeHost()

	svc := NewRebalanceService(host)
	plan, err := svc.CreateRebalancePlan(context.Background(), &RebalancePlanOptions{
		MaxMoves: 1,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(plan.Moves) > 1 {
		t.Fatalf("expected at most 1 move with MaxMoves=1, got %d", len(plan.Moves))
	}
}

// ---------------------------------------------------------------------------
// CreateRebalancePlan: error cases
// ---------------------------------------------------------------------------

func TestRebalanceService_CreateRebalancePlan_SkipsAShardWhoseStaleReadIsNotAMap(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, Nodes: map[uint64]string{1: "node1"}},
					{ShardID: 2, Nodes: map[uint64]string{2: "node2"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, shardID uint64, _ interface{}) (interface{}, error) {
			// Return non-map type to exercise the type assertion failure path.
			return "not a map", nil
		},
	}

	svc := NewRebalanceService(host)
	plan, err := svc.CreateRebalancePlan(context.Background(), &RebalancePlanOptions{})
	// This should succeed since the stale read failure is gracefully handled
	// in GetImbalanceReport (it continues on error).
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if plan == nil {
		t.Fatal("expected non-nil plan even with read errors")
	}
}

// TestRebalanceService_CreateRebalancePlan_HonoursServingSet: n1 is
// overloaded and n3 the only underloaded node. Shard 101 belongs to the
// isolated tenant "iso" whose serving set is {n1, n2}, so the plan must not
// propose moving it to n3 and names the skipped move with its reason; the
// shared tenant's shard 102 still moves to n3.
func TestRebalanceService_CreateRebalancePlan_HonoursServingSet(t *testing.T) {
	store, _ := servingSetStore(t)
	ctx := context.Background()
	shared := &placement.Placement{TenantID: "shared", DatabaseID: "shared-orders-id", Database: "orders", ShardID: 102, RF: 1, LeaderReplicaID: 1,
		Replicas: []placement.Replica{{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1"}}}
	if err := store.Put(ctx, shared); err != nil {
		t.Fatalf("Put shared: %v", err)
	}
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 101, IsLeader: true, Nodes: map[uint64]string{1: "n1"}},
					{ShardID: 102, IsLeader: true, Nodes: map[uint64]string{1: "n1"}},
					{ShardID: 103, IsLeader: true, Nodes: map[uint64]string{1: "n1"}},
					{ShardID: 104, IsLeader: true, Nodes: map[uint64]string{3: "n3"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, shardID uint64, _ interface{}) (interface{}, error) {
			if shardID == 104 {
				return map[string][]byte{"k": []byte("v")}, nil
			}
			return map[string][]byte{"key1": []byte("value-data-that-is-large-enough-to-move")}, nil
		},
	}
	svc := NewRebalanceService(host).(*RebalanceService)
	svc.placementStore = store

	plan, err := svc.CreateRebalancePlan(ctx, &RebalancePlanOptions{})
	if err != nil {
		t.Fatalf("CreateRebalancePlan: %v", err)
	}
	sharedMoved := false
	for _, m := range plan.Moves {
		if m.ShardID == 101 {
			t.Fatalf("plan moves isolated shard 101 to %s, outside its serving set", m.ToNode)
		}
		if m.ShardID == 102 && m.ToNode == "n3" {
			sharedMoved = true
		}
	}
	if !sharedMoved {
		t.Fatalf("plan moves = %+v, want shared shard 102 moved to n3", plan.Moves)
	}
	if len(plan.Skipped) != 1 {
		t.Fatalf("plan skipped = %+v, want one skipped move", plan.Skipped)
	}
	sk := plan.Skipped[0]
	var sme *ServingSetMoveError
	if sk.ShardID != 101 || sk.FromNode != "n1" || sk.ToNode != "n3" || !errors.As(sk.Err, &sme) || sk.Reason == "" {
		t.Fatalf("skipped = %+v, want shard 101 n1->n3 refused with *ServingSetMoveError", sk)
	}
	if sme.TenantID != "iso" || sme.ShardID != 101 || sme.DatabaseID == "" || sme.Node != "n3" {
		t.Fatalf("ServingSetMoveError = %+v", sme)
	}
	// The plan is platform-scoped: neither the reason, the error text every
	// transport encodes, nor the JSON MCP marshals carries the tenant's
	// database name.
	wire, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("marshal plan: %v", err)
	}
	for what, text := range map[string]string{"reason": sk.Reason, "error": sk.Err.Error(), "json": string(wire)} {
		// The fixture's opaque id ("orders-id") embeds the name; strip it.
		if strings.Contains(strings.ReplaceAll(text, sme.DatabaseID, ""), "orders") {
			t.Fatalf("skipped move %s %q names the tenant's database", what, text)
		}
	}
	if !strings.Contains(sk.Reason, sme.DatabaseID) {
		t.Fatalf("reason %q does not carry the opaque database id %q", sk.Reason, sme.DatabaseID)
	}
}

// TestRebalanceService_CreateRebalancePlan_NeverMovesAHomeGroup is #1517
// Codex finding 3: a tenant's home group spans the cluster, so a plan over
// an overloaded node holding a home-group replica proposes no move of it
// and lists the skip with *HomeGroupMoveError, while an ordinary shard on
// the same node still moves.
func TestRebalanceService_CreateRebalancePlan_NeverMovesAHomeGroup(t *testing.T) {
	store, _ := servingSetStore(t)
	ctx := context.Background()
	for _, p := range []*placement.Placement{
		{TenantID: "shared", DatabaseID: "shared-home-id", Database: database.TenantHomeName, ShardID: 105, RF: 1, LeaderReplicaID: 1,
			Replicas: []placement.Replica{{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1"}}},
		{TenantID: "shared", DatabaseID: "shared-orders-id", Database: "orders", ShardID: 102, RF: 1, LeaderReplicaID: 1,
			Replicas: []placement.Replica{{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1"}}},
	} {
		if err := store.Put(ctx, p); err != nil {
			t.Fatalf("Put %s: %v", p.Database, err)
		}
	}
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 105, IsLeader: true, Nodes: map[uint64]string{1: "n1"}},
					{ShardID: 102, IsLeader: true, Nodes: map[uint64]string{1: "n1"}},
					{ShardID: 103, IsLeader: true, Nodes: map[uint64]string{1: "n1"}},
					{ShardID: 104, IsLeader: true, Nodes: map[uint64]string{3: "n3"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, shardID uint64, _ interface{}) (interface{}, error) {
			if shardID == 104 {
				return map[string][]byte{"k": []byte("v")}, nil
			}
			return map[string][]byte{"key1": []byte("value-data-that-is-large-enough-to-move")}, nil
		},
	}
	svc := NewRebalanceService(host).(*RebalanceService)
	svc.placementStore = store

	plan, err := svc.CreateRebalancePlan(ctx, &RebalancePlanOptions{})
	if err != nil {
		t.Fatalf("CreateRebalancePlan: %v", err)
	}
	sharedMoved := false
	for _, m := range plan.Moves {
		if m.ShardID == 105 {
			t.Fatalf("plan moves home group shard 105 to %s", m.ToNode)
		}
		if m.ShardID == 102 {
			sharedMoved = true
		}
	}
	if !sharedMoved {
		t.Fatalf("plan moves = %+v, want shard 102 moved", plan.Moves)
	}
	var found bool
	for _, sk := range plan.Skipped {
		var herr *HomeGroupMoveError
		if sk.ShardID != 105 {
			continue
		}
		found = true
		if sk.FromNode != "n1" || !errors.As(sk.Err, &herr) || sk.Reason == "" {
			t.Fatalf("skipped = %+v, want shard 105 from n1 refused with *HomeGroupMoveError", sk)
		}
		if herr.TenantID != "shared" || herr.ShardID != 105 {
			t.Fatalf("HomeGroupMoveError = %+v", herr)
		}
		if want := "rebalance: tenant shared home group shard 105 is not moved; it spans the cluster"; herr.Error() != want {
			t.Fatalf("Error() = %q, want %q", herr.Error(), want)
		}
	}
	if !found {
		t.Fatalf("plan skipped = %+v, want the home group shard 105 listed", plan.Skipped)
	}
}

// ---------------------------------------------------------------------------
// ExecuteRebalance: success
// ---------------------------------------------------------------------------

func TestRebalanceService_ExecuteRebalance_EmptyPlan(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{}, nil
		},
	}

	svc := NewRebalanceService(host)
	result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.MovesCompleted != 0 {
		t.Fatalf("expected 0 completed moves, got %d", result.MovesCompleted)
	}
	if result.MovesFailed != 0 {
		t.Fatalf("expected 0 failed moves, got %d", result.MovesFailed)
	}
}

func TestRebalanceService_ExecuteRebalance_SuccessfulMove(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{
						ShardID: testGenericShard,
						Nodes: map[uint64]string{
							1: "node1:9100",
						},
					},
				},
			}
		},
		requestAddNodeFn: func(_ context.Context, _ uint64, _ uint64, _ string) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{}, nil
		},
	}

	svc := NewRebalanceService(host)
	plan := &RebalancePlanResult{
		Moves: []RebalanceMovePlan{
			{
				ShardID:        testGenericShard,
				FromNode:       "node1:9100",
				ToNode:         "node2:9100",
				EstimatedBytes: 1024,
			},
		},
		CurrentImbalance: 0.5,
	}

	result, err := svc.ExecuteRebalance(context.Background(), plan)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.MovesCompleted != 1 {
		t.Fatalf("expected 1 completed move, got %d", result.MovesCompleted)
	}
	if result.MovesFailed != 0 {
		t.Fatalf("expected 0 failed moves, got %d", result.MovesFailed)
	}
}

// ---------------------------------------------------------------------------
// ExecuteRebalance: error cases
// ---------------------------------------------------------------------------

func TestRebalanceService_ExecuteRebalance_NilPlan(t *testing.T) {
	svc := NewRebalanceService(&mockHost{})
	_, err := svc.ExecuteRebalance(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error for nil plan")
	}
	var ree *RebalanceExecuteError
	if !errors.As(err, &ree) {
		t.Fatalf("expected RebalanceExecuteError, got %T", err)
	}
}

func TestRebalanceService_ExecuteRebalance_ShardNotFound(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 999, Nodes: map[uint64]string{1: "addr"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{}, nil
		},
	}

	svc := NewRebalanceService(host)
	plan := &RebalancePlanResult{
		Moves: []RebalanceMovePlan{
			{ShardID: testGenericShard, FromNode: "a", ToNode: "b"},
		},
	}

	result, err := svc.ExecuteRebalance(context.Background(), plan)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.MovesFailed != 1 {
		t.Fatalf("expected 1 failed move for missing shard, got %d", result.MovesFailed)
	}
}

func TestRebalanceService_ExecuteRebalance_AddNodeError(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: testGenericShard, Nodes: map[uint64]string{1: "addr"}},
				},
			}
		},
		requestAddNodeFn: func(_ context.Context, _ uint64, _ uint64, _ string) (*quicraft.RequestState, error) {
			return nil, errors.New("add node failed")
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{}, nil
		},
	}

	svc := NewRebalanceService(host)
	plan := &RebalancePlanResult{
		Moves: []RebalanceMovePlan{
			{ShardID: testGenericShard, FromNode: "a", ToNode: "b"},
		},
	}

	result, err := svc.ExecuteRebalance(context.Background(), plan)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.MovesFailed != 1 {
		t.Fatalf("expected 1 failed move, got %d", result.MovesFailed)
	}
	if result.MovesCompleted != 0 {
		t.Fatalf("expected 0 completed moves, got %d", result.MovesCompleted)
	}
	// A generic shard move has no dedicated-group phase, so Step stays empty
	// while the cause is still reported.
	if len(result.Failures) != 1 || result.Failures[0].ShardID != testGenericShard ||
		result.Failures[0].Step != "" || !strings.Contains(result.Failures[0].Error, "add node failed") {
		t.Fatalf("failures = %+v, want one generic entry carrying the cause", result.Failures)
	}
}

// ---------------------------------------------------------------------------
// GetImbalanceReport: success
// ---------------------------------------------------------------------------

func TestRebalanceService_GetImbalanceReport_EmptyCluster(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{}
		},
	}

	svc := NewRebalanceService(host)
	report, err := svc.GetImbalanceReport(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(report.Nodes) != 0 {
		t.Fatalf("expected 0 nodes, got %d", len(report.Nodes))
	}
	if report.ImbalanceScore != 0 {
		t.Fatalf("expected 0 imbalance score, got %f", report.ImbalanceScore)
	}
}

func TestRebalanceService_GetImbalanceReport_BalancedCluster(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, IsLeader: true, Nodes: map[uint64]string{1: "node1:9100"}},
					{ShardID: 2, IsLeader: true, Nodes: map[uint64]string{2: "node2:9100"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			// Same data size for both shards.
			return map[string][]byte{
				"key": []byte("value"),
			}, nil
		},
	}

	svc := NewRebalanceService(host)
	report, err := svc.GetImbalanceReport(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(report.Nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(report.Nodes))
	}
	if report.ImbalanceScore != 0 {
		t.Fatalf("expected 0 imbalance for balanced cluster, got %f", report.ImbalanceScore)
	}
	if len(report.Hotspots) != 0 {
		t.Fatalf("expected 0 hotspots for balanced cluster, got %d", len(report.Hotspots))
	}
}

func TestRebalanceService_GetImbalanceReport_ImbalancedCluster(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, IsLeader: true, Nodes: map[uint64]string{1: "node1:9100"}},
					{ShardID: 2, IsLeader: false, Nodes: map[uint64]string{2: "node2:9100"}},
					{ShardID: 3, IsLeader: false, Nodes: map[uint64]string{1: "node1:9100"}},
					{ShardID: 4, IsLeader: false, Nodes: map[uint64]string{1: "node1:9100"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, shardID uint64, _ interface{}) (interface{}, error) {
			if shardID == 2 {
				return map[string][]byte{"small": []byte("s")}, nil
			}
			return map[string][]byte{
				"key1": []byte("value-that-is-much-longer"),
				"key2": []byte("another-long-value-here"),
				"key3": []byte("yet-another-value-data"),
			}, nil
		},
	}

	svc := NewRebalanceService(host)
	report, err := svc.GetImbalanceReport(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.ImbalanceScore <= 0 {
		t.Fatalf("expected positive imbalance score for imbalanced cluster, got %f", report.ImbalanceScore)
	}
}

func TestRebalanceService_GetImbalanceReport_NodesSortedByAddress(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, Nodes: map[uint64]string{1: "c-node:9100"}},
					{ShardID: 2, Nodes: map[uint64]string{2: "a-node:9100"}},
					{ShardID: 3, Nodes: map[uint64]string{3: "b-node:9100"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{}, nil
		},
	}

	svc := NewRebalanceService(host)
	report, err := svc.GetImbalanceReport(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(report.Nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(report.Nodes))
	}
	if report.Nodes[0].Address != "a-node:9100" {
		t.Fatalf("expected first node a-node:9100, got %s", report.Nodes[0].Address)
	}
	if report.Nodes[1].Address != "b-node:9100" {
		t.Fatalf("expected second node b-node:9100, got %s", report.Nodes[1].Address)
	}
	if report.Nodes[2].Address != "c-node:9100" {
		t.Fatalf("expected third node c-node:9100, got %s", report.Nodes[2].Address)
	}
}

// ---------------------------------------------------------------------------
// calculateImbalanceScore
// ---------------------------------------------------------------------------

func TestCalculateImbalanceScore_SingleNode(t *testing.T) {
	nodes := []NodeLoadInfo{{TotalBytes: 1000}}
	score := calculateImbalanceScore(nodes)
	if score != 0.0 {
		t.Fatalf("expected 0.0 for single node, got %f", score)
	}
}

func TestCalculateImbalanceScore_PerfectlyBalanced(t *testing.T) {
	nodes := []NodeLoadInfo{
		{TotalBytes: 1000},
		{TotalBytes: 1000},
		{TotalBytes: 1000},
	}
	score := calculateImbalanceScore(nodes)
	if score != 0.0 {
		t.Fatalf("expected 0.0 for perfectly balanced, got %f", score)
	}
}

func TestCalculateImbalanceScore_ZeroBytes(t *testing.T) {
	nodes := []NodeLoadInfo{
		{TotalBytes: 0},
		{TotalBytes: 0},
	}
	score := calculateImbalanceScore(nodes)
	if score != 0.0 {
		t.Fatalf("expected 0.0 for zero bytes, got %f", score)
	}
}

func TestCalculateImbalanceScore_Imbalanced(t *testing.T) {
	nodes := []NodeLoadInfo{
		{TotalBytes: 10000},
		{TotalBytes: 100},
	}
	score := calculateImbalanceScore(nodes)
	if score <= 0 {
		t.Fatalf("expected positive score for imbalanced nodes, got %f", score)
	}
}

// ---------------------------------------------------------------------------
// identifyHotspots
// ---------------------------------------------------------------------------

func TestIdentifyHotspots_SingleNode(t *testing.T) {
	nodes := []NodeLoadInfo{{NodeID: "n1", TotalBytes: 5000}}
	hotspots := identifyHotspots(nodes)
	if len(hotspots) != 0 {
		t.Fatalf("expected no hotspots for single node, got %d", len(hotspots))
	}
}

func TestIdentifyHotspots_NoHotspotsWhenBalanced(t *testing.T) {
	nodes := []NodeLoadInfo{
		{NodeID: "n1", TotalBytes: 1000},
		{NodeID: "n2", TotalBytes: 1000},
		{NodeID: "n3", TotalBytes: 1000},
	}
	hotspots := identifyHotspots(nodes)
	if len(hotspots) != 0 {
		t.Fatalf("expected no hotspots when balanced, got %v", hotspots)
	}
}

func TestIdentifyHotspots_DetectsHotspot(t *testing.T) {
	nodes := []NodeLoadInfo{
		{NodeID: "n1", TotalBytes: 100000},
		{NodeID: "n2", TotalBytes: 100},
		{NodeID: "n3", TotalBytes: 100},
		{NodeID: "n4", TotalBytes: 100},
		{NodeID: "n5", TotalBytes: 100},
	}
	hotspots := identifyHotspots(nodes)
	if len(hotspots) != 1 {
		t.Fatalf("expected 1 hotspot, got %d: %v", len(hotspots), hotspots)
	}
	if hotspots[0] != "n1" {
		t.Fatalf("expected hotspot n1, got %s", hotspots[0])
	}
}

// ---------------------------------------------------------------------------
// Error types
// ---------------------------------------------------------------------------

func TestRebalanceErrors_ShardStatsError(t *testing.T) {
	err := &ShardStatsError{ShardID: 42, Err: errors.New("test")}
	if err.Error() != "service: get shard stats 42 failed: test" {
		t.Fatalf("unexpected error message: %s", err.Error())
	}
	if err.Unwrap().Error() != "test" {
		t.Fatal("Unwrap did not return underlying error")
	}
}

func TestRebalanceErrors_RebalancePlanError(t *testing.T) {
	err := &RebalancePlanError{Err: errors.New("plan failed")}
	if err.Error() != "service: create rebalance plan failed: plan failed" {
		t.Fatalf("unexpected error message: %s", err.Error())
	}
	if err.Unwrap().Error() != "plan failed" {
		t.Fatal("Unwrap did not return underlying error")
	}
}

func TestRebalanceErrors_RebalanceExecuteError(t *testing.T) {
	err := &RebalanceExecuteError{Err: errors.New("exec failed")}
	if err.Error() != "service: execute rebalance failed: exec failed" {
		t.Fatalf("unexpected error message: %s", err.Error())
	}
	if err.Unwrap().Error() != "exec failed" {
		t.Fatal("Unwrap did not return underlying error")
	}
}

// ---------------------------------------------------------------------------
// formatUint64 helper
// ---------------------------------------------------------------------------

func TestFormatUint64_Zero(t *testing.T) {
	if formatUint64(0) != "0" {
		t.Fatalf("expected '0', got '%s'", formatUint64(0))
	}
}

func TestFormatUint64_Positive(t *testing.T) {
	if formatUint64(12345) != "12345" {
		t.Fatalf("expected '12345', got '%s'", formatUint64(12345))
	}
}

func TestFormatUint64_Large(t *testing.T) {
	if formatUint64(18446744073709551615) != "18446744073709551615" {
		t.Fatalf("expected max uint64, got '%s'", formatUint64(18446744073709551615))
	}
}

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

// newMultiNodeHost creates a mockHost simulating a multi-node cluster
// with an imbalanced shard distribution.
func newMultiNodeHost() *mockHost {
	return &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, IsLeader: true, Nodes: map[uint64]string{1: "node1:9100"}},
					{ShardID: 2, IsLeader: false, Nodes: map[uint64]string{1: "node1:9100"}},
					{ShardID: 3, IsLeader: false, Nodes: map[uint64]string{1: "node1:9100"}},
					{ShardID: 4, IsLeader: false, Nodes: map[uint64]string{2: "node2:9100"}},
				},
			}
		},
		staleReadFn: func(_ context.Context, shardID uint64, _ interface{}) (interface{}, error) {
			if shardID == 4 {
				return map[string][]byte{"k": []byte("v")}, nil
			}
			return map[string][]byte{
				"key1": []byte("value-data-that-is-large"),
				"key2": []byte("another-value-data-here"),
			}, nil
		},
	}
}

// testGenericShard is a non-dedicated shard other than the system shard: the
// kind a generic rebalance move adds a replica of.
const testGenericShard = 2

// rebalanceLog captures a RebalanceService's log output.
func rebalanceLog(svc RebalanceServicer) *bytes.Buffer {
	var buf bytes.Buffer
	svc.(*RebalanceService).logger = slog.New(slog.NewTextHandler(&buf, nil))
	return &buf
}

// genericMoveHost is a clustered host (it has a transport, so identities are
// required) whose system shard names node1, node2 and node3 with committed
// identities, and whose generic shard has a voter on node1, an observer on
// node3, a witness on node4 and a removed replica 7.
func genericMoveHost() *mockHost {
	return &mockHost{
		nodeIdentity: identityOne,
		memberships: map[uint64]*quicraft.Membership{
			shard.ShardKV: {
				Nodes:      map[uint64]string{1: "node1:9100", 2: "node2:9100"},
				Identities: map[uint64]string{1: identityOne, 2: identityTwo},
			},
			testGenericShard: {
				Nodes:     map[uint64]string{1: "node1:9100"},
				Observers: map[uint64]string{2: "node3:9100"},
				Witnesses: map[uint64]string{3: "node4:9100"},
				Removed:   map[uint64]struct{}{7: {}},
			},
		},
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{ShardInfoList: []quicraft.ShardInfo{
				{ShardID: shard.ShardKV, Nodes: map[uint64]string{1: "node1:9100", 2: "node2:9100"}},
				{ShardID: testGenericShard, Nodes: map[uint64]string{1: "node1:9100"}},
			}}
		},
		requestAddNodeFn: func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
		staleReadFn: func(context.Context, uint64, interface{}) (interface{}, error) {
			return map[string][]byte{}, nil
		},
	}
}

// TestRebalanceService_ExecuteRebalance_GenericMoveCommitsHostIdentity pins
// that on a clustered host a generic move commits the identity the system
// shard committed for the destination host, found by its address.
func TestRebalanceService_ExecuteRebalance_GenericMoveCommitsHostIdentity(t *testing.T) {
	host := genericMoveHost()
	svc := NewRebalanceService(host)
	result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{Moves: []RebalanceMovePlan{
		{ShardID: testGenericShard, FromNode: "node1:9100", ToNode: "node2:9100"},
	}})
	if err != nil || result.MovesCompleted != 1 || result.MovesFailed != 0 {
		t.Fatalf("ExecuteRebalance = (%+v, %v), want one completed move", result, err)
	}
	if len(host.addedIdentities) != 1 || host.addedIdentities[0] != identityTwo {
		t.Fatalf("committed identities %v, want [%q] (node2's)", host.addedIdentities, identityTwo)
	}
	if len(host.addedReplicaIDs) != 1 || host.addedReplicaIDs[0] != 8 {
		t.Fatalf("added replica IDs %v, want [8]: past every voter, observer, witness and removed ID", host.addedReplicaIDs)
	}
}

// TestRebalanceService_ExecuteRebalance_RefusalsAreTypedAndLogged pins every
// refusal of the generic path: nothing is proposed, the move counts as
// failed, and the typed refusal is logged.
func TestRebalanceService_ExecuteRebalance_RefusalsAreTypedAndLogged(t *testing.T) {
	for _, tc := range []struct {
		name    string
		move    RebalanceMovePlan
		wantErr any
		inLog   string
	}{
		{
			name:    "system shard",
			move:    RebalanceMovePlan{ShardID: shard.ShardKV, FromNode: "node1:9100", ToNode: "node2:9100"},
			wantErr: new(*RebalanceSystemShardMoveError),
			inLog:   "every cluster host already hosts it",
		},
		{
			name:    "destination already hosts the shard",
			move:    RebalanceMovePlan{ShardID: testGenericShard, FromNode: "node2:9100", ToNode: "node1:9100"},
			wantErr: new(*RebalanceTargetHostsReplicaError),
			inLog:   "already hosts a replica",
		},
		{
			name:    "destination already hosts the shard as an observer",
			move:    RebalanceMovePlan{ShardID: testGenericShard, FromNode: "node1:9100", ToNode: "node3:9100"},
			wantErr: new(*RebalanceTargetHostsReplicaError),
			inLog:   "already hosts a replica",
		},
		{
			name:    "destination already hosts the shard as a witness",
			move:    RebalanceMovePlan{ShardID: testGenericShard, FromNode: "node1:9100", ToNode: "node4:9100"},
			wantErr: new(*RebalanceTargetHostsReplicaError),
			inLog:   "already hosts a replica",
		},
		{
			name:    "destination with no committed identity",
			move:    RebalanceMovePlan{ShardID: testGenericShard, FromNode: "node1:9100", ToNode: "node5:9100"},
			wantErr: new(*MemberIdentityError),
			inLog:   "qrdbd node-identity --cert",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := genericMoveHost()
			svc := NewRebalanceService(host)
			logs := rebalanceLog(svc)

			err := svc.(*RebalanceService).moveGenericShard(context.Background(),
				host.NodeHostInfo(quicraft.NodeHostInfoOption{}), tc.move)
			if !errors.As(err, tc.wantErr) {
				t.Fatalf("moveGenericShard = %v, want %T", err, tc.wantErr)
			}

			result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{Moves: []RebalanceMovePlan{tc.move}})
			if err != nil || result.MovesFailed != 1 || result.MovesCompleted != 0 {
				t.Fatalf("ExecuteRebalance = (%+v, %v), want one failed move", result, err)
			}
			if len(host.addedIdentities) != 0 {
				t.Fatalf("a refused move must propose nothing, proposed %v", host.addedIdentities)
			}
			if !strings.Contains(logs.String(), "rebalance: move refused") || !strings.Contains(logs.String(), tc.inLog) {
				t.Fatalf("the refusal must be logged with its cause, log = %q", logs.String())
			}
		})
	}
}

// TestRebalanceService_MoveGenericShard_RefusedWithJoinAttestationGate: with
// a join-attestation gate set, a generic MOVE's destination carries no
// attestation, so the move is refused as missing one and nothing is proposed.
func TestRebalanceService_MoveGenericShard_RefusedWithJoinAttestationGate(t *testing.T) {
	host := genericMoveHost()
	svc := NewRebalanceService(host, WithRebalanceJoinAttestation(mustJoinGate(t, cluster.JoinAttestationConfig{}))).(*RebalanceService)
	err := svc.moveGenericShard(context.Background(), host.NodeHostInfo(quicraft.NodeHostInfoOption{}),
		RebalanceMovePlan{ShardID: testGenericShard, FromNode: "node1:9100", ToNode: "node2:9100"})
	requireJoinReason(t, err, cluster.JoinAttestationMissing)
	if len(host.addedIdentities) != 0 || len(host.addedReplicaIDs) != 0 {
		t.Fatalf("a refused move must propose nothing, proposed %v %v", host.addedIdentities, host.addedReplicaIDs)
	}
}

// TestMoveTenantGroupShard_JoinGateRefusesBeforeLeaderTransfer checks that a
// gated MOVE whose source is the local leader is refused before Step 0
// transfers leadership away: the destination would be refused anyway, so a
// transfer would only move leadership for a MOVE that never runs.
func TestMoveTenantGroupShard_JoinGateRefusesBeforeLeaderTransfer(t *testing.T) {
	gate, err := cluster.NewJoinAttestationGate(cluster.JoinAttestationConfig{})
	if err != nil {
		t.Fatalf("NewJoinAttestationGate: %v", err)
	}
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)
	host := &fakeRaftHost{leaderID: 1, leaderOK: true}
	svc := &RebalanceService{
		host:            hostForMove(t),
		placementStore:  store,
		selfNodeID:      "node-a:9100",
		raftHost:        host,
		joinAttestation: gate,
		logger:          testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err = svc.moveTenantGroupShard(context.Background(), move, p)
	var jerr *cluster.JoinAttestationError
	if !errors.As(err, &jerr) || jerr.Reason != cluster.JoinAttestationMissing {
		t.Fatalf("gated MOVE = %v, want *cluster.JoinAttestationError (missing)", err)
	}
	var nle *NotLeaderError
	if errors.As(err, &nle) {
		t.Fatalf("gated MOVE routed to a leader (%v); want the gate's refusal first", err)
	}
	if len(host.transferCalls) != 0 {
		t.Errorf("RequestLeaderTransfer called %d times on a gated MOVE, want 0", len(host.transferCalls))
	}
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
		t.Error("a gated MOVE made a membership change")
	}
}

// TestRebalanceService_MoveGenericShard_UnreadableMembership pins that a
// membership that cannot be read refuses the move instead of guessing which
// replica IDs are free.
func TestRebalanceService_MoveGenericShard_UnreadableMembership(t *testing.T) {
	host := genericMoveHost()
	host.membershipErr = errors.New("no leader")
	svc := NewRebalanceService(host).(*RebalanceService)
	err := svc.moveGenericShard(context.Background(), host.NodeHostInfo(quicraft.NodeHostInfoOption{}),
		RebalanceMovePlan{ShardID: testGenericShard, FromNode: "node1:9100", ToNode: "node2:9100"})
	var readErr *cluster.MembershipReadError
	if !errors.As(err, &readErr) || readErr.ShardID != testGenericShard {
		t.Fatalf("moveGenericShard = %v, want *cluster.MembershipReadError for shard %d", err, testGenericShard)
	}
	if len(host.addedIdentities) != 0 {
		t.Fatalf("an unreadable membership must propose nothing, proposed %v", host.addedIdentities)
	}
}

// TestScaleForTenant_ScaleUp_MoveFence_RefusesMovingTenant: scale-up of a
// tenant with a volume pool move journal is refused before any placement
// write or membership change (round 3 P1 2).
func TestScaleForTenant_ScaleUp_MoveFence_RefusesMovingTenant(t *testing.T) {
	t.Parallel()

	host := &fakeRaftHost{leaderOK: true}
	svc, store, _ := newScaleDatabaseService(t, healthyNodes("n1", "n2", "n3", "n4", "n5"),
		&quota.Quotas{MaxReplicasPerGroup: 10, MaxTotalReplicas: 100}, host)
	createScaleDB(t, svc, "db1", 2)
	fence := &movingFence{refuseFrom: 1}
	svc.moveFence = fence.fence

	_, err := svc.ScaleForTenant(scaleCtx(), "db1", 5)
	var moving *volume.TenantMovingReplicaError
	if !errors.As(err, &moving) {
		t.Fatalf("ScaleForTenant = %v, want *volume.TenantMovingReplicaError", err)
	}
	if len(host.observerCalls) != 0 {
		t.Fatalf("AddObserver called %d times, want 0", len(host.observerCalls))
	}
	p, gerr := store.GetByName(scaleCtx(), scaleTenantID, "db1")
	if gerr != nil {
		t.Fatalf("placement Get: %v", gerr)
	}
	if p.RF != 2 || len(p.Replicas) != 2 {
		t.Fatalf("placement RF=%d replicas=%d, want 2/2", p.RF, len(p.Replicas))
	}
}

// TestScaleForTenant_ScaleUp_MoveFence_AdmittedMidLoopStops: a move admitted
// after the first add refuses the remaining adds.
func TestScaleForTenant_ScaleUp_MoveFence_AdmittedMidLoopStops(t *testing.T) {
	t.Parallel()

	host := &fakeRaftHost{leaderOK: true}
	svc, _, _ := newScaleDatabaseService(t, healthyNodes("n1", "n2", "n3", "n4", "n5"),
		&quota.Quotas{MaxReplicasPerGroup: 10, MaxTotalReplicas: 100}, host)
	createScaleDB(t, svc, "db1", 2)
	fence := &movingFence{refuseFrom: 3}
	svc.moveFence = fence.fence

	_, err := svc.ScaleForTenant(scaleCtx(), "db1", 5)
	var moving *volume.TenantMovingReplicaError
	if !errors.As(err, &moving) {
		t.Fatalf("ScaleForTenant = %v, want *volume.TenantMovingReplicaError", err)
	}
	if len(host.observerCalls) != 1 {
		t.Fatalf("AddObserver called %d times, want 1", len(host.observerCalls))
	}
}

// TestRebalanceSkippedMove_JSONCarriesReasonNotErr: a transport that encodes
// the plan whole (MCP) carries the refusal's text in Reason and never the
// error value itself.
func TestRebalanceSkippedMove_JSONCarriesReasonNotErr(t *testing.T) {
	refusal := errors.New("destination is outside the tenant serving set")
	plan := RebalancePlanResult{Skipped: []RebalanceSkippedMove{{
		ShardID: 7, FromNode: "a", ToNode: "b", Reason: refusal.Error(), Err: refusal,
	}}}
	out, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var decoded struct {
		Skipped []map[string]any
	}
	if err := json.Unmarshal(out, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if len(decoded.Skipped) != 1 {
		t.Fatalf("skipped = %s, want one entry", out)
	}
	got := decoded.Skipped[0]
	if _, ok := got["Err"]; ok {
		t.Fatalf("skipped entry carries Err on the wire: %s", out)
	}
	if reason, _ := got["Reason"].(string); !strings.Contains(reason, "serving set") {
		t.Fatalf("skipped Reason = %v, want the refusal text", got["Reason"])
	}
}
