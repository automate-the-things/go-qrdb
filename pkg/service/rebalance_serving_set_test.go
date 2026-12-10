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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// servingSetOnly admits only the listed raft addresses for tenant acme and
// refuses any other with the serving-set typed error.
func servingSetOnly(addrs ...string) placement.ReplicaFilter {
	return func(tenantID string, _ uint64, raftAddr string) error {
		for _, a := range addrs {
			if a == raftAddr {
				return nil
			}
		}
		return &placement.NodeRefusedError{TenantID: tenantID, NodeID: raftAddr, Reason: placement.NodeRefusalNotInSet}
	}
}

// TestMoveTenantGroupShard_ServingSet_RefusesDestination proves the
// dedicated-tenant MOVE refuses a destination outside the tenant's serving
// set with the typed refusal, before any membership or placement change.
func TestMoveTenantGroupShard_ServingSet_RefusesDestination(t *testing.T) {
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		replicaFilter:  servingSetOnly("node-a:9100", "node-b:9100"),
		logger:         testLogger(),
	}

	move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
	err := svc.moveTenantGroupShard(context.Background(), move, p)
	var refused *placement.NodeRefusedError
	if !errors.As(err, &refused) || refused.Reason != placement.NodeRefusalNotInSet || refused.NodeID != "node-c:9100" {
		t.Fatalf("moveTenantGroupShard = %v, want *placement.NodeRefusedError not-in-set for node-c:9100", err)
	}
	var rme *RebalanceMoveError
	if !errors.As(err, &rme) || rme.Step != "serving-set" {
		t.Fatalf("moveTenantGroupShard = %v, want a RebalanceMoveError at step serving-set", err)
	}
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
		t.Fatalf("membership changed: %d adds, %d removes; want none", len(host.observerCalls), len(host.removeCalls))
	}
	current, gerr := store.Get(context.Background(), p.TenantID, p.Database)
	if gerr != nil {
		t.Fatalf("store.Get: %v", gerr)
	}
	if _, ok := findReplicaByAddr(current, "node-c:9100"); ok || len(current.Replicas) != len(p.Replicas) {
		t.Fatalf("placement written: %d replicas, want %d and no node-c:9100", len(current.Replicas), len(p.Replicas))
	}
}

// TestExecuteRebalance_ServingSet_NoPlacementTableRefusesPlan proves the
// generic path cannot carry a tenant's group around the filter: with a
// serving-set filter installed and no placement table, the plan is refused
// before any move.
func TestExecuteRebalance_ServingSet_NoPlacementTableRefusesPlan(t *testing.T) {
	svc, ok := NewRebalanceService(hostForMove(t), WithRebalanceReplicaFilter(servingSetOnly())).(*RebalanceService)
	if !ok {
		t.Fatal("NewRebalanceService did not return *RebalanceService")
	}
	if svc.replicaFilter == nil {
		t.Fatal("replicaFilter not set by WithRebalanceReplicaFilter")
	}
	plan := &RebalancePlanResult{Moves: []RebalanceMovePlan{{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}}}
	res, err := svc.ExecuteRebalance(context.Background(), plan)
	var noTable *RebalanceNoPlacementTableError
	if !errors.As(err, &noTable) || res != nil {
		t.Fatalf("ExecuteRebalance = %v, %v; want nil and *RebalanceNoPlacementTableError", res, err)
	}
}
