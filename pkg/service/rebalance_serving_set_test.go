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

func servingSetPolicySvc(t *testing.T, host *fakeRaftHost, admitted ...string) (*RebalanceService, *placement.Placement, *placement.Store) {
	t.Helper()
	p := newTestPlacement("acme", "db1", 10)
	store := newTestPlacementStore(t, p)
	return &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     "node-b:9100",
		raftHost:       host,
		replicaFilter:  servingSetOnly(admitted...),
		logger:         testLogger(),
	}, p, store
}

// A policy change moves the refused member out one member at a time: the
// admitted destination joins before the refused source leaves
// (go-qrdb#2210).
func TestApplyServingSetPolicy_MovesRefusedMemberOneAtATime(t *testing.T) {
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc, p, store := servingSetPolicySvc(t, host, "node-b:9100", "node-c:9100")

	res, err := svc.ApplyServingSetPolicy(context.Background(), "acme",
		[]string{"node-a:9100", "node-b:9100", "node-c:9100"})
	if err != nil {
		t.Fatalf("ApplyServingSetPolicy: %v", err)
	}
	if res.MovesCompleted != 1 || res.GroupsInSet != 0 {
		t.Fatalf("result = %+v, want 1 move", res)
	}
	if len(host.observerCalls) != 1 || host.observerCalls[0].raftAddr != "node-c:9100" {
		t.Fatalf("observer adds = %+v, want node-c:9100 once", host.observerCalls)
	}
	if len(host.removeCalls) != 1 || host.removeCalls[0].replicaID != 1 {
		t.Fatalf("removes = %+v, want replica 1 (node-a) once", host.removeCalls)
	}
	current, err := store.Get(context.Background(), p.TenantID, p.Database)
	if err != nil {
		t.Fatalf("store.Get: %v", err)
	}
	if _, ok := findReplicaByAddr(current, "node-a:9100"); ok || len(current.Replicas) != 2 {
		t.Fatalf("placement = %+v, want node-a gone and two replicas", current.Replicas)
	}

	// The group is now inside the set: a second run moves nothing.
	res, err = svc.ApplyServingSetPolicy(context.Background(), "acme",
		[]string{"node-a:9100", "node-b:9100", "node-c:9100"})
	if err != nil || res.MovesCompleted != 0 || res.GroupsInSet != 1 {
		t.Fatalf("second run = %+v, %v; want nothing moved", res, err)
	}
}

// A failed removal leaves the destination added and the source in place:
// the group never has fewer members than before the move.
func TestApplyServingSetPolicy_NeverBelowQuorumOnFailedRemove(t *testing.T) {
	host := &fakeRaftHost{leaderID: 2, leaderOK: true, removeErr: errors.New("remove refused")}
	svc, p, store := servingSetPolicySvc(t, host, "node-b:9100", "node-c:9100")

	res, err := svc.ApplyServingSetPolicy(context.Background(), "acme", []string{"node-c:9100"})
	var rme *RebalanceMoveError
	if !errors.As(err, &rme) || rme.Step != "remove-node" {
		t.Fatalf("ApplyServingSetPolicy = %v, want a RebalanceMoveError at remove-node", err)
	}
	if res == nil || res.MovesCompleted != 0 {
		t.Fatalf("result = %+v, want no completed move", res)
	}
	current, gerr := store.Get(context.Background(), p.TenantID, p.Database)
	if gerr != nil {
		t.Fatalf("store.Get: %v", gerr)
	}
	if len(current.Replicas) < len(p.Replicas) {
		t.Fatalf("group shrank to %d members from %d", len(current.Replicas), len(p.Replicas))
	}
}

// Too few admitted candidates refuses the change before any member moves.
func TestApplyServingSetPolicy_TooFewAdmittedNodesMovesNothing(t *testing.T) {
	host := &fakeRaftHost{leaderID: 2, leaderOK: true}
	svc, _, _ := servingSetPolicySvc(t, host, "node-b:9100")

	_, err := svc.ApplyServingSetPolicy(context.Background(), "acme", []string{"node-c:9100"})
	var short *placement.InsufficientNodesError
	if !errors.As(err, &short) {
		t.Fatalf("ApplyServingSetPolicy = %v, want *placement.InsufficientNodesError", err)
	}
	if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
		t.Fatalf("membership changed: %d adds, %d removes", len(host.observerCalls), len(host.removeCalls))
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
