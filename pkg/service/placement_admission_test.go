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

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// admittedPlacementStore returns a placement store shaped as the node builds
// it for a tenant with a signed placement policy: tenantID has a policy
// record, only the nodes at admitted may hold its replicas, and every other
// tenant is admitted everywhere. answersJoins is whether a NodeAdmission is
// set too. The placements are stored without asking the admission, as ones
// written before the policy.
func admittedPlacementStore(t *testing.T, tenantID string, answersJoins bool, admitted []string, placements ...*placement.Placement) *placement.Store {
	t.Helper()
	kv := newMemPlacementKV()
	plain, err := placement.NewStore(kv)
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	for _, p := range placements {
		if err := plain.Put(context.Background(), p); err != nil {
			t.Fatalf("placement.Store.Put: %v", err)
		}
	}
	if err := kv.Put(context.Background(), placementpolicy.Prefix+tenantID, []byte("policy")); err != nil {
		t.Fatalf("policy record Put: %v", err)
	}
	store, err := placement.NewStore(guardedMemPlacementKV{kv}, placement.WithReplicaAdmission(placement.ReplicaAdmission{
		RecordKey: func(id string) string { return placementpolicy.Prefix + id },
		Admit: func(_ context.Context, id, raftAddr string) error {
			if id != tenantID || slices.Contains(admitted, raftAddr) {
				return nil
			}
			return &placementpolicy.NodeRefusedError{Tenant: id, Node: raftAddr, Reason: placementpolicy.ReasonNotInSet}
		},
		AnswersJoins: answersJoins,
	}))
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	return store
}

// confine gives svc store and a scheduler over nodes that skips the ones
// store's admission refuses, as the node wires both.
func confine(t *testing.T, svc *DatabaseService, store *placement.Store, nodes []placement.NodeLoad) {
	t.Helper()
	scheduler, err := placement.NewScheduler(&staticTopology{nodes: nodes},
		placement.WithReplicaFilter(func(tenantID string, _ uint64, raftAddr string) error {
			return store.AdmitReplica(context.Background(), tenantID, raftAddr)
		}))
	if err != nil {
		t.Fatalf("placement.NewScheduler: %v", err)
	}
	svc.placementStore, svc.placementScheduler = store, scheduler
}

// requireNodeRefused fails unless err carries the *NodeRefusedError of the
// node at raftAddr.
func requireNodeRefused(t *testing.T, err error, raftAddr string) {
	t.Helper()
	var refused *placementpolicy.NodeRefusedError
	if !errors.As(err, &refused) || refused.Node != raftAddr {
		t.Fatalf("error = %v, want the *placementpolicy.NodeRefusedError of %s", err, raftAddr)
	}
}

func replicaAddrs(p *placement.Placement) []string {
	addrs := make([]string, 0, len(p.Replicas))
	for _, r := range p.Replicas {
		addrs = append(addrs, r.RaftAddr)
	}
	slices.Sort(addrs)
	return addrs
}

// TestProvisionTenantHome_OnlyAdmittedNodes: the home group of a tenant with
// a placement policy spans the nodes the policy admits, at most its
// replicas-per-group quota of them, and a policy that admits none is answered
// with the refusal. A tenant with no policy keeps the whole cluster.
func TestProvisionTenantHome_OnlyAdmittedNodes(t *testing.T) {
	nodes := healthyNodes("n1", "n2", "n3", "n4")
	for _, tc := range []struct {
		name       string
		policyOf   string
		admitted   []string
		perGroup   int64
		wantAddrs  []string
		wantCount  int
		wantRefuse bool
	}{
		{name: "the admitted nodes", policyOf: "rt", admitted: []string{"n2:1", "n4:1"}, perGroup: 5, wantAddrs: []string{"n2:1", "n4:1"}, wantCount: 2},
		{name: "capped by the quota", policyOf: "rt", admitted: []string{"n1:1", "n2:1", "n3:1"}, perGroup: 2, wantCount: 2},
		{name: "no admitted node", policyOf: "rt", perGroup: 5, wantRefuse: true},
		{name: "no policy ignores the quota", policyOf: "other", perGroup: 2, wantCount: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: tc.perGroup, MaxTotalReplicas: 100}}
			svcI, _ := newPlacementDatabaseService(t, raftTenant(t), f, nodes)
			svc := svcI.(*DatabaseService)
			store := admittedPlacementStore(t, tc.policyOf, false, tc.admitted)
			confine(t, svc, store, nodes)

			plan, err := svc.ProvisionTenantHome(context.Background(), "rt")
			if tc.wantRefuse {
				requireNodeRefused(t, err, "n1:1")
				if _, gerr := store.Get(context.Background(), "rt", database.TenantHomeName); gerr == nil {
					t.Fatal("a refused home group was placed")
				}
				return
			}
			if err != nil {
				t.Fatalf("ProvisionTenantHome: %v", err)
			}
			if len(plan.Replicas) != tc.wantCount || plan.RF != tc.wantCount {
				t.Fatalf("home group has RF %d and %d replicas, want %d", plan.RF, len(plan.Replicas), tc.wantCount)
			}
			if tc.wantAddrs != nil && !slices.Equal(replicaAddrs(plan), tc.wantAddrs) {
				t.Fatalf("home group on %v, want %v", replicaAddrs(plan), tc.wantAddrs)
			}
		})
	}
}

// TestScaleForTenant_RefusesNodeOutsidePolicy: a create and a scale-up that
// need more nodes than the policy admits answer the refusal, reserve no quota
// and leave the placement as it was.
func TestScaleForTenant_RefusesNodeOutsidePolicy(t *testing.T) {
	nodes := healthyNodes("n1", "n2", "n3")
	host := &fakeRaftHost{leaderOK: true}
	svc, _, quotas := newScaleDatabaseService(t, nodes, &quota.Quotas{MaxReplicasPerGroup: 10, MaxTotalReplicas: 100}, host)
	store := admittedPlacementStore(t, scaleTenantID, false, []string{"n1:1", "n3:1"})
	confine(t, svc, store, nodes)

	createScaleDB(t, svc, "db1", 2)
	netRaft, netTotal := quotas.incRaft-quotas.decRaft, quotas.incTotal-quotas.decTotal

	wide := testDBConfig("db2")
	wide.Replicas = 3
	_, err := svc.CreateForTenant(scaleCtx(), wide)
	requireNodeRefused(t, err, "n2:1")
	if _, gerr := store.Get(scaleCtx(), scaleTenantID, "db2"); gerr == nil {
		t.Fatal("a refused create left a placement")
	}

	_, err = svc.ScaleForTenant(scaleCtx(), "db1", 3)
	requireNodeRefused(t, err, "n2:1")
	if len(host.observerCalls) != 0 {
		t.Fatalf("AddObserver called %d times, want 0", len(host.observerCalls))
	}
	p, err := store.Get(scaleCtx(), scaleTenantID, "db1")
	if err != nil {
		t.Fatalf("placement Get: %v", err)
	}
	if got, want := replicaAddrs(p), []string{"n1:1", "n3:1"}; p.RF != 2 || !slices.Equal(got, want) {
		t.Fatalf("placement RF=%d on %v, want 2 on %v", p.RF, got, want)
	}
	if gotRaft, gotTotal := quotas.incRaft-quotas.decRaft, quotas.incTotal-quotas.decTotal; gotRaft != netRaft || gotTotal != netTotal {
		t.Fatalf("replica quota net raft %d->%d total %d->%d, want the refused replicas released", netRaft, gotRaft, netTotal, gotTotal)
	}
}

// TestCreateRebalancePlan_SkipsRefusedNodes: a tenant's group is proposed
// only for a node its policy admits; every other shard is proposed as before.
func TestCreateRebalancePlan_SkipsRefusedNodes(t *testing.T) {
	const confined = 2
	planned := func(t *testing.T, admitted ...string) []uint64 {
		t.Helper()
		store := admittedPlacementStore(t, "acme", false, admitted, newTestPlacement("acme", "db1", confined))
		plan, err := NewRebalanceService(newMultiNodeHost(), WithRebalancePlacementStore(store)).
			CreateRebalancePlan(context.Background(), &RebalancePlanOptions{MaxMoves: 10})
		if err != nil {
			t.Fatalf("CreateRebalancePlan: %v", err)
		}
		shards := make([]uint64, 0, len(plan.Moves))
		for _, m := range plan.Moves {
			if m.ToNode != "node2:9100" {
				t.Fatalf("move to %s, want node2:9100", m.ToNode)
			}
			shards = append(shards, m.ShardID)
		}
		return shards
	}
	admitted := planned(t, "node1:9100", "node2:9100")
	if !slices.Contains(admitted, confined) {
		t.Fatalf("plan with node2 admitted moves %v, want shard %d among them", admitted, confined)
	}
	refused := planned(t, "node1:9100")
	if slices.Contains(refused, confined) {
		t.Fatalf("plan moves shard %d to a node its tenant's policy refuses: %v", confined, refused)
	}
	if len(refused) == 0 {
		t.Fatal("a refused node must still be proposed for other shards")
	}
}

// TestExecuteRebalance_RefusesRefusedTarget: neither rebalance path moves a
// tenant's group to a node its policy refuses, and a refused MOVE neither
// transfers leadership nor changes a membership.
func TestExecuteRebalance_RefusesRefusedTarget(t *testing.T) {
	t.Run("tenant group", func(t *testing.T) {
		p := newTestPlacement("acme", "db1", 10)
		raft := &fakeRaftHost{leaderID: 1, leaderOK: true}
		svc := &RebalanceService{
			host:           hostForMove(t),
			placementStore: admittedPlacementStore(t, "acme", false, []string{"node-a:9100", "node-b:9100"}, p),
			selfNodeID:     "node-a:9100",
			raftHost:       raft,
			logger:         testLogger(),
		}
		move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
		requireNodeRefused(t, svc.moveTenantGroupShard(context.Background(), move, p), "node-c:9100")

		result, err := svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{Moves: []RebalanceMovePlan{move}})
		if err != nil || result.MovesFailed != 1 || result.MovesCompleted != 0 {
			t.Fatalf("ExecuteRebalance = (%+v, %v), want one failed move", result, err)
		}
		if len(raft.transferCalls)+len(raft.observerCalls)+len(raft.removeCalls) != 0 {
			t.Fatal("a refused move transferred leadership or changed the membership")
		}
	})
	t.Run("generic shard placed since the plan", func(t *testing.T) {
		host := genericMoveHost()
		svc := NewRebalanceService(host, WithRebalancePlacementStore(
			admittedPlacementStore(t, "acme", false, []string{"node1:9100"}, newTestPlacement("acme", "db1", testGenericShard)))).(*RebalanceService)
		changed, err := svc.moveGenericShard(context.Background(), host.NodeHostInfo(quicraft.NodeHostInfoOption{}),
			RebalanceMovePlan{ShardID: testGenericShard, FromNode: "node1:9100", ToNode: "node2:9100"})
		requireNodeRefused(t, err, "node2:9100")
		if changed {
			t.Fatal("a refused move reported a change")
		}
		if len(host.addedIdentities) != 0 || len(host.addedReplicaIDs) != 0 {
			t.Fatalf("a refused move must propose nothing, proposed %v %v", host.addedIdentities, host.addedReplicaIDs)
		}
	})
}

// TestAddObserverReplica_JoinGateWithoutAdmissionStillRefuses: a placement
// policy alone does not answer for the join-attestation gate. Only a
// NodeAdmission does, and then its refusal is the one given.
func TestAddObserverReplica_JoinGateWithoutAdmissionStillRefuses(t *testing.T) {
	gate := mustJoinGate(t, cluster.JoinAttestationConfig{})
	r := placement.Replica{ReplicaID: 3, NodeID: "node3", RaftAddr: "node3:1", State: placement.ReplicaStateObserver}
	add := func(t *testing.T, answersJoins bool, admitted ...string) (*fakeRaftHost, error) {
		t.Helper()
		host := &fakeRaftHost{}
		current := transferPlacement()
		store := admittedPlacementStore(t, current.TenantID, answersJoins, admitted, current)
		_, _, _, err := addObserverReplica(context.Background(), host, store, nil, nil, current, r, "local", gate)
		return host, err
	}

	host, err := add(t, false, r.RaftAddr)
	requireJoinReason(t, err, cluster.JoinAttestationMissing)
	if len(host.observerCalls) != 0 {
		t.Errorf("AddObserver called %d times under the gate, want 0", len(host.observerCalls))
	}

	host, err = add(t, true, r.RaftAddr)
	if err != nil {
		t.Fatalf("addObserverReplica of a node the NodeAdmission admits: %v", err)
	}
	if len(host.observerCalls) != 1 {
		t.Errorf("AddObserver called %d times, want 1", len(host.observerCalls))
	}

	host, err = add(t, true)
	requireNodeRefused(t, err, r.RaftAddr)
	if len(host.observerCalls) != 0 {
		t.Errorf("AddObserver called %d times for a refused node, want 0", len(host.observerCalls))
	}
}

// TestCreateForTenant_NodeAdmissionAnswersForTheJoinGate: with a
// NodeAdmission set, the join-attestation gate no longer refuses a create of
// more than one replica.
func TestCreateForTenant_NodeAdmissionAnswersForTheJoinGate(t *testing.T) {
	nodes := healthyNodes("n1", "n2", "n3")
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
	svcI, _ := newPlacementDatabaseService(t, raftTenant(t), f, nodes)
	svc := svcI.(*DatabaseService)
	WithDatabaseJoinAttestation(mustJoinGate(t, cluster.JoinAttestationConfig{}))(svc)
	store := admittedPlacementStore(t, "rt", true, []string{"n1:1", "n2:1"})
	confine(t, svc, store, nodes)

	cfg := testDBConfig("orders")
	cfg.Replicas = 2
	ctx := tenant.WithTenantID(context.Background(), "rt")
	if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	p, err := store.Get(ctx, "rt", "orders")
	if err != nil {
		t.Fatalf("placement Get: %v", err)
	}
	if got, want := replicaAddrs(p), []string{"n1:1", "n2:1"}; !slices.Equal(got, want) {
		t.Fatalf("placed on %v, want %v", got, want)
	}
}
