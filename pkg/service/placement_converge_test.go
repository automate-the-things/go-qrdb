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

package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

const (
	convergeTenant = "acme"
	convergeShard  = uint64(500)
)

// convergeGroup is a tenant's dedicated group on a simulated cluster: the
// committed membership, who leads, which nodes answer, and what each voter
// has of the log. A member change commits only as Raft commits one, on the
// leader and with a majority of live voters.
type convergeGroup struct {
	RaftHost // the methods the converger must not call

	t        *testing.T
	db       *DatabaseService
	store    *placement.Store
	database string
	members  *quicraft.Membership
	leader   uint64
	down     map[string]bool

	// log is every acknowledged write; applied is how many of them each
	// member has.
	log     int
	applied map[uint64]int

	// refused is why a node is refused, by address; any other is admitted.
	refused map[string]placementpolicy.RefusalReason
	// steps records every member change, in order.
	steps     []string
	addErr    error
	removeErr error
	// maxChanges is the most member changes one pass made.
	maxChanges int
}

// newConvergeGroup returns the group of dbName with a voter on each of the
// first replicas nodes of n1 to n<nodes>, led by the first. Its tenant has a
// placement policy unless answersJoins, which is a NodeAdmission alone.
func newConvergeGroup(t *testing.T, dbName string, replicas, nodes int, answersJoins bool) *convergeGroup {
	t.Helper()
	g := &convergeGroup{
		t:        t,
		database: dbName,
		members: &quicraft.Membership{
			Nodes: map[uint64]string{}, Observers: map[uint64]string{},
			Removed: map[uint64]struct{}{}, RemovedIdentities: map[uint64]string{},
		},
		leader:  1,
		down:    map[string]bool{},
		applied: map[uint64]int{},
		refused: map[string]placementpolicy.RefusalReason{},
	}
	p := &placement.Placement{TenantID: convergeTenant, Database: dbName, ShardID: convergeShard, RF: replicas, LeaderReplicaID: 1}
	for id := 1; id <= replicas; id++ {
		addr := convergeNode(id)
		p.Replicas = append(p.Replicas, placement.Replica{ReplicaID: uint64(id), NodeID: addr, RaftAddr: addr, State: placement.ReplicaStateActive})
		g.members.Nodes[uint64(id)] = addr
	}

	kv := newMemPlacementKV()
	plain, err := placement.NewStore(kv)
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	if err := plain.Put(context.Background(), p); err != nil {
		t.Fatalf("placement Put: %v", err)
	}
	if !answersJoins {
		if err := kv.Put(context.Background(), placementpolicy.Prefix+convergeTenant, []byte("policy")); err != nil {
			t.Fatalf("policy record Put: %v", err)
		}
	}
	g.store, err = placement.NewStore(guardedMemPlacementKV{kv}, placement.WithReplicaAdmission(placement.ReplicaAdmission{
		RecordKey: func(id string) string { return placementpolicy.Prefix + id },
		Admit: func(_ context.Context, id, raftAddr string) error {
			if why, no := g.refused[raftAddr]; no {
				return &placementpolicy.NodeRefusedError{Tenant: id, Node: raftAddr, Reason: why}
			}
			return nil
		},
		AnswersJoins: answersJoins,
	}))
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	g.db = &DatabaseService{raftHost: g, logger: testLogger()}
	topology := make([]placement.NodeLoad, 0, nodes)
	for id := 1; id <= nodes; id++ {
		topology = append(topology, placement.NodeLoad{NodeID: convergeNode(id), RaftAddr: convergeNode(id), Healthy: true})
	}
	confine(t, g.db, g.store, topology)
	g.write()
	return g
}

func convergeNode(id int) string { return fmt.Sprintf("n%d:1", id) }

// refuse makes nodes the ones refused, for the given reason.
func (g *convergeGroup) refuse(why placementpolicy.RefusalReason, nodes ...int) {
	clear(g.refused)
	for _, id := range nodes {
		g.refused[convergeNode(id)] = why
	}
}

// commit has the live voters commit, which gives each of them, and each live
// observer, the whole log.
func (g *convergeGroup) commit() error {
	live := 0
	for _, addr := range g.members.Nodes {
		if !g.down[addr] {
			live++
		}
	}
	if live <= len(g.members.Nodes)/2 || g.down[g.members.Nodes[g.leader]] {
		return errors.New("no quorum")
	}
	for _, roster := range []map[uint64]string{g.members.Nodes, g.members.Observers} {
		for id, addr := range roster {
			if !g.down[addr] {
				g.applied[id] = g.log
			}
		}
	}
	return nil
}

// write acknowledges one write.
func (g *convergeGroup) write() {
	g.t.Helper()
	g.log++
	if err := g.commit(); err != nil {
		g.t.Fatalf("the group stopped taking writes after %v: %v", g.steps, err)
	}
}

func (g *convergeGroup) LeaderReplicaID(context.Context, uint64) (uint64, bool, error) {
	return g.leader, g.leader != 0, nil
}

func (g *convergeGroup) AddObserver(_ context.Context, _, replicaID uint64, raftAddr string) error {
	if g.addErr != nil {
		return g.addErr
	}
	if _, used := g.members.Removed[replicaID]; used {
		return fmt.Errorf("replica %d was removed", replicaID)
	}
	g.members.Observers[replicaID] = raftAddr
	g.steps = append(g.steps, "add "+raftAddr)
	return g.commit()
}

func (g *convergeGroup) RemoveFollowerNode(_ context.Context, _, replicaID uint64) error {
	if g.removeErr != nil {
		return g.removeErr
	}
	addr, voter := g.members.Nodes[replicaID]
	if !voter {
		addr = g.members.Observers[replicaID]
	}
	if replicaID == g.leader {
		g.t.Errorf("the leader %s was asked to remove itself", addr)
	}
	if err := g.commit(); err != nil {
		return err
	}
	delete(g.members.Nodes, replicaID)
	delete(g.members.Observers, replicaID)
	delete(g.applied, replicaID)
	g.members.Removed[replicaID] = struct{}{}
	g.members.RemovedIdentities[replicaID] = "id-" + addr
	g.steps = append(g.steps, "remove "+addr)
	return nil
}

func (g *convergeGroup) RequestLeaderTransfer(_ context.Context, _, target uint64) error {
	if g.applied[target] != g.log {
		g.t.Errorf("leadership handed to replica %d, which has %d of %d writes", target, g.applied[target], g.log)
	}
	g.leader = target
	return nil
}

// host is the Raft host of a node that sees this group.
func (g *convergeGroup) host() *mockHost {
	return &mockHost{
		memberships: map[uint64]*quicraft.Membership{convergeShard: g.members},
		getNodeHostInfoFn: func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			si := quicraft.ShardInfo{ShardID: convergeShard}
			for _, roster := range []map[uint64]string{g.members.Nodes, g.members.Observers} {
				for id, addr := range roster {
					if id != g.leader {
						si.Replicas = append(si.Replicas, quicraft.ReplicaProgress{ReplicaID: id, Active: !g.down[addr]})
					}
				}
			}
			return &quicraft.NodeHostInfo{ShardInfoList: []quicraft.ShardInfo{si}}
		},
	}
}

// pass runs one pass on the node with the given number.
func (g *convergeGroup) pass(node int) {
	g.t.Helper()
	before := len(g.steps)
	NewPlacementConverger(g.db, g.host(), convergeNode(node)).convergeOnce(context.Background())
	g.maxChanges = max(g.maxChanges, len(g.steps)-before)
}

// passLeader runs one pass on the node that leads.
func (g *convergeGroup) passLeader() {
	g.t.Helper()
	for id := 1; id <= 9; id++ {
		if g.members.Nodes[g.leader] == convergeNode(id) {
			g.pass(id)
			return
		}
	}
	g.t.Fatalf("no node leads the group: leader %d of %v", g.leader, g.members.Nodes)
}

// promote makes every observer that caught up a voter and records it, as the
// leader's placement reconciler does.
func (g *convergeGroup) promote() {
	g.t.Helper()
	p := g.placement()
	next := *p
	next.Replicas = slices.Clone(p.Replicas)
	for i, r := range next.Replicas {
		addr, observer := g.members.Observers[r.ReplicaID]
		if !observer || g.applied[r.ReplicaID] != g.log {
			continue
		}
		delete(g.members.Observers, r.ReplicaID)
		g.members.Nodes[r.ReplicaID] = addr
		next.Replicas[i].State = placement.ReplicaStateActive
	}
	if ok, err := g.store.CompareAndSwapPlacement(context.Background(), p, &next); err != nil || !ok {
		g.t.Fatalf("recording a promotion = (%v, %v)", ok, err)
	}
}

func (g *convergeGroup) placement() *placement.Placement {
	g.t.Helper()
	p, err := g.store.Get(context.Background(), convergeTenant, g.database)
	if err != nil {
		g.t.Fatalf("placement Get: %v", err)
	}
	return p
}

// settle passes and promotes, with a write between any two, until nothing
// changes any more, and fails when a step leaves fewer than rf voters.
func (g *convergeGroup) settle(rf int) {
	g.t.Helper()
	for range 20 {
		g.passLeader()
		g.write()
		if voters := len(g.members.Nodes); voters < rf {
			g.t.Fatalf("%d voters after %v, want at least %d", voters, g.steps, rf)
		}
		g.promote()
	}
}

// requireOn fails unless the group's voters and its placement are on exactly
// nodes, every one of them has every write, and no replacement is left.
func (g *convergeGroup) requireOn(nodes ...int) {
	g.t.Helper()
	want := make([]string, 0, len(nodes))
	for _, id := range nodes {
		want = append(want, convergeNode(id))
	}
	p := g.placement()
	if got := replicaAddrs(p); !slices.Equal(got, want) || p.RF != len(want) {
		g.t.Fatalf("placement has RF %d on %v after %v, want %v", p.RF, got, g.steps, want)
	}
	voters := make([]string, 0, len(g.members.Nodes))
	for id, addr := range g.members.Nodes {
		voters = append(voters, addr)
		if g.applied[id] != g.log {
			g.t.Errorf("%s has %d of %d writes", addr, g.applied[id], g.log)
		}
	}
	slices.Sort(voters)
	if !slices.Equal(voters, want) || len(g.members.Observers) != 0 {
		g.t.Fatalf("voters %v and observers %v after %v, want voters %v", voters, g.members.Observers, g.steps, want)
	}
}

func (g *convergeGroup) requireSteps(want ...string) {
	g.t.Helper()
	if !slices.Equal(g.steps, want) {
		g.t.Fatalf("member changes %v, want %v", g.steps, want)
	}
}

// TestConverge_OneMemberAtATime: after a policy change every replica ends on
// an admitted node with every write, one member change per pass: a refused
// replica goes only once its replacement votes, and a refused leader hands
// over before it is removed.
func TestConverge_OneMemberAtATime(t *testing.T) {
	t.Run("two of three", func(t *testing.T) {
		g := newConvergeGroup(t, "db1", 3, 5, false)
		g.refuse(placementpolicy.ReasonNotInSet, 2, 3)

		g.passLeader()
		g.passLeader()
		g.passLeader()
		g.requireSteps("add n4:1") // waits for the observer to become a voter
		if p := g.placement(); p.RF != 3 || len(p.Replicas) != 4 {
			t.Fatalf("placement has RF %d and %d replicas during a replacement, want 3 and 4", p.RF, len(p.Replicas))
		}
		g.settle(3)
		g.requireSteps("add n4:1", "remove n2:1", "add n5:1", "remove n3:1")
		g.requireOn(1, 4, 5)
		if g.maxChanges != 1 {
			t.Fatalf("a pass made %d member changes, want at most 1", g.maxChanges)
		}
	})
	t.Run("all, the leader last", func(t *testing.T) {
		g := newConvergeGroup(t, "db1", 3, 6, false)
		g.refuse(placementpolicy.ReasonNotInSet, 1, 2, 3)
		g.settle(3)
		g.requireSteps("add n4:1", "remove n2:1", "add n5:1", "remove n3:1", "add n6:1", "remove n1:1")
		g.requireOn(4, 5, 6)
	})
	t.Run("a single replica", func(t *testing.T) {
		g := newConvergeGroup(t, "db1", 1, 2, false)
		g.refuse(placementpolicy.ReasonNotInSet, 1)
		g.settle(1)
		g.requireSteps("add n2:1", "remove n1:1")
		g.requireOn(2)
	})
}

// TestConverge_NeverBelowQuorum: a refused replica stays while the group
// without it would have no majority of voters that answer, or fewer voters
// than its replication factor.
func TestConverge_NeverBelowQuorum(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 4, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.passLeader()
	g.write()
	g.promote()

	// Of n1, n2 and n4 only the leader would answer.
	g.down[convergeNode(2)], g.down[convergeNode(4)] = true, true
	g.passLeader()
	g.requireSteps("add n4:1")

	g.down[convergeNode(2)] = false
	g.passLeader()
	g.requireSteps("add n4:1", "remove n3:1")

	// A placement that says Active for a replica that has no vote yet.
	g = newConvergeGroup(t, "db1", 3, 4, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.passLeader()
	g.promote()
	g.members.Observers[4] = g.members.Nodes[4]
	delete(g.members.Nodes, 4)
	g.passLeader()
	g.requireSteps("add n4:1")
}

// TestConverge_NoReplacementKeepsReplica: a policy no free node satisfies, or
// that cannot be read, takes no replica away. A node the policy admits that
// joins later replaces it.
func TestConverge_NoReplacementKeepsReplica(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 3, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.settle(3)
	g.requireSteps()
	g.requireOn(1, 2, 3)

	topology := []placement.NodeLoad{}
	for id := 1; id <= 4; id++ {
		topology = append(topology, placement.NodeLoad{NodeID: convergeNode(id), RaftAddr: convergeNode(id), Healthy: true})
	}
	confine(t, g.db, g.store, topology)
	unknown := []placementpolicy.RefusalReason{placementpolicy.ReasonPolicyUnreadable, placementpolicy.ReasonPolicyUnverified}
	for _, why := range unknown {
		g.refuse(why, 1, 2, 3)
		g.settle(3)
		g.requireSteps()
	}

	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.passLeader()
	g.write()
	g.promote()
	for _, why := range unknown {
		g.refuse(why, 1, 2, 3, 4)
		g.settle(3)
		g.requireSteps("add n4:1")
	}
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.settle(3)
	g.requireOn(1, 2, 4)
}

// TestConverge_AdmissionLostMovesReplica: a node the NodeAdmission stops
// admitting loses its replicas as after a policy change, for a tenant with no
// policy too, and the home group, too: a seam that may only have failed never
// shrinks it.
func TestConverge_AdmissionLostMovesReplica(t *testing.T) {
	for _, dbName := range []string{"db1", database.TenantHomeName} {
		t.Run(dbName, func(t *testing.T) {
			g := newConvergeGroup(t, dbName, 3, 4, true)
			g.settle(3)
			g.requireSteps()

			g.refuse(placementpolicy.ReasonAdmissionRefused, 1)
			g.settle(3)
			g.requireSteps("add n4:1", "remove n1:1")
			g.requireOn(2, 3, 4)

			// Every node refused: the seam is down, and the group stays.
			g.refuse(placementpolicy.ReasonAdmissionRefused, 1, 2, 3, 4)
			g.settle(3)
			g.requireOn(2, 3, 4)
		})
	}
}

// TestConverge_ResumesAfterLeaderChange: a new leader goes on with the
// replacement it finds, whatever step the last one stopped at, and adds no
// second one. A node that does not lead does nothing.
func TestConverge_ResumesAfterLeaderChange(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 5, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)

	// The old leader placed the replacement and never added it.
	g.addErr = errors.New("lost leadership")
	g.passLeader()
	g.requireSteps()
	if got := len(g.placement().Replicas); got != 4 {
		t.Fatalf("%d replicas placed, want the replacement recorded", got)
	}
	g.addErr = nil

	g.leader = 0
	g.pass(1)
	g.leader = 2
	g.pass(1)
	g.pass(5)
	g.requireSteps()
	g.pass(2)
	g.requireSteps("add n4:1")

	g.write()
	g.promote()
	g.leader = 1
	g.pass(2)
	g.requireSteps("add n4:1")
	g.pass(1)
	g.requireSteps("add n4:1", "remove n3:1")
	g.requireOn(1, 2, 4)

	// The last leader removed the replica and did not record it.
	g.refuse(placementpolicy.ReasonNotInSet, 2, 3)
	g.passLeader()
	g.write()
	g.promote()
	if err := g.RemoveFollowerNode(context.Background(), convergeShard, 2); err != nil {
		t.Fatal(err)
	}
	g.leader = 4
	g.passLeader()
	g.requireSteps("add n4:1", "remove n3:1", "add n5:1", "remove n2:1")
	g.requireOn(1, 4, 5)
}

// TestConverge_VolumeMoveHolds: while the tenant moves between volume pools
// neither the add nor the removal of a replacement goes ahead.
func TestConverge_VolumeMoveHolds(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 4, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	moving := true
	g.db.moveFence = func(_ context.Context, tenantID string) error {
		if moving && tenantID == convergeTenant {
			return errors.New("the tenant is moving")
		}
		return nil
	}
	g.settle(3)
	g.requireSteps()

	moving = false
	g.passLeader()
	g.write()
	g.promote()
	moving = true
	g.settle(3)
	g.requireSteps("add n4:1")

	moving = false
	g.settle(3)
	g.requireOn(1, 2, 4)
}

// TestConverge_HomeGroupSpansAdmittedNodes: the home group is on every
// admitted node, so a narrower policy shrinks it when no other is left.
func TestConverge_HomeGroupSpansAdmittedNodes(t *testing.T) {
	g := newConvergeGroup(t, database.TenantHomeName, 4, 4, false)
	g.refuse(placementpolicy.ReasonNotInSet, 1, 4)
	g.settle(2)
	g.requireSteps("remove n4:1", "remove n1:1")
	g.requireOn(2, 3)
}

// TestConverge_PolicyChangedBack: a replacement is undone when the policy
// admits every replica again, or refuses the replacement itself.
func TestConverge_PolicyChangedBack(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 5, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.passLeader()
	g.refuse(placementpolicy.ReasonNotInSet)
	g.settle(3)
	g.requireSteps("add n4:1", "remove n4:1")
	g.requireOn(1, 2, 3)

	g = newConvergeGroup(t, "db1", 3, 5, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.passLeader()
	g.refuse(placementpolicy.ReasonNotInSet, 3, 4)
	g.settle(3)
	g.requireSteps("add n4:1", "remove n4:1", "add n5:1", "remove n3:1")
	g.requireOn(1, 2, 5)
}

// TestConverge_SkipsHostsTheGroupRemoved: Raft never takes back the host of a
// removed replica, so a node the group left is not picked, and one that was
// placed all the same is dropped for another.
func TestConverge_SkipsHostsTheGroupRemoved(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 5, false)
	g.members.Removed[4] = struct{}{}
	g.members.RemovedIdentities[4] = "id-" + convergeNode(4)
	directory := &quicraft.Membership{Nodes: map[uint64]string{}, Identities: map[uint64]string{}}
	for id := 1; id <= 5; id++ {
		directory.Nodes[uint64(id)] = convergeNode(id)
		directory.Identities[uint64(id)] = "id-" + convergeNode(id)
	}
	host := g.host()
	host.nodeIdentity = directory.Identities[1]
	host.memberships[shard.ShardKV] = directory
	converger := NewPlacementConverger(g.db, host, convergeNode(1))

	g.refuse(placementpolicy.ReasonNotInSet, 3)
	converger.convergeOnce(context.Background())
	g.requireSteps("add n5:1")
	if _, ok := g.members.Observers[5]; !ok {
		t.Fatalf("observers %v, want n5 under the unused replica ID 5", g.members.Observers)
	}

	g = newConvergeGroup(t, "db1", 3, 5, false)
	p := g.placement()
	placed := clonePlacementWithReplica(p, placement.Replica{ReplicaID: 4, NodeID: convergeNode(4), RaftAddr: convergeNode(4), State: placement.ReplicaStateObserver})
	placed.RF = p.RF
	if ok, err := g.store.CompareAndSwapPlacement(context.Background(), p, placed); err != nil || !ok {
		t.Fatalf("CompareAndSwapPlacement = (%v, %v)", ok, err)
	}
	g.members.Removed[4] = struct{}{}
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.passLeader()
	g.requireSteps()
	g.requireOn(1, 2, 3)

	// No node's identity can be told: none is added.
	host = g.host()
	host.nodeIdentity = "id-" + convergeNode(1)
	NewPlacementConverger(g.db, host, convergeNode(1)).convergeOnce(context.Background())
	g.requireSteps()
	g.requireOn(1, 2, 3)
}

// TestConverge_HoldsOtherReplicaChanges: a scale or a move of a group waits,
// with a conflict to retry, while one of its replicas is being replaced.
func TestConverge_HoldsOtherReplicaChanges(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 5, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.passLeader()

	p := g.placement()
	var conflict *placement.ConflictError
	r := placement.Replica{ReplicaID: 9, NodeID: convergeNode(5), RaftAddr: convergeNode(5), State: placement.ReplicaStateObserver}
	if _, _, _, err := addObserverReplica(context.Background(), g, g.store, nil, nil, p, r, convergeNode(1), nil); !errors.As(err, &conflict) {
		t.Fatalf("addObserverReplica during a replacement = %v, want a *placement.ConflictError", err)
	}
	g.requireSteps("add n4:1")

	host := &fakeRaftHost{leaderID: 1, leaderOK: true}
	svc, store, _ := newScaleDatabaseService(t, healthyNodes("n1", "n2", "n3", "n4"), &quota.Quotas{MaxReplicasPerGroup: 10, MaxTotalReplicas: 100}, host)
	createScaleDB(t, svc, "db1", 2)
	placed, err := store.Get(scaleCtx(), scaleTenantID, "db1")
	if err != nil {
		t.Fatalf("placement Get: %v", err)
	}
	replacing := clonePlacementWithReplica(placed, placement.Replica{ReplicaID: 3, NodeID: "n9", RaftAddr: "n9:1", State: placement.ReplicaStateObserver})
	replacing.RF = placed.RF
	if err := store.Put(scaleCtx(), replacing); err != nil {
		t.Fatalf("placement Put: %v", err)
	}
	for _, target := range []int{1, 3} {
		if _, err := svc.ScaleForTenant(scaleCtx(), "db1", target); !errors.As(err, &conflict) {
			t.Fatalf("scale to %d during a replacement = %v, want a *placement.ConflictError", target, err)
		}
	}
	if len(host.observerCalls)+len(host.removeCalls) != 0 {
		t.Fatal("a refused scale changed the membership")
	}
}

// TestConverge_JoinGateRefusesReplacement: a join-attestation gate no
// NodeAdmission answers for still refuses the add, and the replica stays.
func TestConverge_JoinGateRefusesReplacement(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 4, false)
	g.db.joinAttestation = mustJoinGate(t, cluster.JoinAttestationConfig{})
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.settle(3)
	g.requireSteps()
	g.requireOn(1, 2, 3)
}

// unreadableKV is a placement table that does not answer.
type unreadableKV struct {
	guardedMemPlacementKV
	scanErr, getErr error
}

func (k unreadableKV) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	if k.scanErr != nil {
		return k.scanErr
	}
	return k.guardedMemPlacementKV.Scan(ctx, prefix, fn)
}

func (k unreadableKV) Get(context.Context, string) ([]byte, error) { return nil, k.getErr }

// TestConverge_WaitsForAnAnswer: a group whose placement, policy record,
// membership or replacement cannot be read, or whose node is stopping, keeps
// its replicas, and goes on once there is an answer.
func TestConverge_WaitsForAnAnswer(t *testing.T) {
	down := errors.New("no answer")
	g := newConvergeGroup(t, "db1", 3, 4, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)

	kv := newMemPlacementKV()
	plain, err := placement.NewStore(kv)
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	if err := plain.Put(context.Background(), g.placement()); err != nil {
		t.Fatalf("placement Put: %v", err)
	}
	readable := g.db.placementStore
	for _, table := range []unreadableKV{{scanErr: down}, {getErr: down}} {
		table.guardedMemPlacementKV = guardedMemPlacementKV{kv}
		g.db.placementStore, err = placement.NewStore(table, placement.WithReplicaAdmission(placement.ReplicaAdmission{
			RecordKey: func(id string) string { return placementpolicy.Prefix + id },
			Admit: func(_ context.Context, id, raftAddr string) error {
				t.Errorf("%s was asked about without a policy record", raftAddr)
				return nil
			},
		}))
		if err != nil {
			t.Fatalf("placement.NewStore: %v", err)
		}
		g.passLeader()
		g.requireSteps()
	}
	g.db.placementStore = readable

	stopping, cancel := context.WithCancel(context.Background())
	cancel()
	NewPlacementConverger(g.db, g.host(), convergeNode(1)).convergeOnce(stopping)
	g.requireSteps()

	host := g.host()
	host.membershipErr = down
	NewPlacementConverger(g.db, host, convergeNode(1)).convergeOnce(context.Background())
	g.requireSteps()

	// Placed but not added: neither a node whose identity cannot be told nor
	// one the join gate refuses is added after all.
	g.addErr = down
	g.passLeader()
	g.addErr = nil
	host = g.host()
	host.nodeIdentity = "id-" + convergeNode(1)
	NewPlacementConverger(g.db, host, convergeNode(1)).convergeOnce(context.Background())
	g.requireSteps()
	g.db.joinAttestation = mustJoinGate(t, cluster.JoinAttestationConfig{})
	g.passLeader()
	g.requireSteps()
	g.db.joinAttestation = nil

	g.passLeader()
	g.write()
	g.promote()
	g.removeErr = down
	g.settle(3)
	g.requireSteps("add n4:1")
	g.removeErr = nil
	g.settle(3)
	g.requireSteps("add n4:1", "remove n3:1")
	g.requireOn(1, 2, 4)
}

// TestConverge_AddsWithoutTheKey: a replacement whose tenant key could not be
// delivered is added all the same, under a replica ID no member has, one the
// placement does not list included. Its own reconciler asks for the key.
func TestConverge_AddsWithoutTheKey(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 4, false)
	keys := &flakyKeyDistributor{failCount: scaleUpKeyDeliveryMaxAttempts}
	g.db.keyDistributor = keys
	g.db.barrierLookup = &fakeTenantBarrierLookup{tb: newTestTenantBarrier(t, convergeTenant)}
	g.members.Observers[7] = convergeNode(9)
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	g.passLeader()
	g.requireSteps("add n4:1")
	if g.members.Observers[8] != convergeNode(4) || keys.calls != scaleUpKeyDeliveryMaxAttempts {
		t.Fatalf("observers %v after %d deliveries, want n4 as replica 8 after %d", g.members.Observers, keys.calls, scaleUpKeyDeliveryMaxAttempts)
	}
}

// TestPlacementConverger_Run: a pass runs at the start, Run returns when its
// context ends, and a node with no replica host runs none.
func TestPlacementConverger_Run(t *testing.T) {
	g := newConvergeGroup(t, "db1", 3, 4, false)
	g.refuse(placementpolicy.ReasonNotInSet, 3)
	ctx, cancel := context.WithCancel(context.Background())
	host := g.host()
	g.db.moveFence = func(context.Context, string) error {
		cancel()
		return errors.New("the tenant is moving")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		NewPlacementConverger(g.db, host, convergeNode(1)).Run(ctx)
		NewPlacementConverger(&DatabaseService{}, nil, convergeNode(1)).Run(context.Background())
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
}
