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
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

var (
	identityThree = "spki:" + strings.Repeat("33", 32)
	identityFour  = "spki:" + strings.Repeat("44", 32)
)

const (
	moveNode1 = "node1:9100"
	moveNode2 = "node2:9100"
	moveNode3 = "node3:9100"
	moveNode4 = "node4:9100"
)

// movingHost is node1's host in a four-node cluster. It keeps the membership
// of testGenericShard as quicraft does: each change is refused when its fence
// is stale, moves ConfigChangeID on, and is recorded in ops. A replica the
// membership holds is reported caught up unless progress says otherwise.
type movingHost struct {
	*mockHost
	m      *quicraft.Membership
	leader uint64
	ops    []string
	// failOp makes the named operation fail with this error.
	failOp map[string]error
	// progress, when set, overrides what the leader reports for a replica.
	progress func(r *quicraft.ReplicaProgress)
	// onOp runs after the named operation was applied.
	onOp map[string]func()
}

// newMovingHost returns a host whose testGenericShard has voters on node1
// (replica 1, this host), node2 and node3, led by replica 1.
func newMovingHost() *movingHost {
	voters := map[uint64]string{1: moveNode1, 2: moveNode2, 3: moveNode3}
	ids := map[uint64]string{1: identityOne, 2: identityTwo, 3: identityThree}
	h := &movingHost{
		leader: 1,
		failOp: map[string]error{},
		onOp:   map[string]func(){},
		m: &quicraft.Membership{
			ConfigChangeID:    10,
			Nodes:             voters,
			Observers:         map[uint64]string{},
			Witnesses:         map[uint64]string{},
			Removed:           map[uint64]struct{}{},
			Identities:        ids,
			RemovedIdentities: map[uint64]string{},
		},
	}
	h.mockHost = &mockHost{
		nodeIdentity:  identityOne,
		getLeaderIDFn: func(uint64) (uint64, bool, error) { return h.leader, h.leader != 0, nil },
		staleReadFn: func(context.Context, uint64, interface{}) (interface{}, error) {
			return map[string][]byte{"k": []byte("value")}, nil
		},
		requestLeaderTransferFn: func(_ context.Context, _, target uint64) error {
			if err := h.failOp["transfer"]; err != nil {
				return err
			}
			h.ops = append(h.ops, "transfer "+formatUint64(target))
			h.leader = target
			return nil
		},
	}
	return h
}

func (h *movingHost) SyncGetShardMembership(_ context.Context, shardID uint64) (*quicraft.Membership, error) {
	if shardID == shard.ShardKV {
		return &quicraft.Membership{
			Nodes:      map[uint64]string{1: moveNode1, 2: moveNode2, 3: moveNode3, 4: moveNode4},
			Identities: map[uint64]string{1: identityOne, 2: identityTwo, 3: identityThree, 4: identityFour},
		}, nil
	}
	if err := h.failOp["membership"]; err != nil {
		return nil, err
	}
	m := *h.m
	m.Nodes, m.Observers, m.Removed = maps.Clone(h.m.Nodes), maps.Clone(h.m.Observers), maps.Clone(h.m.Removed)
	return &m, nil
}

func (h *movingHost) NodeHostInfo(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
	si := quicraft.ShardInfo{
		ShardID: testGenericShard, ReplicaID: 1, LeaderID: h.leader, IsLeader: h.leader == 1,
		Nodes: maps.Clone(h.m.Nodes), LastApplied: 100,
	}
	for _, roster := range []map[uint64]string{h.m.Nodes, h.m.Observers} {
		for rid := range roster {
			if rid == 1 || h.leader != 1 {
				continue
			}
			r := quicraft.ReplicaProgress{ReplicaID: rid, Match: 100, State: "replicate", Active: true}
			if h.progress != nil {
				h.progress(&r)
			}
			si.Replicas = append(si.Replicas, r)
		}
	}
	return &quicraft.NodeHostInfo{ShardInfoList: []quicraft.ShardInfo{si}}
}

// change applies one fenced membership change.
func (h *movingHost) change(op string, replicaID, fence uint64, apply func()) (*quicraft.RequestState, error) {
	if err := h.failOp[op]; err != nil {
		return nil, err
	}
	if fence != h.m.ConfigChangeID {
		return nil, quicraft.ErrStaleConfigChange
	}
	apply()
	h.m.ConfigChangeID++
	h.ops = append(h.ops, op+" "+formatUint64(replicaID))
	if fn := h.onOp[op]; fn != nil {
		fn()
	}
	return newCompletedRequestState(quicraft.RequestResult{}), nil
}

func (h *movingHost) RequestAddObserverWithIdentity(_ context.Context, _, replicaID uint64, addr, identity string, fence uint64, _ ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	return h.change("observer", replicaID, fence, func() {
		h.m.Observers[replicaID], h.m.Identities[replicaID] = addr, identity
	})
}

func (h *movingHost) RequestAddNodeWithIdentity(_ context.Context, _, replicaID uint64, addr, identity string, fence uint64, _ ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	return h.change("voter", replicaID, fence, func() {
		delete(h.m.Observers, replicaID)
		h.m.Nodes[replicaID], h.m.Identities[replicaID] = addr, identity
	})
}

func (h *movingHost) RequestRemoveNode(_ context.Context, _, replicaID, fence uint64) (*quicraft.RequestState, error) {
	return h.change("remove", replicaID, fence, func() {
		delete(h.m.Nodes, replicaID)
		h.m.Removed[replicaID] = struct{}{}
		h.m.RemovedIdentities[replicaID] = h.m.Identities[replicaID]
	})
}

// executeMoves runs moves with a catch-up wait short enough for a test that
// lets it end.
func executeMoves(host AdminHost, moves ...RebalanceMovePlan) (*RebalanceExecutionResult, error) {
	svc := NewRebalanceService(host).(*RebalanceService)
	svc.logger = testLogger()
	svc.catchUp = catchUpWait{stall: 40 * time.Millisecond, total: 200 * time.Millisecond, interval: time.Millisecond}
	return svc.ExecuteRebalance(context.Background(), &RebalancePlanResult{Moves: moves})
}

// attestedMovingHost is a movingHost with a join gate.
type attestedMovingHost struct {
	*movingHost
	joins *joinAttestor
}

func (h *attestedMovingHost) AdmitReplica(shardID uint64, raftAddr string) error {
	return h.joins.AdmitReplica(shardID, raftAddr)
}

// TestExecuteRebalance_GenericMoveAsksTheJoinGateBeforePromotion: evidence
// about the destination that grows too old while it catches up does not make it
// a voter, and the source keeps its replica. With fresh evidence the move
// completes.
func TestExecuteRebalance_GenericMoveAsksTheJoinGateBeforePromotion(t *testing.T) {
	host := &attestedMovingHost{movingHost: newMovingHost(), joins: newJoinAttestor(t)}
	host.joins.attest(moveNode4)
	host.onOp["observer"] = func() { host.joins.expire(moveNode4) }

	svc := NewRebalanceService(host).(*RebalanceService)
	svc.logger = testLogger()
	svc.catchUp = catchUpWait{stall: 40 * time.Millisecond, total: 200 * time.Millisecond, interval: time.Millisecond}
	_, err := svc.moveGenericShard(context.Background(), host.NodeHostInfo(quicraft.NodeHostInfoOption{}), moveOff(moveNode2))
	requireJoinRefused(t, err, moveNode4, "old, more than")
	var moveErr *RebalanceMoveError
	if !errors.As(err, &moveErr) || moveErr.Step != "promote" {
		t.Fatalf("move = %v, want a *RebalanceMoveError at step promote", err)
	}
	if slices.Contains(host.ops, "voter 4") || slices.Contains(host.ops, "remove 2") {
		t.Fatalf("operations = %v, want no promotion and no removal of the source", host.ops)
	}
	if want := map[uint64]string{1: moveNode1, 2: moveNode2, 3: moveNode3}; !maps.Equal(host.m.Nodes, want) {
		t.Fatalf("voters = %v, want %v", host.m.Nodes, want)
	}

	attested := &attestedMovingHost{movingHost: newMovingHost(), joins: newJoinAttestor(t)}
	attested.joins.attest(moveNode4)
	if result, err := executeMoves(attested, moveOff(moveNode2)); err != nil || result.MovesCompleted != 1 {
		t.Fatalf("ExecuteRebalance with fresh evidence = (%+v, %v), want one completed move", result, err)
	}
}

// moveOff is the move of testGenericShard from node to node4.
func moveOff(node string) RebalanceMovePlan {
	return RebalanceMovePlan{ShardID: testGenericShard, FromNode: node, ToNode: moveNode4}
}

// TestExecuteRebalance_GenericMoveKeepsReplicaCount pins the whole move: the
// destination joins without a vote, is promoted, and only then is the source
// removed, so the shard ends with the replicas it had, one of them moved.
func TestExecuteRebalance_GenericMoveKeepsReplicaCount(t *testing.T) {
	host := newMovingHost()
	result, err := executeMoves(host, moveOff(moveNode2))
	if err != nil || result.MovesCompleted != 1 || result.MovesFailed != 0 {
		t.Fatalf("ExecuteRebalance = (%+v, %v), want one completed move", result, err)
	}
	if want := []string{"observer 4", "voter 4", "remove 2"}; !reflect.DeepEqual(host.ops, want) {
		t.Fatalf("operations = %v, want %v", host.ops, want)
	}
	if want := map[uint64]string{1: moveNode1, 3: moveNode3, 4: moveNode4}; !maps.Equal(host.m.Nodes, want) {
		t.Fatalf("voters = %v, want %v", host.m.Nodes, want)
	}
	if host.m.Identities[4] != identityFour {
		t.Fatalf("identity of replica 4 = %q, want node4's", host.m.Identities[4])
	}
}

// TestExecuteRebalance_GenericMoveFailureKeepsTheVoters pins that a move which
// stops at any step reports that step and leaves every voter in place.
func TestExecuteRebalance_GenericMoveFailureKeepsTheVoters(t *testing.T) {
	boom := errors.New("boom")
	silent := func(r *quicraft.ReplicaProgress) {
		if r.ReplicaID == 4 {
			r.Active, r.State, r.Match = false, "probe", 0
		}
	}
	for _, tc := range []struct {
		name    string
		arrange func(h *movingHost)
		step    string
		cause   string
		ops     []string
	}{
		{"add fails", func(h *movingHost) { h.failOp["observer"] = boom }, "add-observer", "boom", nil},
		{"destination never answers", func(h *movingHost) { h.progress = silent }, "catch-up", "did not catch up", []string{"observer 4"}},
		{"destination answers but lags", func(h *movingHost) {
			h.progress = func(r *quicraft.ReplicaProgress) {
				if r.ReplicaID == 4 {
					r.Match = 99
				}
			}
		}, "catch-up", "did not catch up", []string{"observer 4"}},
		{"snapshot never ends", func(h *movingHost) {
			h.progress = func(r *quicraft.ReplicaProgress) {
				if r.ReplicaID == 4 {
					r.State, r.Match = "snapshot", 0
				}
			}
		}, "catch-up", "did not catch up", []string{"observer 4"}},
		{"leadership is lost while waiting", func(h *movingHost) {
			h.onOp["observer"] = func() { h.leader = 3 }
		}, "catch-up", "leader", []string{"observer 4"}},
		{"promotion fails", func(h *movingHost) { h.failOp["voter"] = boom }, "promote", "boom", []string{"observer 4"}},
		{"membership unreadable before promotion", func(h *movingHost) {
			h.onOp["observer"] = func() { h.failOp["membership"] = boom }
		}, "promote", "boom", []string{"observer 4"}},
		{"destination removed by someone else", func(h *movingHost) {
			polls := 0
			h.progress = func(r *quicraft.ReplicaProgress) {
				if r.ReplicaID == 4 {
					if polls++; polls == 2 { // the poll that finds it caught up
						delete(h.m.Observers, 4)
					}
				}
			}
		}, "promote", "changed during the move", []string{"observer 4"}},
		{"destination goes silent once promoted", func(h *movingHost) {
			h.onOp["voter"] = func() { h.progress = silent }
		}, "catch-up", "did not catch up", []string{"observer 4", "voter 4"}},
		{"removal fails", func(h *movingHost) { h.failOp["remove"] = boom }, "remove-node", "boom", []string{"observer 4", "voter 4"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := newMovingHost()
			tc.arrange(host)
			result, err := executeMoves(host, moveOff(moveNode2))
			if err != nil || result.MovesCompleted != 0 || len(result.Failures) != 1 {
				t.Fatalf("ExecuteRebalance = (%+v, %v), want one failed move", result, err)
			}
			if f := result.Failures[0]; f.Step != tc.step || !strings.Contains(f.Error, tc.cause) || strings.Contains(f.Error, "tenant") {
				t.Fatalf("failure = %+v, want step %q caused by %q and no tenant", f, tc.step, tc.cause)
			}
			if !reflect.DeepEqual(host.ops, tc.ops) {
				t.Fatalf("operations = %v, want %v", host.ops, tc.ops)
			}
			for rid, addr := range map[uint64]string{1: moveNode1, 2: moveNode2, 3: moveNode3} {
				if host.m.Nodes[rid] != addr {
					t.Fatalf("voters = %v: replica %d on %s was lost", host.m.Nodes, rid, addr)
				}
			}
		})
	}
}

// TestExecuteRebalance_GenericMoveIsFenced pins that a membership change made
// by someone else after the move read the membership refuses its next change.
func TestExecuteRebalance_GenericMoveIsFenced(t *testing.T) {
	host := newMovingHost()
	host.requestLeaderTransferFn = nil
	host.getLeaderIDFn = func(uint64) (uint64, bool, error) {
		if len(host.ops) == 0 {
			host.m.ConfigChangeID = 11
		}
		return 1, true, nil
	}
	result, err := executeMoves(host, moveOff(moveNode2))
	if err != nil || len(result.Failures) != 1 || result.Failures[0].Step != "add-observer" ||
		!strings.Contains(result.Failures[0].Error, quicraft.ErrStaleConfigChange.Error()) {
		t.Fatalf("ExecuteRebalance = (%+v, %v), want a stale add-observer", result, err)
	}
	if len(host.ops) != 0 {
		t.Fatalf("operations = %v, want none", host.ops)
	}
}

// TestExecuteRebalance_GenericMoveContextEnds pins that the caller's context
// ends the wait for the destination.
func TestExecuteRebalance_GenericMoveContextEnds(t *testing.T) {
	host := newMovingHost()
	host.progress = func(r *quicraft.ReplicaProgress) { r.Active = r.ReplicaID != 4 }
	ctx, cancel := context.WithCancel(context.Background())
	host.onOp["observer"] = cancel
	svc := NewRebalanceService(host)
	result, err := svc.ExecuteRebalance(ctx, &RebalancePlanResult{Moves: []RebalanceMovePlan{moveOff(moveNode2)}})
	if err != nil || len(result.Failures) != 1 || result.Failures[0].Step != "catch-up" ||
		!strings.Contains(result.Failures[0].Error, context.Canceled.Error()) {
		t.Fatalf("ExecuteRebalance = (%+v, %v), want a canceled catch-up", result, err)
	}
}

// TestExecuteRebalance_GenericMoveRunsOnTheLeader pins the routing: a node
// that does not lead the shard changes nothing and names the leader.
func TestExecuteRebalance_GenericMoveRunsOnTheLeader(t *testing.T) {
	host := newMovingHost()
	host.leader = 3
	_, err := executeMoves(host, moveOff(moveNode2))
	var nle *NotLeaderError
	if !errors.As(err, &nle) || nle.LeaderID != 3 || nle.LeaderAddress != moveNode3 {
		t.Fatalf("ExecuteRebalance = %v, want *NotLeaderError naming %s", err, moveNode3)
	}
	if len(host.ops) != 0 {
		t.Fatalf("operations = %v, want none", host.ops)
	}
}

// TestExecuteRebalance_GenericMoveOffTheLeader pins that a leader that is the
// source hands leadership to the furthest replicated live voter, then names it
// as the node to run the move on, instead of removing itself.
func TestExecuteRebalance_GenericMoveOffTheLeader(t *testing.T) {
	host := newMovingHost()
	host.progress = func(r *quicraft.ReplicaProgress) {
		if r.ReplicaID == 2 {
			r.Active = false
		}
	}
	_, err := executeMoves(host, moveOff(moveNode1))
	var nle *NotLeaderError
	if !errors.As(err, &nle) || nle.LeaderAddress != moveNode3 {
		t.Fatalf("ExecuteRebalance = %v, want *NotLeaderError naming %s", err, moveNode3)
	}
	if want := []string{"transfer 3"}; !reflect.DeepEqual(host.ops, want) {
		t.Fatalf("operations = %v, want %v", host.ops, want)
	}
}

// TestExecuteRebalance_GenericMoveTransferFails pins that a refused leadership
// transfer fails the move at that step, with the membership untouched.
func TestExecuteRebalance_GenericMoveTransferFails(t *testing.T) {
	host := newMovingHost()
	host.failOp["transfer"] = errors.New("transfer refused")
	result, err := executeMoves(host, moveOff(moveNode1))
	if err != nil || len(result.Failures) != 1 || result.Failures[0].Step != "leader-transfer" {
		t.Fatalf("ExecuteRebalance = (%+v, %v), want a failed leader-transfer", result, err)
	}
	if len(host.ops) != 0 {
		t.Fatalf("operations = %v, want none", host.ops)
	}
}

// TestExecuteRebalance_LeaderRoutingAfterAChangeIsReported pins that once a
// move of this call changed a shard, a move that needs another leader is a
// reported failure: forwarding the call would lose what it did.
func TestExecuteRebalance_LeaderRoutingAfterAChangeIsReported(t *testing.T) {
	host := newMovingHost()
	host.onOp["remove"] = func() { host.leader = 3 }
	second := RebalanceMovePlan{ShardID: testGenericShard, FromNode: moveNode1, ToNode: "node5:9100"}
	host.nodeIdentity = "" // node5 has no committed identity; none is needed without a transport.
	result, err := executeMoves(host, moveOff(moveNode2), second)
	if err != nil || result.MovesCompleted != 1 || len(result.Failures) != 1 || result.Failures[0].Step != "leader-routing" {
		t.Fatalf("ExecuteRebalance = (%+v, %v), want one completed move and a leader-routing failure", result, err)
	}
}

// TestExecuteRebalance_CompletedMoveCanRunAgain pins that a plan executed again
// after a move completed changes nothing and does not count it as failed.
func TestExecuteRebalance_CompletedMoveCanRunAgain(t *testing.T) {
	host := newMovingHost()
	if _, err := executeMoves(host, moveOff(moveNode2)); err != nil {
		t.Fatalf("first run: %v", err)
	}
	before := len(host.ops)
	result, err := executeMoves(host, moveOff(moveNode2))
	if err != nil || result.MovesCompleted != 1 || result.MovesFailed != 0 {
		t.Fatalf("second run = (%+v, %v), want the move reported completed", result, err)
	}
	if len(host.ops) != before {
		t.Fatalf("the second run changed the membership: %v", host.ops[before:])
	}
}

// TestMoveGenericShard_SourceRefusals pins the refusals about the source: it
// must be a voter, and not the only one.
func TestMoveGenericShard_SourceRefusals(t *testing.T) {
	run := func(host *movingHost, from string) error {
		svc := NewRebalanceService(host).(*RebalanceService)
		changed, err := svc.moveGenericShard(context.Background(), host.NodeHostInfo(quicraft.NodeHostInfoOption{}), moveOff(from))
		if changed || len(host.ops) != 0 {
			t.Fatalf("a refused move changed the shard: changed=%t ops=%v", changed, host.ops)
		}
		return err
	}

	host := newMovingHost()
	delete(host.m.Nodes, 3)
	host.m.Observers[3] = moveNode3
	var missing *sourceReplicaNotFoundError
	if err := run(host, moveNode3); !errors.As(err, &missing) || missing.FromNode != moveNode3 {
		t.Fatalf("moving an observer = %v, want *sourceReplicaNotFoundError", err)
	}

	host = newMovingHost()
	host.m.Nodes = map[uint64]string{1: moveNode1}
	var sole *RebalanceSoleReplicaError
	if err := run(host, moveNode1); !errors.As(err, &sole) || !strings.Contains(sole.Error(), "only voter") {
		t.Fatalf("moving the only voter = %v, want *RebalanceSoleReplicaError", err)
	}
}

// planHost is a host whose nodes and shards a planner test lays out. Every
// shard's size in bytes is given; the system shard is on every node.
func planHost(nodes []string, size map[uint64]int, members map[uint64]*quicraft.Membership) *mockHost {
	system := &quicraft.Membership{Nodes: map[uint64]string{}, Identities: map[uint64]string{}}
	ids := []string{identityOne, identityTwo, identityThree, identityFour}
	for i, addr := range nodes {
		system.Nodes[uint64(i+1)], system.Identities[uint64(i+1)] = addr, ids[i]
	}
	all := maps.Clone(members)
	all[shard.ShardKV] = system
	return &mockHost{
		nodeIdentity: identityOne,
		memberships:  all,
		getNodeHostInfoFn: func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			info := &quicraft.NodeHostInfo{ShardInfoList: []quicraft.ShardInfo{{ShardID: shard.ShardKV, Nodes: system.Nodes}}}
			for id := uint64(2); id < 20; id++ {
				if m, ok := members[id]; ok {
					info.ShardInfoList = append(info.ShardInfoList, quicraft.ShardInfo{ShardID: id, Nodes: m.Nodes})
				}
			}
			return info
		},
		staleReadFn: func(_ context.Context, id uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{"": make([]byte, size[id])}, nil
		},
	}
}

func votersOn(addrs ...string) *quicraft.Membership {
	m := &quicraft.Membership{Nodes: map[uint64]string{}}
	for i, addr := range addrs {
		m.Nodes[uint64(i+1)] = addr
	}
	return m
}

// TestCreateRebalancePlan_TargetBalance lays out loads of 600, 500, 400 and
// 300 bytes (mean 450, 33.3 percent off at most) and pins that the plan is
// empty from that tolerance on, and moves shards below it.
func TestCreateRebalancePlan_TargetBalance(t *testing.T) {
	host := planHost([]string{moveNode1, moveNode2, moveNode3, moveNode4},
		map[uint64]int{2: 100, 3: 100, 4: 400, 5: 300},
		map[uint64]*quicraft.Membership{
			2: votersOn(moveNode1, moveNode2),
			3: votersOn(moveNode1, moveNode2),
			4: votersOn(moveNode1, moveNode3),
			5: votersOn(moveNode2, moveNode4),
		})
	svc := NewRebalanceService(host)
	for _, tc := range []struct {
		target float64
		moves  bool
	}{{0, true}, {10, true}, {33, true}, {34, false}, {100, false}} {
		plan, err := svc.CreateRebalancePlan(context.Background(), &RebalancePlanOptions{TargetBalance: tc.target})
		if err != nil {
			t.Fatalf("target %v: %v", tc.target, err)
		}
		if got := len(plan.Moves) > 0; got != tc.moves {
			t.Errorf("target %v planned %v, want moves: %t", tc.target, plan.Moves, tc.moves)
		}
	}
}

// TestCreateRebalancePlan_StopsWithinTargetBalance pins that the tolerance also
// ends a plan part way: fewer moves than with 0.
func TestCreateRebalancePlan_StopsWithinTargetBalance(t *testing.T) {
	members, size := map[uint64]*quicraft.Membership{}, map[uint64]int{}
	for id := uint64(2); id < 12; id++ {
		members[id], size[id] = votersOn(moveNode1, moveNode2), 100
	}
	host := planHost([]string{moveNode1, moveNode2, moveNode3}, size, members)
	svc := NewRebalanceService(host)
	count := func(target float64) int {
		plan, err := svc.CreateRebalancePlan(context.Background(), &RebalancePlanOptions{TargetBalance: target})
		if err != nil {
			t.Fatalf("target %v: %v", target, err)
		}
		return len(plan.Moves)
	}
	full, partial := count(0), count(50)
	if partial == 0 || partial >= full {
		t.Fatalf("moves: %d within 50 percent, %d as balanced as possible; want some, but fewer", partial, full)
	}
}

// TestCreateRebalancePlan_InvalidTargetBalance pins the refusal of a value that
// is no percentage, even where no plan could have a move.
func TestCreateRebalancePlan_InvalidTargetBalance(t *testing.T) {
	svc := NewRebalanceService(&mockHost{})
	for _, target := range []float64{-0.1, 100.1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		_, err := svc.CreateRebalancePlan(context.Background(), &RebalancePlanOptions{TargetBalance: target})
		var invalid *InvalidTargetBalanceError
		if !errors.As(err, &invalid) || !strings.Contains(err.Error(), "from 0 to 100") {
			t.Errorf("target %v = %v, want *InvalidTargetBalanceError", target, err)
		}
	}
}

// TestCreateRebalancePlan_NamesOnlyMovesThatCanRun gives node1 the load and
// every other node a reason to be refused, one at a time, and pins that the
// move goes to the node left over, or is not planned, with MaxMoves unspent.
func TestCreateRebalancePlan_NamesOnlyMovesThatCanRun(t *testing.T) {
	nodes := []string{moveNode1, moveNode2, moveNode3}
	with := func(edit func(m *quicraft.Membership)) *quicraft.Membership {
		m := votersOn(moveNode1, "elsewhere:9100")
		edit(m)
		return m
	}
	for _, tc := range []struct {
		name    string
		blocked *quicraft.Membership
	}{
		{"voter", with(func(m *quicraft.Membership) { m.Nodes[3], m.Nodes[4] = moveNode2, moveNode3 })},
		{"observer", with(func(m *quicraft.Membership) { m.Observers = map[uint64]string{3: moveNode2, 4: moveNode3} })},
		{"witness", with(func(m *quicraft.Membership) { m.Witnesses = map[uint64]string{3: moveNode2, 4: moveNode3} })},
		{"removed host", with(func(m *quicraft.Membership) {
			m.RemovedIdentities = map[uint64]string{3: identityTwo, 4: identityThree}
		})},
		{"only voter", votersOn(moveNode1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := map[uint64]*quicraft.Membership{2: tc.blocked, 3: votersOn(moveNode1, "elsewhere:9100")}
			host := planHost(nodes, map[uint64]int{shard.ShardKV: 10, 2: 1000, 3: 1000}, members)
			view := host.getNodeHostInfoFn
			// The hosting nodes the planner must read from the committed
			// membership are not in this host's view, and "elsewhere" is no
			// candidate.
			host.getNodeHostInfoFn = func(o quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
				info := view(o)
				for i := range info.ShardInfoList {
					if info.ShardInfoList[i].ShardID != shard.ShardKV {
						info.ShardInfoList[i].Nodes = map[uint64]string{1: moveNode1}
					}
				}
				return info
			}
			plan, err := NewRebalanceService(host).CreateRebalancePlan(context.Background(), &RebalancePlanOptions{MaxMoves: 1})
			if err != nil {
				t.Fatalf("CreateRebalancePlan: %v", err)
			}
			if len(plan.Moves) != 1 || plan.Moves[0].ShardID != 3 {
				t.Fatalf("plan = %+v, want the one move of shard 3", plan.Moves)
			}
		})
	}
}

// TestCreateRebalancePlan_UnreadableMembership pins that a membership that
// cannot be read fails the plan instead of naming a target it might refuse.
func TestCreateRebalancePlan_UnreadableMembership(t *testing.T) {
	host := planHost([]string{moveNode1, moveNode2}, map[uint64]int{2: 100},
		map[uint64]*quicraft.Membership{2: votersOn(moveNode1, "elsewhere:9100")})
	host.membershipErr = errors.New("no leader")
	_, err := NewRebalanceService(host).CreateRebalancePlan(context.Background(), nil)
	var planErr *RebalancePlanError
	var readErr *cluster.MembershipReadError
	if !errors.As(err, &planErr) || !errors.As(err, &readErr) || readErr.ShardID != 2 {
		t.Fatalf("CreateRebalancePlan = %v, want *RebalancePlanError over *cluster.MembershipReadError", err)
	}
}
