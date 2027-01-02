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

package server

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// foundingShard is the dedicated shard the founding tests place, of database
// "app" of tenant "rt".
const foundingShard = uint64(1000)

// foundingNode is one node of a foundingCluster.
type foundingNode struct {
	id   uint64
	addr string
	host *quicraft.Host
	reg  *seal.BarrierRegistry
	tb   *seal.TenantBarrier
	f    *RaftBackendFactory
	r    *TenantShardReconciler
}

// foundingCluster is n connected hosts that share one placement table, each
// with its own factory and reconciler. The tenant's barrier is open on every
// node until a test seals it.
type foundingCluster struct {
	store *placement.Store
	nodes []*foundingNode
}

func newFoundingCluster(t *testing.T, n int) *foundingCluster {
	t.Helper()
	hosts := raftharness.NewCluster(t, n)
	c := &foundingCluster{store: newPlacementStore(t)}
	for i, host := range hosts.Hosts {
		node := &foundingNode{id: uint64(i + 1), addr: hosts.Addrs[i], host: host, reg: newVolumePooledRegistry(t)}
		_, node.tb = registerVolumeTenant(t, node.reg, "rt")
		node.f = NewRaftBackendFactory(host, node.id, node.addr, node.reg, newFakeRaftInfoSource(), volTestLogger(),
			WithPlacementInfoSource(c.store, node.addr, node.reg.LocalTenantDataRoot))
		t.Cleanup(func() { _ = node.f.CloseAll() })
		node.r = NewTenantShardReconciler(c.store, node.f, node.addr, volTestLogger(),
			WithBarrierReadiness(node.reg), WithJoinObserver(node.f), WithPromoter(newRaftPromoter(host, nil)))
		c.nodes = append(c.nodes, node)
	}
	return c
}

// place writes the entry a create leaves: every node an observer, the group
// not founded, and wanted voters.
func (c *foundingCluster) place(t *testing.T, wanted int) {
	t.Helper()
	c.put(t, wanted, func(uint64, *placement.Placement, *placement.Replica) {})
}

// put writes an entry like place's, after edit changed it for each replica.
func (c *foundingCluster) put(t *testing.T, wanted int, edit func(id uint64, p *placement.Placement, r *placement.Replica)) {
	t.Helper()
	p := &placement.Placement{
		TenantID: "rt", Database: "app", ShardID: foundingShard, RF: wanted,
	}
	for _, node := range c.nodes {
		r := placement.Replica{ReplicaID: node.id, NodeID: node.addr, RaftAddr: node.addr, State: placement.ReplicaStateObserver}
		edit(node.id, p, &r)
		p.Replicas = append(p.Replicas, r)
	}
	if err := c.store.Put(context.Background(), p); err != nil {
		t.Fatalf("placement Put: %v", err)
	}
}

// entry reads the placement entry.
func (c *foundingCluster) entry(t *testing.T) *placement.Placement {
	t.Helper()
	p, err := c.store.Get(context.Background(), "rt", "app")
	if err != nil {
		t.Fatalf("placement Get: %v", err)
	}
	return p
}

// members reads the group's committed membership on node, which serves it.
func (c *foundingCluster) members(t *testing.T, node *foundingNode) *quicraft.Membership {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	m, err := node.host.SyncGetShardMembership(ctx, foundingShard)
	if err != nil {
		t.Fatalf("membership read on node %d: %v", node.id, err)
	}
	return m
}

// reconcileUntil runs passes on every node until done.
func (c *foundingCluster) reconcileUntil(t *testing.T, what string, done func(p *placement.Placement) bool) *placement.Placement {
	t.Helper()
	deadline := time.Now().Add(raftharness.Bound)
	for {
		for _, node := range c.nodes {
			node.r.ReconcileOnce(context.Background())
		}
		p := c.entry(t)
		if done(p) {
			return p
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: never reached; the entry is %+v", what, p)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// inState counts the entry's replicas in state.
func inState(p *placement.Placement, state placement.ReplicaState) int {
	n := 0
	for _, r := range p.Replicas {
		if r.State == state {
			n++
		}
	}
	return n
}

// requireFoundedBy fails unless the entry's group is founded, with replica id
// as its only voter and its leader.
func requireFoundedBy(t *testing.T, p *placement.Placement, id uint64) {
	t.Helper()
	if !p.Founded() || p.LeaderReplicaID != id || inState(p, placement.ReplicaStateActive) != 1 {
		t.Fatalf("entry = %+v, want it founded by replica %d alone", p, id)
	}
	for _, r := range p.Replicas {
		if r.State == placement.ReplicaStateActive && r.ReplicaID != id {
			t.Fatalf("replica %d is the voter, want %d", r.ReplicaID, id)
		}
	}
}

// requireOnlyVoter fails unless id is the group's only member, as node, which
// serves the group, has it committed.
func (c *foundingCluster) requireOnlyVoter(t *testing.T, node *foundingNode, id uint64) {
	t.Helper()
	m := c.members(t, node)
	if _, ok := m.Nodes[id]; !ok || len(m.Nodes) != 1 || len(m.Observers) != 0 {
		t.Fatalf("group has voters %v and observers %v, want replica %d alone", m.Nodes, m.Observers, id)
	}
}

// writeKey stores k=v through the first node that takes the write.
func (c *foundingCluster) writeKey(t *testing.T, k, v string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	require.Eventually(t, func() bool {
		for _, node := range c.nodes {
			svcs, err := node.f.Services(ctx, "rt", "app")
			if err == nil && svcs.KV.Put(ctx, k, []byte(v)) == nil {
				return true
			}
		}
		return false
	}, raftharness.Bound, 20*time.Millisecond, "no node took the write of %s", k)
}

// requireKey waits until some node reads k as v.
func (c *foundingCluster) requireKey(t *testing.T, k, v string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	require.Eventually(t, func() bool {
		for _, node := range c.nodes {
			svcs, err := node.f.Services(ctx, "rt", "app")
			if err != nil {
				continue
			}
			if got, gerr := svcs.KV.Get(ctx, k); gerr == nil && string(got) == v {
				return true
			}
		}
		return false
	}, raftharness.Bound, 20*time.Millisecond, "no node reads %s", k)
}

// The first placed node on which the tenant's barrier is open founds the
// group, with itself as the only member, whatever its place in the entry. A
// node whose barrier is sealed starts nothing.
func TestReconcile_FirstOpenNodeFounds(t *testing.T) {
	c := newFoundingCluster(t, 3)
	c.place(t, 3)
	ctx := context.Background()
	for _, i := range []int{0, 2} {
		if err := c.nodes[i].tb.Seal(); err != nil {
			t.Fatalf("Seal on node %d: %v", c.nodes[i].id, err)
		}
	}

	c.nodes[0].r.ReconcileOnce(ctx)
	if p := c.entry(t); p.Founded() || inState(p, placement.ReplicaStateActive) != 0 {
		t.Fatalf("a node whose barrier is sealed took the founding: %+v", p)
	}
	open := c.nodes[1]
	open.r.ReconcileOnce(ctx)
	requireFoundedBy(t, c.entry(t), open.id)
	c.requireOnlyVoter(t, open, open.id)
	c.nodes[2].r.ReconcileOnce(ctx)
	for _, i := range []int{0, 2} {
		if got := c.nodes[i].f.ListOnHost(); len(got) != 0 {
			t.Fatalf("node %d, whose barrier is sealed, runs %v", c.nodes[i].id, got)
		}
	}
}

// Every placed node is open and starts at the same time: the entry's
// compare-and-swap lets one found the group, and the others join it.
func TestReconcile_TwoOpenNodesOneFounds(t *testing.T) {
	c := newFoundingCluster(t, 3)
	c.place(t, 3)
	var (
		wg   sync.WaitGroup
		errs = make([]error, len(c.nodes))
	)
	for i, node := range c.nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = node.f.Attach(context.Background(), "rt", "app")
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("concurrent starts: %v", err)
	}

	p := c.entry(t)
	founder := c.nodes[p.LeaderReplicaID-1]
	requireFoundedBy(t, p, founder.id)
	c.requireOnlyVoter(t, founder, founder.id)
	for _, node := range c.nodes {
		if joining := node.f.IsShardJoining(foundingShard); joining != (node != founder) {
			t.Fatalf("node %d joining = %v, with node %d the founder", node.id, joining, founder.id)
		}
	}
}

// The leader of a founded group adds every other placed replica to it as an
// observer, with the identity its host has in the system shard.
func TestReconcile_LeaderAddsPlacedObservers(t *testing.T) {
	c := newFoundingCluster(t, 3)
	c.place(t, 3)
	leader := c.nodes[0]
	for _, node := range c.nodes {
		if err := node.f.Attach(context.Background(), "rt", "app"); err != nil {
			t.Fatalf("start on node %d: %v", node.id, err)
		}
	}
	c.requireOnlyVoter(t, leader, leader.id)

	// Only the leader's passes run: a node reports itself caught up in its
	// own pass, so no observer is promoted here.
	var m *quicraft.Membership
	require.Eventually(t, func() bool {
		leader.r.ReconcileOnce(context.Background())
		m = c.members(t, leader)
		return len(m.Observers) == 2
	}, raftharness.Bound, 20*time.Millisecond, "the leader never added the placed observers")
	if len(m.Nodes) != 1 {
		t.Fatalf("voters = %v, want the founder alone", m.Nodes)
	}
	sys, err := leader.host.SyncGetShardMembership(context.Background(), shard.ShardKV)
	if err != nil {
		t.Fatalf("system membership: %v", err)
	}
	for _, node := range c.nodes[1:] {
		if m.Observers[node.id] != node.addr || m.Identities[node.id] != sys.Identities[node.id] {
			t.Fatalf("observer %d = %q, identity %q; want %q, identity %q", node.id,
				m.Observers[node.id], m.Identities[node.id], node.addr, sys.Identities[node.id])
		}
	}
}

// Observers are promoted while the group has fewer voters than the entry
// wants: a group of three placed replicas that wants two keeps the third as an
// observer, and one that wants three ends with three voters.
func TestReconcile_PromotesUpToTheWantedNumber(t *testing.T) {
	for _, tc := range []struct {
		name   string
		wanted int
	}{{"fewer than placed", 2}, {"every placed replica", 3}} {
		t.Run(tc.name, func(t *testing.T) {
			c := newFoundingCluster(t, 3)
			c.place(t, tc.wanted)
			settled := func(p *placement.Placement) bool {
				return inState(p, placement.ReplicaStateActive) == tc.wanted && inState(p, placement.ReplicaStateObserver) == 0
			}
			c.reconcileUntil(t, "the wanted voters", settled)
			c.writeKey(t, "k", "v")
			// Later passes promote no more.
			for range 5 {
				p := c.reconcileUntil(t, "a settled group", settled)
				if got := inState(p, placement.ReplicaStateObserverReady); got != 3-tc.wanted {
					t.Fatalf("observers = %d, want %d", got, 3-tc.wanted)
				}
			}
			var m *quicraft.Membership
			require.Eventually(t, func() bool {
				for _, node := range c.nodes {
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					got, err := node.host.SyncGetShardMembership(ctx, foundingShard)
					cancel()
					if err == nil {
						m = got
						return true
					}
				}
				return false
			}, raftharness.Bound, 20*time.Millisecond, "no node reads the membership")
			if len(m.Nodes) != tc.wanted || len(m.Observers) != 3-tc.wanted {
				t.Fatalf("group has voters %v and observers %v, want %d and %d", m.Nodes, m.Observers, tc.wanted, 3-tc.wanted)
			}
			c.requireKey(t, "k", "v")
		})
	}
}

// A node that holds no replica record of a founded group joins it, whatever
// its replica's state in the entry, and never starts a second group: not
// beside the running one, and not when it was the group's only replica.
func TestReconcile_FoundedGroupIsNotFoundedAgain(t *testing.T) {
	t.Run("beside the running group", func(t *testing.T) {
		c := newFoundingCluster(t, 2)
		c.place(t, 2)
		founder, wiped := c.nodes[1], c.nodes[0]
		if err := founder.f.Attach(context.Background(), "rt", "app"); err != nil {
			t.Fatalf("start on the founder: %v", err)
		}
		requireFoundedBy(t, c.entry(t), founder.id)
		// The other node was a voter before its disk was lost.
		voters := *c.entry(t)
		voters.Replicas = append([]placement.Replica(nil), voters.Replicas...)
		voters.Replicas[0].State = placement.ReplicaStateActive
		if err := c.store.Put(context.Background(), &voters); err != nil {
			t.Fatalf("placement Put: %v", err)
		}
		wiped.r.ReconcileOnce(context.Background())
		if !wiped.f.IsShardJoining(foundingShard) {
			t.Fatal("a node without a record of the founded group did not join it")
		}
		if p := c.entry(t); !p.Founded() || p.LeaderReplicaID != founder.id {
			t.Fatalf("entry = %+v, want it founded by replica %d still", p, founder.id)
		}
		c.requireOnlyVoter(t, founder, founder.id)
	})
	t.Run("the only replica, its record gone", func(t *testing.T) {
		c := newFoundingCluster(t, 1)
		c.put(t, 1, func(id uint64, p *placement.Placement, r *placement.Replica) {
			p.LeaderReplicaID, r.State = id, placement.ReplicaStateActive
		})
		node := c.nodes[0]
		node.r.ReconcileOnce(context.Background())
		if node.f.LeadsShard("rt", "app") {
			t.Fatal("a node without a record founded the group again")
		}
		if node.f.HasReplicaRecord(foundingShard, node.id) && !node.f.IsShardJoining(foundingShard) {
			t.Fatal("a node without a record started the founded group as a member")
		}
	})
}

// A group every node was placed in as a voter and none ever started, as an
// entry of an earlier release may say: no node founds it again, and each
// answers with a typed refusal once its wait for a leader is over. The entry
// stays as it is.
func TestReconcile_FoundedGroupWithoutALogIsRefused(t *testing.T) {
	c := newFoundingCluster(t, 3)
	c.put(t, 3, func(_ uint64, p *placement.Placement, r *placement.Replica) {
		p.LeaderReplicaID, r.State = 1, placement.ReplicaStateActive
	})
	before := c.entry(t)
	ctx := context.Background()
	for _, node := range c.nodes {
		if err := node.f.Attach(ctx, "rt", "app"); err != nil {
			t.Fatalf("node %d refused the replica before its wait was over: %v", node.id, err)
		}
		node.endLeaderWait()
	}
	for _, node := range c.nodes {
		node.r.ReconcileOnce(ctx)
		_, err := node.f.Services(ctx, "rt", "app")
		var refusal *unansweredReplicaError
		if !errors.As(err, &refusal) || refusal.replicaID != node.id || refusal.shardID != foundingShard ||
			!errors.Is(err, ErrTenantShardNoLeader) {
			t.Fatalf("node %d answers %v, want the refusal of its replica", node.id, err)
		}
		if !strings.Contains(err.Error(), "no log of the group on this node") {
			t.Fatalf("the refusal does not say what the node lacks: %v", err)
		}
	}
	if got := c.entry(t); !reflect.DeepEqual(got, before) {
		t.Fatalf("the entry changed from %+v to %+v", before, got)
	}
}

// A voter that lost its log is served again as soon as the group's leader
// answers it, however long that took.
func TestReconcile_VoterWithoutALogIsServedOnceAnswered(t *testing.T) {
	c := newFoundingCluster(t, 2)
	c.place(t, 2)
	founder, wiped := c.nodes[0], c.nodes[1]
	ctx := context.Background()
	if err := founder.f.Attach(ctx, "rt", "app"); err != nil {
		t.Fatalf("start on the founder: %v", err)
	}
	p := *c.entry(t)
	p.Replicas = append([]placement.Replica(nil), p.Replicas...)
	p.Replicas[1].State = placement.ReplicaStateActive
	if err := c.store.Put(ctx, &p); err != nil {
		t.Fatalf("placement Put: %v", err)
	}
	if err := wiped.f.Attach(ctx, "rt", "app"); err != nil {
		t.Fatalf("start of the voter: %v", err)
	}
	wiped.endLeaderWait()
	if err := wiped.f.Attach(ctx, "rt", "app"); !errors.Is(err, ErrTenantShardNoLeader) {
		t.Fatalf("the voter no leader has answered: %v, want its refusal", err)
	}
	if err := newRaftPromoter(founder.host, nil).AddObserver(ctx, foundingShard, wiped.id, wiped.addr); err != nil {
		t.Fatalf("AddObserver: %v", err)
	}
	require.Eventually(t, func() bool { return wiped.f.Attach(ctx, "rt", "app") == nil },
		raftharness.Bound, 20*time.Millisecond, "the voter is refused although its leader answers")
}

// endLeaderWait ends the node's wait for a leader of the founding shard now.
func (n *foundingNode) endLeaderWait() {
	n.f.mu.Lock()
	defer n.f.mu.Unlock()
	n.f.shards[raftShardKey{tenantID: "rt", database: "app"}].unansweredFrom = time.Now()
}

// A founder that stopped before the entry recorded the founding goes on with
// it when it returns, from its log where it had started the group. No other
// node takes the founding over meanwhile.
func TestReconcile_FoundingInterruptedGoesOn(t *testing.T) {
	for _, tc := range []struct {
		name    string
		started bool
	}{{"claimed, not started", false}, {"started, not recorded", true}} {
		t.Run(tc.name, func(t *testing.T) {
			c := newFoundingCluster(t, 2)
			c.place(t, 2)
			founder, other := c.nodes[0], c.nodes[1]
			ctx := context.Background()

			plan, err := founder.f.planStart(ctx, "rt", "app", true)
			if err != nil {
				t.Fatalf("planStart: %v", err)
			}
			if tc.started {
				founder.f.mu.Lock()
				rs, serr := founder.f.startShardAsMember(plan)
				founder.f.mu.Unlock()
				if serr != nil {
					t.Fatalf("start of the founder: %v", serr)
				}
				if err := WaitForShardServing(ctx, founder.host, foundingShard); err != nil {
					t.Fatalf("the founder never served: %v", err)
				}
				if err := founder.f.stopShard(rs); err != nil {
					t.Fatalf("stop of the founder: %v", err)
				}
			}
			if got := founder.f.HasReplicaRecord(foundingShard, founder.id); got != tc.started {
				t.Fatalf("the founder's record = %v, want %v", got, tc.started)
			}

			other.r.ReconcileOnce(ctx)
			p := c.entry(t)
			if id, founding := foundingReplica(p); !founding || id != founder.id {
				t.Fatalf("the founding is with replica %d (%v), want it left with %d", id, founding, founder.id)
			}
			if !other.f.IsShardJoining(foundingShard) {
				t.Fatal("the other node did not start as a joiner")
			}

			founder.r.ReconcileOnce(ctx)
			if p := c.entry(t); !p.Founded() || p.LeaderReplicaID != founder.id {
				t.Fatalf("entry = %+v, want it founded by replica %d", p, founder.id)
			}
			c.reconcileUntil(t, "both voters", func(p *placement.Placement) bool {
				return inState(p, placement.ReplicaStateActive) == 2
			})
		})
	}
}

// A group that was founded from a list of members goes on from its log on
// every node: same voters, same data, and no change of the entry.
func TestReconcile_EntryFoundedFromAListGoesOn(t *testing.T) {
	c := newFoundingCluster(t, 3)
	c.put(t, 3, func(_ uint64, p *placement.Placement, r *placement.Replica) {
		p.LeaderReplicaID, r.State = 1, placement.ReplicaStateActive
	})
	ctx := context.Background()
	started := make([]*raftShard, len(c.nodes))
	for i, node := range c.nodes {
		started[i] = foundFromList(t, node.f, "rt", "app")
	}
	require.Eventually(t, func() bool {
		for _, rs := range started {
			wctx, cancel := context.WithTimeout(ctx, time.Second)
			err := rs.services.KV.Put(wctx, "k", []byte("v"))
			cancel()
			if err == nil {
				return true
			}
		}
		return false
	}, raftharness.Bound, 20*time.Millisecond, "the group founded from a list never took a write")
	for i, node := range c.nodes {
		if err := node.f.stopShard(started[i]); err != nil {
			t.Fatalf("stop on node %d: %v", node.id, err)
		}
	}
	before := c.entry(t)

	// Each start waits for a leader, which needs two of the three.
	var wg sync.WaitGroup
	for _, node := range c.nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			node.r.ReconcileOnce(ctx)
		}()
	}
	wg.Wait()
	for _, node := range c.nodes {
		if got := node.f.ListStarted(); len(got) != 1 {
			t.Fatalf("node %d runs %v, want the group", node.id, got)
		}
		if node.f.IsShardJoining(foundingShard) {
			t.Fatalf("node %d joins the group it holds the log of", node.id)
		}
	}
	c.requireKey(t, "k", "v")
	for _, node := range c.nodes {
		node.r.ReconcileOnce(ctx)
	}
	require.Equal(t, before, c.entry(t), "the entry changed")
	if m := c.members(t, c.nodes[0]); len(m.Nodes) != 3 || len(m.Observers) != 0 {
		t.Fatalf("group has voters %v and observers %v, want the three voters it was founded with", m.Nodes, m.Observers)
	}
}

// A drop's own resolution founds a group nobody founded, so that the drop can
// fence and finish; every other resolution of a dropping entry is refused and
// founds nothing.
func TestFounderOf_DroppingEntryIsFoundedForTheDropAlone(t *testing.T) {
	c := newFoundingCluster(t, 1)
	c.put(t, 1, func(_ uint64, p *placement.Placement, _ *placement.Replica) { p.Dropping = true })
	node := c.nodes[0]
	if _, err := node.f.Services(context.Background(), "rt", "app"); err == nil {
		t.Fatal("a dropping database was resolved")
	}
	if p := c.entry(t); p.Founded() || inState(p, placement.ReplicaStateActive) != 0 {
		t.Fatalf("a refused resolution took the founding: %+v", p)
	}
	if _, err := node.f.FenceServices(context.Background(), "rt", "app", ""); err != nil {
		t.Fatalf("FenceServices = %v, want the group founded for the drop", err)
	}
	if p := c.entry(t); !p.Founded() || !p.Dropping {
		t.Fatalf("entry = %+v, want it founded and still dropping", p)
	}
}

// A claim made from an entry that changed since is declined, and the founding
// is settled from the entry as it is: taken, gone to another node, or on
// another shard.
func TestFounderOf_LostSwapReadsTheEntryAgain(t *testing.T) {
	ctx := context.Background()
	entry := func(shardID uint64, taken string) *placement.Placement {
		p := &placement.Placement{TenantID: "rt", Database: "app", ShardID: shardID, RF: 2}
		for i, addr := range []string{"a:1", "b:1"} {
			r := placement.Replica{ReplicaID: uint64(i + 1), NodeID: addr, RaftAddr: addr, State: placement.ReplicaStateObserver}
			if addr == taken {
				r.State = placement.ReplicaStateActive
			}
			p.Replicas = append(p.Replicas, r)
		}
		return p
	}
	elsewhere := entry(1, "")
	elsewhere.Replicas = elsewhere.Replicas[1:]
	for _, tc := range []struct {
		name    string
		stored  *placement.Placement
		founder uint64
		refused bool
	}{
		{"another node has the founding", entry(1, "b:1"), 2, false},
		{"another shard has the name", entry(2, ""), 0, true},
		{"this node is no replica any more", elsewhere, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newPlacementStore(t)
			if err := store.Put(ctx, tc.stored); err != nil {
				t.Fatalf("Put: %v", err)
			}
			src := &placementRaftInfoSource{store: store, localNodeID: "a:1", timeout: placementResolveTimeout}
			got, err := src.founderOf(ctx, entry(1, ""), true)
			if tc.refused {
				if err == nil {
					t.Fatalf("founderOf = %+v, want it refused", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("founderOf: %v", err)
			}
			if id, founding := foundingReplica(got); !founding || id != tc.founder {
				t.Fatalf("founder = %d (%v), want %d", id, founding, tc.founder)
			}
		})
	}
}

// markFounded records only the group its caller founds: it is done where the
// entry says so already, and a conflict where the entry names another shard or
// another founder.
func TestMarkFounded_RefusesAnotherGroup(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		entry    placement.Placement
		conflict bool
	}{
		{"claimed here", placement.Placement{ShardID: 1, RF: 1, Replicas: []placement.Replica{{ReplicaID: 1}}}, false},
		{"recorded already", placement.Placement{ShardID: 1, RF: 1, LeaderReplicaID: 1, Replicas: []placement.Replica{{ReplicaID: 1}}}, false},
		{"another founder", placement.Placement{ShardID: 1, RF: 1, Replicas: []placement.Replica{{ReplicaID: 2}}}, true},
		{"another shard", placement.Placement{ShardID: 2, RF: 1, Replicas: []placement.Replica{{ReplicaID: 1}}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newPlacementStore(t)
			tc.entry.TenantID, tc.entry.Database = "rt", "app"
			if err := store.Put(ctx, &tc.entry); err != nil {
				t.Fatalf("Put: %v", err)
			}
			src := &placementRaftInfoSource{store: store, localNodeID: "a:1", timeout: placementResolveTimeout}
			err := src.markFounded(ctx, "rt", "app", 1, 1)
			var conflict *placement.ConflictError
			if errors.As(err, &conflict) != tc.conflict || (err != nil) != tc.conflict {
				t.Fatalf("markFounded = %v, want a conflict: %v", err, tc.conflict)
			}
			got, gerr := store.Get(ctx, "rt", "app")
			if gerr != nil {
				t.Fatalf("Get: %v", gerr)
			}
			if got.Founded() == tc.conflict {
				t.Fatalf("founded = %v after markFounded = %v", got.Founded(), err)
			}
		})
	}
}
