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
	"fmt"
	"slices"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// clusterRaftHost makes member changes on a real Raft host.
type clusterRaftHost struct {
	RaftHost // the methods the converger must not call
	host     *quicraft.Host
}

func (h clusterRaftHost) LeaderReplicaID(_ context.Context, shardID uint64) (uint64, bool, error) {
	return h.host.LeaderID(shardID)
}

func (h clusterRaftHost) RequestLeaderTransfer(ctx context.Context, shardID, target uint64) error {
	return h.host.RequestLeaderTransfer(ctx, shardID, target)
}

func (h clusterRaftHost) AddObserver(ctx context.Context, shardID, replicaID uint64, raftAddr string) error {
	identity, err := ResolveMemberIdentity(ctx, h.host, shardID, replicaID, raftAddr, "")
	if err != nil {
		return err
	}
	rs, err := h.host.RequestAddObserverWithIdentity(ctx, shardID, replicaID, raftAddr, identity, 0)
	return committed(ctx, rs, err)
}

func (h clusterRaftHost) RemoveFollowerNode(ctx context.Context, shardID, replicaID uint64) error {
	rs, err := h.host.RequestRemoveNode(ctx, shardID, replicaID, 0)
	return committed(ctx, rs, err)
}

// committed waits for a requested member change and returns its outcome.
func committed(ctx context.Context, rs *quicraft.RequestState, err error) error {
	if err != nil {
		return err
	}
	defer rs.Release()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case res := <-rs.ResultC():
		return res.Err
	}
}

// TestConverge_RealGroupLosesNoWrite changes the policy under a real
// three-voter group, so that it refuses the node of the group's leader, while
// a client keeps writing. The group ends on the three admitted nodes, and
// each of them has every write that was acknowledged.
func TestConverge_RealGroupLosesNoWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*raftharness.Bound)
	defer cancel()

	c := raftharness.NewCluster(t, 4)
	voters := map[uint64]string{}
	founders := map[uint64]string{}
	p := &placement.Placement{TenantID: convergeTenant, Database: "orders", ShardID: convergeShard, RF: 3, LeaderReplicaID: 1}
	for id := uint64(1); id <= 3; id++ {
		addr := c.Addrs[id-1]
		voters[id], founders[id] = addr, c.Identities[id]
		p.Replicas = append(p.Replicas, placement.Replica{ReplicaID: id, NodeID: addr, RaftAddr: addr, State: placement.ReplicaStateActive})
	}
	for id := uint64(1); id <= 3; id++ {
		if err := c.Hosts[id-1].StartShard(voters, false, c.CreateFn(),
			quicraftconfig.Config{ShardID: convergeShard, ReplicaID: id, MemberIdentities: founders}); err != nil {
			t.Fatalf("StartShard(node %d): %v", id, err)
		}
	}
	c.WaitReadable(t, convergeShard, c.Hosts[:3]...)

	// The policy now refuses the node that leads.
	leader, _ := waitForLeaderExcept(t, c.Hosts[:3], convergeShard, nil)
	refused := c.Addrs[leader]
	kv := newMemPlacementKV()
	plain, err := placement.NewStore(kv)
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.Put(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := kv.Put(ctx, placementpolicy.Prefix+convergeTenant, []byte("policy")); err != nil {
		t.Fatal(err)
	}
	store, err := placement.NewStore(guardedMemPlacementKV{kv}, placement.WithReplicaAdmission(placement.ReplicaAdmission{
		RecordKey: func(id string) string { return placementpolicy.Prefix + id },
		Admit: func(_ context.Context, id, raftAddr string) error {
			if raftAddr == refused {
				return &placementpolicy.NodeRefusedError{Tenant: id, Node: raftAddr, Reason: placementpolicy.ReasonNotInSet}
			}
			return nil
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	topology := make([]placement.NodeLoad, 0, len(c.Addrs))
	for _, addr := range c.Addrs {
		topology = append(topology, placement.NodeLoad{NodeID: addr, RaftAddr: addr, Healthy: true})
	}
	convergers := make([]*PlacementConverger, 0, len(c.Hosts))
	for i, h := range c.Hosts {
		db := &DatabaseService{raftHost: clusterRaftHost{host: h}, logger: testLogger()}
		confine(t, db, store, topology)
		convergers = append(convergers, NewPlacementConverger(db, alwaysEnabledHost{raftbackend.New(h)}, c.Addrs[i]))
	}

	stopWriting := make(chan struct{})
	acknowledged := make(chan int, 1)
	go func() {
		n := 0
		for {
			select {
			case <-stopWriting:
				acknowledged <- n
				return
			case <-ctx.Done():
				acknowledged <- n
				return
			case <-time.After(5 * time.Millisecond):
			}
			for _, h := range c.Hosts {
				putCtx, done := context.WithTimeout(ctx, time.Second)
				err := NewKVService(alwaysEnabledHost{raftbackend.New(h)}, convergeShard).Put(putCtx, writeKey(n), []byte("v"))
				done()
				if err == nil {
					n++
					break
				}
			}
		}
	}()

	joined := false
	for {
		for _, conv := range convergers {
			conv.convergeOnce(ctx)
		}
		now, err := store.Get(ctx, convergeTenant, "orders")
		if err != nil {
			t.Fatalf("placement Get: %v", err)
		}
		if len(now.Replicas) == 3 && !slices.Contains(replicaAddrs(now), refused) {
			break
		}
		if i := slices.IndexFunc(now.Replicas, func(r placement.Replica) bool { return r.RaftAddr == c.Addrs[3] }); i >= 0 && !joined {
			joinAndPromote(t, ctx, c, store, now, i)
			joined = true
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the group did not converge: %+v", now)
		case <-time.After(50 * time.Millisecond):
		}
	}
	// The group also takes writes in its new shape.
	time.Sleep(200 * time.Millisecond)
	close(stopWriting)
	writes := <-acknowledged
	if writes == 0 {
		t.Fatal("no write was acknowledged")
	}

	var admitted []string
	for i, addr := range c.Addrs {
		if addr == refused {
			continue
		}
		admitted = append(admitted, addr)
		c.WaitReadable(t, convergeShard, c.Hosts[i])
		got, err := c.Hosts[i].SyncRead(ctx, convergeShard, &statemachine.PrefixQuery{})
		if err != nil {
			t.Fatalf("SyncRead on %s: %v", addr, err)
		}
		data, ok := got.(map[string][]byte)
		if !ok {
			t.Fatalf("SyncRead on %s = %T", addr, got)
		}
		for n := range writes {
			if string(data[writeKey(n)]) != "v" {
				t.Fatalf("%s lost acknowledged write %d of %d", addr, n, writes)
			}
		}
	}
	slices.Sort(admitted)
	newLeader, _ := waitForLeaderExcept(t, c.Hosts, convergeShard, map[uint64]bool{uint64(leader + 1): true})
	if got := shardVoters(t, ctx, c.Hosts[newLeader], convergeShard); !slices.Equal(got, admitted) {
		t.Fatalf("voters %v, want the admitted nodes %v", got, admitted)
	}
}

func writeKey(n int) string { return fmt.Sprintf("write-%06d", n) }

// joinAndPromote does for replica i of now, which the converger placed on the
// last node, what that node's and the leader's placement reconcilers do:
// start it, wait until it caught up, make it a voter and record that.
func joinAndPromote(t *testing.T, ctx context.Context, c *raftharness.Cluster, store *placement.Store, now *placement.Placement, i int) {
	t.Helper()
	r := now.Replicas[i]
	last := c.Hosts[len(c.Hosts)-1]
	if err := last.StartShard(nil, true, c.CreateFn(),
		quicraftconfig.Config{ShardID: convergeShard, ReplicaID: r.ReplicaID, IsObserver: true, MemberIdentities: c.Identities}); err != nil {
		t.Fatalf("StartShard(replica %d): %v", r.ReplicaID, err)
	}
	c.WaitReadable(t, convergeShard, last)
	leader, _ := waitForLeaderExcept(t, c.Hosts, convergeShard, nil)
	h := c.Hosts[leader]
	identity, err := ResolveMemberIdentity(ctx, h, convergeShard, r.ReplicaID, r.RaftAddr, "")
	if err != nil {
		t.Fatalf("ResolveMemberIdentity: %v", err)
	}
	rs, err := h.RequestAddNodeWithIdentity(ctx, convergeShard, r.ReplicaID, r.RaftAddr, identity, 0)
	if err := committed(ctx, rs, err); err != nil {
		t.Fatalf("promoting replica %d: %v", r.ReplicaID, err)
	}
	next := *now
	next.Replicas = slices.Clone(now.Replicas)
	next.Replicas[i].State = placement.ReplicaStateActive
	if ok, err := store.CompareAndSwapPlacement(ctx, now, &next); err != nil || !ok {
		t.Fatalf("recording the promotion = (%v, %v)", ok, err)
	}
}
