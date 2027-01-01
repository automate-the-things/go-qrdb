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

package placement

import (
	"context"
	"encoding/json"
	"testing"
)

// TestPlace_ObserversUntilOneFounds: a new placement names observers only,
// the number of voters its tenant asked for, and no founder, so no node can
// take it for a group that already exists.
func TestPlace_ObserversUntilOneFounds(t *testing.T) {
	s := newScheduler(t, []NodeLoad{
		{NodeID: "n1", RaftAddr: "n1:1", Bytes: 1, Healthy: true},
		{NodeID: "n2", RaftAddr: "n2:1", Bytes: 2, Healthy: true},
		{NodeID: "n3", RaftAddr: "n3:1", Bytes: 3, Healthy: true},
	})
	for _, rf := range []int{1, 3} {
		p, err := s.Place(context.Background(), baseRequest(rf))
		if err != nil {
			t.Fatalf("Place(rf %d): %v", rf, err)
		}
		if len(p.Replicas) != rf || p.RF != rf {
			t.Fatalf("rf %d: placed %d replicas with RF %d", rf, len(p.Replicas), p.RF)
		}
		for _, r := range p.Replicas {
			if r.State != ReplicaStateObserver {
				t.Errorf("rf %d: replica %d state = %d, want observer", rf, r.ReplicaID, r.State)
			}
		}
		if p.Founded() {
			t.Errorf("rf %d: a placement nobody started reads as founded", rf)
		}
	}
}

// TestRF_FollowsTheReplicaCount: adding and removing replicas moves the wanted
// number of voters with them, and leaves the founding as it is.
func TestRF_FollowsTheReplicaCount(t *testing.T) {
	ctx := context.Background()
	s := newScheduler(t, []NodeLoad{
		{NodeID: "n1", RaftAddr: "n1:1", Bytes: 1, Healthy: true},
		{NodeID: "n2", RaftAddr: "n2:1", Bytes: 2, Healthy: true},
	})
	for _, founder := range []uint64{0, 1} {
		existing := &Placement{
			TenantID: "acme", Database: "orders", ShardID: 1000, RF: 1, LeaderReplicaID: founder,
			Replicas: []Replica{{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1:1"}},
		}
		grown, err := s.PlaceAdditional(ctx, existing, 1)
		if err != nil {
			t.Fatalf("PlaceAdditional: %v", err)
		}
		if grown.RF != 2 || grown.Founded() != existing.Founded() {
			t.Errorf("founder %d: after adding one, RF %d, founded %v", founder, grown.RF, grown.Founded())
		}
		store, err := NewStore(newAtomicKV())
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(ctx, grown); err != nil {
			t.Fatalf("Put: %v", err)
		}
		shrunk, err := store.RemoveReplica(ctx, grown, 2)
		if err != nil {
			t.Fatalf("RemoveReplica: %v", err)
		}
		if shrunk.RF != 1 || shrunk.Founded() != existing.Founded() {
			t.Errorf("founder %d: after removing it again, RF %d, founded %v", founder, shrunk.RF, shrunk.Founded())
		}
	}
}

// olderPlacement and olderReplica are the entry as the release before the
// founding by one replica reads and writes it.
type olderPlacement struct {
	TenantID        string         `json:"tenant_id"`
	Database        string         `json:"database"`
	ShardID         uint64         `json:"shard_id"`
	RF              int            `json:"rf"`
	LeaderReplicaID uint64         `json:"leader_replica_id"`
	Replicas        []olderReplica `json:"replicas"`
	DedicatedWAL    bool           `json:"dedicated_wal,omitempty"`
	Dropping        bool           `json:"dropping,omitempty"`
	DropCommitted   bool           `json:"drop_committed,omitempty"`
	Backend         string         `json:"backend,omitempty"`
}

type olderReplica struct {
	ReplicaID uint64       `json:"replica_id"`
	NodeID    string       `json:"node_id"`
	RaftAddr  string       `json:"raft_addr"`
	DataRoot  string       `json:"data_root,omitempty"`
	State     ReplicaState `json:"state,omitempty"`
}

// TestPlacement_OlderReleaseUpdatesTheEntry: while a cluster runs two
// releases, a node of the older one updates an entry by a swap against the
// bytes it encodes itself. Its swap takes, whatever the state of the founding,
// and the founding and the number of voters are in the entry it leaves.
func TestPlacement_OlderReleaseUpdatesTheEntry(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		founded bool
		states  []ReplicaState
	}{
		{"placed", false, []ReplicaState{ReplicaStateObserver, ReplicaStateObserver}},
		{"claimed", false, []ReplicaState{ReplicaStateActive, ReplicaStateObserver}},
		{"founded", true, []ReplicaState{ReplicaStateActive, ReplicaStateObserverReady}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Placement{TenantID: "acme", Database: "orders", ShardID: 1000, RF: 2}
			for i, state := range tc.states {
				p.Replicas = append(p.Replicas, Replica{ReplicaID: uint64(i + 1), NodeID: "n", RaftAddr: "n:1", State: state})
			}
			if tc.founded {
				p.LeaderReplicaID = 1
			}
			kv := newAtomicKV()
			store, err := NewStore(kv)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, p); err != nil {
				t.Fatalf("Put: %v", err)
			}
			key := placementKey(p.TenantID, p.Database)
			var older olderPlacement
			if err := json.Unmarshal(kv.data[key], &older); err != nil {
				t.Fatal(err)
			}
			read, err := json.Marshal(&older)
			if err != nil {
				t.Fatal(err)
			}
			older.Replicas[1].State = ReplicaStateActive
			next, err := json.Marshal(&older)
			if err != nil {
				t.Fatal(err)
			}
			if swapped, err := kv.CompareAndSwap(ctx, key, read, next); err != nil || !swapped {
				t.Fatalf("the older release's swap = %v, %v; stored %s, it encodes %s", swapped, err, kv.data[key], read)
			}
			got, err := store.Get(ctx, p.TenantID, p.Database)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if got.Founded() != tc.founded || got.RF != 2 || got.Replicas[0].State != tc.states[0] || got.Replicas[1].State != ReplicaStateActive {
				t.Errorf("after the older release's update the entry is %+v", got)
			}
		})
	}
}
