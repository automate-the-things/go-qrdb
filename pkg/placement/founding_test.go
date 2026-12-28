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
		if p.WantedVoters != rf {
			t.Errorf("rf %d: WantedVoters = %d", rf, p.WantedVoters)
		}
		if p.Founded {
			t.Errorf("rf %d: a placement nobody started reads as founded", rf)
		}
	}
}

// TestWantedVoters_FollowsTheReplicaCount: adding and removing replicas moves
// the wanted number with them, and an entry that carries none stays without.
func TestWantedVoters_FollowsTheReplicaCount(t *testing.T) {
	ctx := context.Background()
	s := newScheduler(t, []NodeLoad{
		{NodeID: "n1", RaftAddr: "n1:1", Bytes: 1, Healthy: true},
		{NodeID: "n2", RaftAddr: "n2:1", Bytes: 2, Healthy: true},
	})
	for _, wanted := range []int{0, 1} {
		existing := &Placement{
			TenantID: "acme", Database: "orders", ShardID: 1000, RF: 1, LeaderReplicaID: 1,
			Replicas:     []Replica{{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1:1"}},
			WantedVoters: wanted, Founded: wanted > 0,
		}
		grown, err := s.PlaceAdditional(ctx, existing, 1)
		if err != nil {
			t.Fatalf("PlaceAdditional: %v", err)
		}
		if want := wanted * 2; grown.WantedVoters != want {
			t.Errorf("wanted %d: after adding one, WantedVoters = %d, want %d", wanted, grown.WantedVoters, want)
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
		if shrunk.WantedVoters != wanted {
			t.Errorf("wanted %d: after removing it again, WantedVoters = %d", wanted, shrunk.WantedVoters)
		}
	}
}

// TestPlacement_EntryWithoutFoundingFields: an entry founded from a list has
// neither field and none is written into it, so a swap against it still
// matches its stored bytes.
func TestPlacement_EntryWithoutFoundingFields(t *testing.T) {
	data, err := json.Marshal(&Placement{TenantID: "acme", Database: "orders", ShardID: 1000, RF: 1})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"wanted_voters", "founded"} {
		if _, ok := fields[name]; ok {
			t.Errorf("entry carries %q", name)
		}
	}
}
