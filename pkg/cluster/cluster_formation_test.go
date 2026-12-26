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

package cluster

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/discovery"
)

func TestQuorumSize(t *testing.T) {
	tests := []struct {
		n    int
		want int
	}{
		{1, 1},
		{2, 2},
		{3, 2},
		{4, 3},
		{5, 3},
		{6, 4},
		{7, 4},
		{9, 5},
		{10, 6},
	}

	for _, tt := range tests {
		got := QuorumSize(tt.n)
		if got != tt.want {
			t.Errorf("QuorumSize(%d) = %d, want %d", tt.n, got, tt.want)
		}
	}
}

func TestHasQuorum_False(t *testing.T) {
	peers := []discovery.Peer{
		{NodeID: 1, Address: "10.0.0.1:5000"},
	}

	// 1 peer for minPeers=3 => quorum=2 => 1 < 2 => false
	if HasQuorum(peers, 3) {
		t.Error("HasQuorum should be false with 1 peer for minPeers=3")
	}
}

func TestHasQuorum_ExactQuorum(t *testing.T) {
	peers := []discovery.Peer{
		{NodeID: 1, Address: "10.0.0.1:5000"},
		{NodeID: 2, Address: "10.0.0.2:5000"},
	}

	// 2 peers for minPeers=3 => quorum=2 => 2 >= 2 => true
	if !HasQuorum(peers, 3) {
		t.Error("HasQuorum should be true with exactly quorum peers")
	}
}

func TestHasQuorum_EmptyPeers(t *testing.T) {
	if HasQuorum(nil, 3) {
		t.Error("HasQuorum should be false with nil peers")
	}
	if HasQuorum([]discovery.Peer{}, 3) {
		t.Error("HasQuorum should be false with empty peers")
	}
}

func TestHasQuorum_SingleNodeCluster(t *testing.T) {
	peers := []discovery.Peer{
		{NodeID: 1, Address: "10.0.0.1:5000"},
	}
	// minPeers=1 => quorum=1 => 1 >= 1 => true
	if !HasQuorum(peers, 1) {
		t.Error("HasQuorum should be true for single-node cluster")
	}
}

func TestDeterministicLeader_MultipleNodes(t *testing.T) {
	peers := []discovery.Peer{
		{NodeID: 5, Address: "10.0.0.5:5000"},
		{NodeID: 1, Address: "10.0.0.1:5000"},
		{NodeID: 3, Address: "10.0.0.3:5000"},
	}

	leader := DeterministicLeader(peers)
	if leader.NodeID != 1 {
		t.Errorf("DeterministicLeader = NodeID %d, want 1", leader.NodeID)
	}
	if leader.Address != "10.0.0.1:5000" {
		t.Errorf("DeterministicLeader.Address = %q, want %q", leader.Address, "10.0.0.1:5000")
	}
}

func TestDeterministicLeader_SinglePeer(t *testing.T) {
	peers := []discovery.Peer{
		{NodeID: 42, Address: "10.0.0.42:5000"},
	}

	leader := DeterministicLeader(peers)
	if leader.NodeID != 42 {
		t.Errorf("DeterministicLeader = NodeID %d, want 42", leader.NodeID)
	}
}

func TestDeterministicLeader_EmptyPeers(t *testing.T) {
	leader := DeterministicLeader(nil)
	if leader.NodeID != 0 || leader.Address != "" {
		t.Errorf("DeterministicLeader(nil) = %+v, want zero Peer", leader)
	}
}

func TestDeterministicLeader_DoesNotMutateInput(t *testing.T) {
	peers := []discovery.Peer{
		{NodeID: 5, Address: "10.0.0.5:5000"},
		{NodeID: 1, Address: "10.0.0.1:5000"},
	}

	DeterministicLeader(peers)

	// Original slice should not be sorted.
	if peers[0].NodeID != 5 {
		t.Error("DeterministicLeader should not mutate the input slice")
	}
}

func TestBuildMemberMap(t *testing.T) {
	peers := []discovery.Peer{
		{NodeID: 1, Address: "10.0.0.1:5000"},
		{NodeID: 2, Address: "10.0.0.2:5000"},
		{NodeID: 3, Address: "10.0.0.3:5000"},
	}

	members := BuildMemberMap(peers)

	if len(members) != 3 {
		t.Fatalf("expected 3 members, got %d", len(members))
	}

	for _, p := range peers {
		addr, ok := members[p.NodeID]
		if !ok {
			t.Errorf("missing member for NodeID %d", p.NodeID)
			continue
		}
		if addr != p.Address {
			t.Errorf("members[%d] = %q, want %q", p.NodeID, addr, p.Address)
		}
	}
}

func TestBuildMemberMap_Empty(t *testing.T) {
	members := BuildMemberMap(nil)
	if len(members) != 0 {
		t.Errorf("expected empty map, got %d entries", len(members))
	}
}

func TestBuildMemberMap_DuplicateNodeID(t *testing.T) {
	peers := []discovery.Peer{
		{NodeID: 1, Address: "10.0.0.1:5000"},
		{NodeID: 1, Address: "10.0.0.1:5001"},
	}

	members := BuildMemberMap(peers)
	if len(members) != 1 {
		t.Errorf("expected 1 member (deduped), got %d", len(members))
	}
	// Last write wins.
	if members[1] != "10.0.0.1:5001" {
		t.Errorf("members[1] = %q, want %q", members[1], "10.0.0.1:5001")
	}
}

// BenchmarkQuorumSize measures the quorum calculation for various cluster sizes.
func BenchmarkQuorumSize(b *testing.B) {
	b.ReportAllocs()
	sizes := []int{1, 3, 5, 7, 9}
	for b.Loop() {
		for _, n := range sizes {
			_ = QuorumSize(n)
		}
	}
}

// BenchmarkDeterministicLeader measures leader selection with 5 peers.
// This involves copying, sorting, and selecting the minimum NodeID.
func BenchmarkDeterministicLeader(b *testing.B) {
	b.ReportAllocs()
	peers := []discovery.Peer{
		{NodeID: 5, Address: "10.0.0.5:5000"},
		{NodeID: 2, Address: "10.0.0.2:5000"},
		{NodeID: 4, Address: "10.0.0.4:5000"},
		{NodeID: 1, Address: "10.0.0.1:5000"},
		{NodeID: 3, Address: "10.0.0.3:5000"},
	}
	for b.Loop() {
		_ = DeterministicLeader(peers)
	}
}

// BenchmarkBuildMemberMap measures map construction from 5 peers.
func BenchmarkBuildMemberMap(b *testing.B) {
	b.ReportAllocs()
	peers := []discovery.Peer{
		{NodeID: 1, Address: "10.0.0.1:5000"},
		{NodeID: 2, Address: "10.0.0.2:5000"},
		{NodeID: 3, Address: "10.0.0.3:5000"},
		{NodeID: 4, Address: "10.0.0.4:5000"},
		{NodeID: 5, Address: "10.0.0.5:5000"},
	}
	for b.Loop() {
		_ = BuildMemberMap(peers)
	}
}
