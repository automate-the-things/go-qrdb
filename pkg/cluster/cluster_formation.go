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
	"sort"

	"github.com/jeremyhahn/go-qrdb/pkg/discovery"
)

// QuorumSize returns the minimum quorum for n nodes (majority).
func QuorumSize(n int) int {
	return n/2 + 1
}

// HasQuorum checks if the number of discovered peers meets or exceeds
// the quorum requirement for minPeers nodes.
func HasQuorum(peers []discovery.Peer, minPeers int) bool {
	return len(peers) >= QuorumSize(minPeers)
}

// DeterministicLeader returns the peer with the lowest NodeID.
// This ensures all nodes agree on the initial leader without communication.
// The input slice must not be empty.
func DeterministicLeader(peers []discovery.Peer) discovery.Peer {
	if len(peers) == 0 {
		return discovery.Peer{}
	}

	sorted := make([]discovery.Peer, len(peers))
	copy(sorted, peers)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].NodeID < sorted[j].NodeID
	})
	return sorted[0]
}

// BuildMemberMap creates the members map from discovered peers,
// mapping NodeID to Address.
func BuildMemberMap(peers []discovery.Peer) map[uint64]string {
	members := make(map[uint64]string, len(peers))
	for _, p := range peers {
		members[p.NodeID] = p.Address
	}
	return members
}
