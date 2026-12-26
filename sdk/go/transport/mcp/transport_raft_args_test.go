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

package mcp

import (
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The MCP transport sends every field of a Raft request the other transports
// send -- the peers and the local node count included -- under the server's
// argument names: raft_-prefixed on create, bare on update.
func TestApplyRaftArgs_SendsPeersAndLocalNodeCount(t *testing.T) {
	cfg := &transport.DatabaseRaftConfig{
		ClusterMode:    "distributed",
		ReplicaID:      2,
		RaftAddress:    "db2.example.com:63001",
		Peers:          []string{"db2.example.com:63001", "db3.example.com:63001"},
		LocalNodeCount: 3,
	}
	for _, tc := range []struct {
		prefix string
		want   map[string]any
	}{
		{"raft_", map[string]any{
			"raft_cluster_mode":     "distributed",
			"raft_replica_id":       uint64(2),
			"raft_address":          "db2.example.com:63001",
			"raft_peers":            []string{"db2.example.com:63001", "db3.example.com:63001"},
			"raft_local_node_count": 3,
		}},
		{"", map[string]any{
			"cluster_mode":     "distributed",
			"replica_id":       uint64(2),
			"raft_address":     "db2.example.com:63001",
			"peers":            []string{"db2.example.com:63001", "db3.example.com:63001"},
			"local_node_count": 3,
		}},
	} {
		args := map[string]any{}
		applyRaftArgs(args, cfg, tc.prefix)
		if !reflect.DeepEqual(args, tc.want) {
			t.Errorf("prefix %q: args = %#v, want %#v", tc.prefix, args, tc.want)
		}
	}
}
