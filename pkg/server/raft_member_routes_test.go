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
	"sync"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

func TestUnroutedMembers(t *testing.T) {
	m := &quicraft.Membership{
		Nodes:     map[uint64]string{1: "a", 2: "b"},
		Observers: map[uint64]string{3: "c"},
		Witnesses: map[uint64]string{4: "d"},
	}
	info := &quicraft.ShardInfo{ReplicaID: 2, Nodes: map[uint64]string{1: "a"}}
	require.ElementsMatch(t, []uint64{3, 4}, unroutedMembers(info, m))
	info.Nodes = map[uint64]string{1: "a", 3: "c", 4: "d"}
	require.Empty(t, unroutedMembers(info, m))
}

// The nodes of a group that one of them founded all restart: each replica
// knows where the others are, so the group elects a leader and serves what it
// held. A second restart does too.
func TestRestart_GroupFoundedByOneNodeElects(t *testing.T) {
	c := newFoundingCluster(t, 3)
	c.place(t, 3)
	c.reconcileUntil(t, "three voters", func(p *placement.Placement) bool {
		return inState(p, placement.ReplicaStateActive) == 3
	})
	c.writeKey(t, "k", "v")

	for range 2 {
		for _, node := range c.nodes {
			require.NoError(t, node.f.CloseAll())
		}
		ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
		errs := make([]error, len(c.nodes))
		var wg sync.WaitGroup
		for i, node := range c.nodes {
			wg.Go(func() { errs[i] = node.f.Attach(ctx, "rt", "app") })
		}
		wg.Wait()
		cancel()
		for i, node := range c.nodes {
			require.NoError(t, errs[i], "node %d", node.id)
			info, err := node.host.ShardInfo(foundingShard)
			require.NoError(t, err)
			m, err := node.host.ShardMembership(foundingShard)
			require.NoError(t, err)
			require.Len(t, m.Nodes, 3, "node %d", node.id)
			require.Empty(t, unroutedMembers(info, m), "node %d", node.id)
		}
		c.requireKey(t, "k", "v")
	}
}
