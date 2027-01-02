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
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// A founded group has its wanted voters soon after its nodes learned of it:
// the steps that take it there do not wait a poll each.
func TestReconcile_GroupSettlesWithinOnePoll(t *testing.T) {
	c := newFoundingCluster(t, 3)
	c.place(t, 3)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for _, node := range c.nodes {
		// A poll that never comes: every pass after the first is one that
		// the unsettled group asked for.
		node.r.pollInterval = time.Hour
		wg.Add(1)
		go func() {
			defer wg.Done()
			node.r.Run(ctx)
		}()
	}
	require.Eventually(t, func() bool {
		return inState(c.entry(t), placement.ReplicaStateActive) == 3
	}, raftharness.Bound, 20*time.Millisecond, "the group never had its three voters")
}

func TestSettling(t *testing.T) {
	const (
		active   = placement.ReplicaStateActive
		observer = placement.ReplicaStateObserver
		ready    = placement.ReplicaStateObserverReady
	)
	entry := func(wanted int, states ...placement.ReplicaState) *placement.Placement {
		p := &placement.Placement{TenantID: "rt", Database: "app", ShardID: foundingShard, RF: wanted, LeaderReplicaID: 1}
		for i, st := range states {
			p.Replicas = append(p.Replicas, placement.Replica{ReplicaID: uint64(i + 1), NodeID: string(rune('a' + i)), State: st})
		}
		return p
	}
	dropping := entry(3, active, observer, observer)
	dropping.Dropping = true
	for _, tc := range []struct {
		name   string
		p      *placement.Placement
		node   string
		latent bool
		want   bool
	}{
		{"every wanted voter", entry(3, active, active, active), "a", false, false},
		{"a replica still catching up", entry(3, active, active, observer), "a", false, true},
		{"a replica to promote", entry(3, active, active, ready), "b", false, true},
		{"a spare that caught up", entry(2, active, active, ready), "c", false, false},
		{"a spare that has not", entry(2, active, active, observer), "a", false, true},
		{"two voters wanted, one to promote", entry(2, active, ready), "a", false, true},
		{"promoted, running as an observer", entry(3, active, active, active), "a", true, true},
		{"no replica here", entry(3, active, observer, observer), "z", false, false},
		{"being dropped", dropping, "a", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &TenantShardReconciler{selfNodeID: tc.node, factory: latchedLifecycle{observer: tc.latent}}
			if got := r.settling(tc.p); got != tc.want {
				t.Fatalf("settling = %v, want %v", got, tc.want)
			}
		})
	}
}

// latchedLifecycle is a ShardLifecycle that only says how the local replica
// was started.
type latchedLifecycle struct {
	ShardLifecycle
	observer bool
}

func (l latchedLifecycle) StartedAsObserver(string, string) bool { return l.observer }

// The wait between passes doubles up to the poll interval while nothing
// changes, starts again when a group moves on, and ends with the last
// unsettled group.
func TestSettlePace(t *testing.T) {
	s := &settlePace{limit: 3 * settlePassDelay}
	for i, step := range []struct {
		groups string
		passes int
		want   time.Duration
	}{
		{"", 1, 0},
		{"g1", settleQuickPasses, settlePassDelay},
		{"g1", 1, 2 * settlePassDelay},
		{"g1", 1, 3 * settlePassDelay},
		{"g1", 1, 3 * settlePassDelay},
		{"g2", settleQuickPasses, settlePassDelay},
		{"g2", 1, 2 * settlePassDelay},
		{"", 1, 0},
		{"g2", settleQuickPasses, settlePassDelay},
	} {
		for range step.passes {
			s.after(step.groups)
			if s.delay != step.want || (s.next != nil) != (step.want > 0) {
				t.Fatalf("step %d: delay %v, pass due %v; want %v", i, s.delay, s.next != nil, step.want)
			}
		}
	}
	s.after("g2")
	s.soon()
	if s.delay != settlePassDelay || s.next == nil {
		t.Fatalf("after a change: delay %v, pass due %v; want %v", s.delay, s.next != nil, settlePassDelay)
	}
}
