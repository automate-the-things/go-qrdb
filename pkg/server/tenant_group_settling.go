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
	"slices"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// settlePassDelay is how soon the first pass follows one that left a group
// unsettled.
const settlePassDelay = 250 * time.Millisecond

// settleQuickPasses is how many passes in a row follow at settlePassDelay
// while the unsettled groups stay as they are. Together they last as long as a
// create waits for the voters of its group.
const settleQuickPasses = 40

// settling reports whether p's group, which has a replica on this node, is
// still short of what p asks for: it has fewer voters than wanted, a replica
// that has not caught up, or a promoted local replica that is still to start
// again as a voter. The nodes of the group take these steps in turn, each from
// what the one before it wrote to placement. While they take them the group
// may have one voter or two, and cannot lose a node.
func (r *TenantShardReconciler) settling(p *placement.Placement) bool {
	local, ok := p.ReplicaForNode(r.selfNodeID)
	if !ok || p.Dropping || p.IsLocalBinding() {
		return false
	}
	if local.State == placement.ReplicaStateActive && r.factory.StartedAsObserver(p.TenantID, p.Database) {
		return true
	}
	return votersPlaced(p) < wantedVoters(p) || slices.ContainsFunc(p.Replicas, func(rep placement.Replica) bool {
		return rep.State == placement.ReplicaStateObserver
	})
}

// votersPlaced is the number of voters p records.
func votersPlaced(p *placement.Placement) int {
	n := 0
	for _, r := range p.Replicas {
		if r.State == placement.ReplicaStateActive {
			n++
		}
	}
	return n
}

// settlePace says when the pass after one that left groups unsettled runs. The
// wait is settlePassDelay for the first settleQuickPasses passes: a group that
// elects its leader or catches up a replica is on its way, but placement does
// not show it. While the groups stay as they are after that, the wait doubles,
// up to limit, so a group that waits for a node that is down costs no more
// passes than the poll does. Once a group moves on the wait is short again.
type settlePace struct {
	limit  time.Duration
	groups string
	delay  time.Duration
	// passes counts the passes that left the groups as they are.
	passes int
	// next delivers when the pass is due. It is nil when no group is
	// unsettled.
	next <-chan time.Time
}

// after takes the description of the groups a pass left unsettled
// (reconcilePass) and sets next.
func (s *settlePace) after(groups string) {
	switch {
	case groups == "":
		*s = settlePace{limit: s.limit}
		return
	case groups != s.groups:
		s.delay, s.passes = settlePassDelay, 1
	case s.passes < settleQuickPasses:
		s.passes++
	default:
		s.delay *= 2
	}
	s.groups = groups
	s.delay = min(s.delay, s.limit)
	s.next = time.After(s.delay)
}

// soon makes a pass due after the shortest wait: placement reported a change of
// an unsettled group.
func (s *settlePace) soon() {
	s.delay = min(settlePassDelay, s.limit)
	s.next = time.After(s.delay)
}
