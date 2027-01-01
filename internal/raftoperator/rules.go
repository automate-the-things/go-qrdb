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

package raftoperator

import (
	"cmp"
	"slices"
)

// stepKind is what a step does to a group.
type stepKind string

const (
	// stepNone changes nothing.
	stepNone stepKind = ""

	// stepReplace gives a lost replica a new number on its own node. Whoever
	// takes the step chooses the number. The new replica votes only if the
	// lost one did.
	stepReplace stepKind = "replace"

	// stepRemove removes a voter.
	stepRemove stepKind = "remove"

	// stepAddObserver adds an observer on a node that has no replica of the
	// group.
	stepAddObserver stepKind = "add-observer"

	// stepPromote makes a caught-up observer a voter.
	stepPromote stepKind = "promote"
)

// cause is why a step is taken.
type cause string

const (
	causeLostReplica cause = "lost-replica"
	causeSilentVoter cause = "silent-voter"
	causeBelowSize   cause = "below-desired-size"

	// causeNodeBelongs: the group has its voters, and a node that belongs in
	// it has no replica.
	causeNodeBelongs cause = "node-without-replica"
)

// wait is what a group waits for before its next step can be taken.
type wait string

const (
	waitNothing wait = ""

	// waitReportOnly and waitPaused stand beside the step that would be taken.
	waitReportOnly wait = "report-only"
	waitPaused     wait = "paused"

	waitDrop     wait = "group-is-being-dropped"
	waitSeal     wait = "cluster-seal"
	waitLeader   wait = "leader"
	waitMajority wait = "majority"
	waitChange   wait = "change-in-progress"
	waitMove     wait = "rebalance-or-volume-move"

	// waitPerson: so many voters are lost that the rest are no majority. Only
	// a person accepts what that loses.
	waitPerson wait = "person"

	// waitServingSet: a replica stands outside the tenant's serving set and
	// has to be moved first.
	waitServingSet wait = "serving-set"

	// waitRelease: the nodes concerned do not all name one release.
	waitRelease wait = "one-release-on-every-node"

	// waitTenant: the tenant has to open its barrier on a node.
	waitTenant wait = "tenant"

	waitCatchUp   wait = "observer-catching-up"
	waitSpareNode wait = "spare-node"

	// waitSystemNode: the system shard needs a system node for a vote, and
	// none is free.
	waitSystemNode wait = "system-node"

	waitAdmission wait = "admission"
	waitQuota     wait = "tenant-replica-quota"

	// waitVolumePool: the pool that would hold a lost replica's successor is
	// not healthy.
	waitVolumePool wait = "volume-pool"

	// waitNode: a node that holds a replica has to answer again.
	waitNode wait = "node"

	// waitReceiving: the node is receiving another new replica.
	waitReceiving wait = "node-receives-another-replica"
)

// step is one change of one group.
type step struct {
	kind    stepKind
	shardID uint64

	// configIndex is the configuration the step was decided on.
	configIndex uint64

	// replicaID is the replica the step changes. It is zero for an added
	// observer, which has no number yet.
	replicaID uint64

	// nodeID is the node of that replica, or the node to add one on.
	nodeID string

	cause cause
}

// decision is what one pass says of one group.
type decision struct {
	shardID uint64

	// step is the group's next step. It stands here also when only a setting
	// keeps it from being taken.
	step step

	// wait is what the group waits for. It is empty when the step may be
	// taken, and when the group needs nothing.
	wait wait
}

// due says whether the decision's step is to be taken now.
func (d decision) due() bool {
	return d.step.kind != stepNone && d.wait == waitNothing
}

// pass is one pass over a state. It remembers which nodes its own decisions
// already use.
type pass struct {
	settings settings
	nodes    map[string]node

	// order is every node's name in a fixed order, so that the same state
	// always gives the same decisions.
	order []string

	// replicas counts the replicas on each node.
	replicas map[string]int

	// receiving marks the nodes that receive a new replica.
	receiving map[string]bool
}

// decide returns one decision for each group of the state, in their order. It
// does not change the state.
func decide(s state) []decision {
	p := &pass{
		settings:  s.settings,
		nodes:     make(map[string]node, len(s.nodes)),
		order:     make([]string, 0, len(s.nodes)),
		replicas:  make(map[string]int, len(s.nodes)),
		receiving: make(map[string]bool),
	}
	for _, n := range s.nodes {
		p.nodes[n.id] = n
		p.order = append(p.order, n.id)
	}
	slices.Sort(p.order)
	for i := range s.groups {
		g := &s.groups[i]
		for _, r := range g.replicas {
			p.replicas[r.nodeID]++
			if p.receives(g, r) {
				p.receiving[r.nodeID] = true
			}
		}
	}

	decisions := make([]decision, 0, len(s.groups))
	for i := range s.groups {
		decisions = append(decisions, p.decideGroup(&s.groups[i]))
	}
	return decisions
}

// decideGroup finds the group's next step and applies the settings to it.
func (p *pass) decideGroup(g *group) decision {
	d := decision{shardID: g.shardID}
	if d.wait = p.held(g); d.wait != waitNothing {
		return d
	}
	d.step, d.wait = p.next(g)
	if d.step.kind == stepNone {
		return d
	}
	d.step.shardID = g.shardID
	d.step.configIndex = g.configIndex

	switch d.step.kind {
	case stepAddObserver:
		p.replicas[d.step.nodeID]++
		p.receiving[d.step.nodeID] = true
	case stepReplace:
		p.receiving[d.step.nodeID] = true
	}

	switch {
	case !p.settings.on:
		d.wait = waitReportOnly
	case p.settings.paused:
		d.wait = waitPaused
	}
	return d
}

// held names what keeps the group from any change at all.
func (p *pass) held(g *group) wait {
	voters, healthy, lost := g.tally()
	switch {
	case g.dropping:
		return waitDrop
	case g.sealed:
		return waitSeal
	case voters == 0 && g.kind != kindSystem:
		// No node of the tenant's has founded the group yet.
		return waitTenant
	case voters > 0 && !majority(voters-lost, voters):
		return waitPerson
	case !g.hasLeader:
		return waitLeader
	case !majority(healthy, voters):
		return waitMajority
	case g.changing:
		return waitChange
	case g.moving:
		return waitMove
	}
	if g.kind != kindSystem {
		for _, r := range g.replicas {
			if !g.site(r.nodeID).inServingSet {
				return waitServingSet
			}
		}
	}
	if _, one := p.release(g); !one {
		return waitRelease
	}
	return waitNothing
}

// release returns the release that the live member records of the group's nodes
// name, and whether they name one. Without a live record nobody knows which
// release the group runs, so there is none. The same holds while a live record
// names no release.
func (p *pass) release(g *group) (release string, one bool) {
	for _, r := range g.replicas {
		n := p.nodes[r.nodeID]
		if !n.live {
			continue
		}
		if n.release == "" || (one && n.release != release) {
			return "", false
		}
		release, one = n.release, true
	}
	return release, one
}

// next takes the first rule that applies to a group that nothing holds. When
// none gives a step it returns what the first rule that wanted one waits for.
func (p *pass) next(g *group) (step, wait) {
	first := waitNothing
	note := func(w wait) {
		if first == waitNothing {
			first = w
		}
	}
	for _, rule := range []func(*group) (step, wait){
		p.replaceLost,
		p.removeSilent,
		p.replaceSilent,
		p.promote,
		p.addObserver,
	} {
		s, w := rule(g)
		if s.kind != stepNone {
			return s, waitNothing
		}
		note(w)
	}
	return step{}, first
}

// replaceLost gives a lost replica a new number on its node. One whose node
// has been silent for the wait is left to the rules for silent nodes. A lost
// voter of the system shard is replaced on a system node only.
func (p *pass) replaceLost(g *group) (step, wait) {
	first := waitNothing
	for _, r := range byID(g.replicas) {
		n := p.nodes[r.nodeID]
		if !r.lost || (!n.present(g.kind) && n.silentPast(p.settings.silentNodeWait)) {
			continue
		}
		w := p.refusal(g, r.nodeID)
		if r.voter && !n.mayVote(g.kind) {
			w = waitSystemNode
		}
		if w == waitNothing {
			return step{kind: stepReplace, replicaID: r.id, nodeID: r.nodeID, cause: causeLostReplica}, waitNothing
		}
		if first == waitNothing {
			first = w
		}
	}
	return step{}, first
}

// removeSilent removes a voter whose node has been silent for the wait, once
// the group keeps its desired size without it. A group has more voters than
// that only when a replacement votes already or a person asked for more.
func (p *pass) removeSilent(g *group) (step, wait) {
	voters, healthy, _ := g.tally()
	silent := p.silentVoters(g)
	if len(silent) == 0 || voters-1 < g.size() {
		return step{}, waitNothing
	}
	for _, r := range silent {
		left := healthy
		if r.healthy() {
			left--
		}
		if majority(left, voters-1) {
			return step{kind: stepRemove, replicaID: r.id, nodeID: r.nodeID, cause: causeSilentVoter}, waitNothing
		}
	}
	return step{}, waitMajority
}

// replaceSilent finds a replacement for a voter whose node has been silent for
// the wait: an observer that has caught up, or a new one on a spare node. It
// adds none while the group has an observer that can still become the
// replacement.
func (p *pass) replaceSilent(g *group) (step, wait) {
	voters, _, _ := g.tally()
	if len(p.silentVoters(g)) == 0 || voters > g.size() {
		return step{}, waitNothing
	}
	if s, ok := p.promotion(g, causeSilentVoter); ok {
		return s, waitNothing
	}
	if count, w := p.observers(g); count > 0 {
		return step{}, w
	}
	return p.addition(g, causeSilentVoter, true)
}

// promote makes a caught-up observer a voter while the group has fewer voters
// than its desired size.
func (p *pass) promote(g *group) (step, wait) {
	voters, _, _ := g.tally()
	if voters >= g.size() {
		return step{}, waitNothing
	}
	s, _ := p.promotion(g, causeBelowSize)
	return s, waitNothing
}

// addObserver adds an observer on a node that belongs in the group and has no
// replica of it, one at a time. While the system shard needs a voter, a system
// node comes first, and an observer that gets no vote does not hold it up.
func (p *pass) addObserver(g *group) (step, wait) {
	voters, _, _ := g.tally()
	count, w := p.observers(g)
	short := voters < g.size()
	needed := short && count == 0

	missing := waitNothing
	if needed && g.kind == kindSystem {
		s, refused := p.addition(g, causeBelowSize, true)
		if s.kind != stepNone {
			return s, waitNothing
		}
		missing, needed = refused, false
	}
	for _, r := range g.replicas {
		if p.receives(g, r) {
			return step{}, cmp.Or(missing, waitCatchUp)
		}
	}

	switch {
	case g.kind == kindDatabase && voters+count >= g.size():
		return step{}, w
	case g.kind == kindHome && g.maxReplicas > 0 && len(g.replicas) >= g.maxReplicas:
		if needed {
			return step{}, waitQuota
		}
		return step{}, w
	}

	why := causeNodeBelongs
	if short {
		why = causeBelowSize
	}
	s, refused := p.addition(g, why, needed)
	if s.kind != stepNone {
		return s, waitNothing
	}
	return step{}, cmp.Or(missing, refused, w)
}

// silentVoters returns the voters whose nodes have been silent for the wait.
// Those that do not answer come first: to remove one of them never costs the
// group a voter that answers.
func (p *pass) silentVoters(g *group) []replica {
	var silent []replica
	for _, r := range byID(g.replicas) {
		if r.voter && p.nodes[r.nodeID].silentPast(p.settings.silentNodeWait) {
			silent = append(silent, r)
		}
	}
	slices.SortStableFunc(silent, func(a, b replica) int {
		switch {
		case a.healthy() == b.healthy():
			return 0
		case b.healthy():
			return -1
		default:
			return 1
		}
	})
	return silent
}

// observers counts the observers that can still become voters, and says what
// the group waits for until one of them can.
func (p *pass) observers(g *group) (count int, w wait) {
	for _, r := range g.replicas {
		n := p.nodes[r.nodeID]
		if r.voter || r.lost || !n.mayVote(g.kind) || (!n.present(g.kind) && n.silentPast(p.settings.silentNodeWait)) {
			continue
		}
		count++
		switch {
		case p.receives(g, r):
			w = waitCatchUp
		case w == waitCatchUp:
		case r.waitsForTenant:
			w = waitTenant
		case w == waitNothing && !p.promotable(g, r):
			w = waitNode
		}
	}
	return count, w
}

// receives says whether the replica is a new one that its node is still
// receiving. One that waits for its tenant receives nothing, so it holds up no
// other group on that node.
func (p *pass) receives(g *group, r replica) bool {
	return !r.voter && !r.lost && !r.caughtUp && !r.waitsForTenant && p.nodes[r.nodeID].present(g.kind)
}

// promotable says whether the replica can become a voter of the group now.
func (p *pass) promotable(g *group, r replica) bool {
	n := p.nodes[r.nodeID]
	return !r.voter && r.caughtUp && r.healthy() && n.live && n.mayVote(g.kind)
}

// promotion returns the step that promotes the first observer that can vote.
func (p *pass) promotion(g *group, why cause) (step, bool) {
	for _, r := range byID(g.replicas) {
		if p.promotable(g, r) {
			return step{kind: stepPromote, replicaID: r.id, nodeID: r.nodeID, cause: why}, true
		}
	}
	return step{}, false
}

// addition returns the step that adds an observer on the node with the fewest
// replicas among those that can take one. When there is none, it names what
// the closest node waits for. Where no node is close, the group waits for a
// spare node if it needs one, and for nothing otherwise. A needed observer is
// one that shall vote, so it goes only on a node that may.
func (p *pass) addition(g *group, why cause, needed bool) (step, wait) {
	var (
		chosen string
		found  bool
		waits  = make(map[wait]bool)
	)
	for _, id := range p.order {
		if g.holds(id) || slices.Contains(g.bannedNodes, id) || (needed && !p.nodes[id].mayVote(g.kind)) {
			continue
		}
		if w := p.refusal(g, id); w != waitNothing {
			waits[w] = true
			continue
		}
		if !found || p.replicas[id] < p.replicas[chosen] {
			chosen, found = id, true
		}
	}
	if found {
		if !p.nodes[chosen].mayVote(g.kind) {
			why = causeNodeBelongs
		}
		return step{kind: stepAddObserver, nodeID: chosen, cause: why}, waitNothing
	}
	for _, w := range []wait{waitReceiving, waitRelease, waitAdmission} {
		if waits[w] {
			return step{}, w
		}
	}
	switch {
	case needed && g.kind == kindSystem:
		return step{}, waitSystemNode
	case needed:
		return step{}, waitSpareNode
	}
	return step{}, waitNothing
}

// refusal names what keeps the node from taking a new replica of the group.
func (p *pass) refusal(g *group, nodeID string) wait {
	n := p.nodes[nodeID]
	if !n.present(g.kind) {
		return waitNode
	}
	if g.kind != kindSystem {
		switch s := g.site(nodeID); {
		case !s.inServingSet:
			return waitServingSet
		case !s.poolHealthy:
			return waitVolumePool
		}
	}
	if !n.admitted || !n.featureGate || !n.joinAttested {
		return waitAdmission
	}
	if release, one := p.release(g); !one || n.release != release {
		return waitRelease
	}
	if p.receiving[nodeID] {
		return waitReceiving
	}
	return waitNothing
}

// byID returns the replicas in the order of their numbers.
func byID(replicas []replica) []replica {
	return slices.SortedFunc(slices.Values(replicas), func(a, b replica) int {
		return cmp.Compare(a.id, b.id)
	})
}
