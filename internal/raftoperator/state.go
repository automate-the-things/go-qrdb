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

// Package raftoperator decides which membership step each Raft group of a
// cluster takes next: replace a lost replica, remove a silent voter, add a
// replica, promote one, or nothing.
//
// The rules are a function from a state to one decision for each group. They
// read no clock and no store and take no step themselves. A fact that a step
// needs is false until the caller sets it.
package raftoperator

import "time"

// state is everything one pass reads.
type state struct {
	settings settings

	// nodes lists every node known to the cluster, each once. A replica on a
	// node that is not listed counts as unreachable, and its node as silent
	// for no time at all.
	nodes []node

	// groups lists the groups, each once. The order matters only where two
	// groups want the same node: the earlier one gets it.
	groups []group
}

// settings are the cluster settings a pass reads. The desired size stands in
// each group, because a database's comes from its placement entry.
type settings struct {
	// on is false while the mode is report-only.
	on bool

	// paused holds every step back.
	paused bool

	// silentNodeWait is how long a node is silent before its voters are
	// replaced. No node is replaced for its silence while it is not positive.
	silentNodeWait time.Duration
}

// node is one node of the cluster, or one that waits to be added to it.
type node struct {
	// id is the node's cluster-unique name.
	id string

	// live says that the node has a live member record. A node without one is
	// silent.
	live bool

	// silentFor is how long the caller has seen the node without a live
	// member record. It is not read for a live node.
	silentFor time.Duration

	// advertised says that a member publishes a live join advertisement for
	// the node. A node that is live needs none.
	advertised bool

	// release is the release in the live member record, or in the
	// advertisement of a node that has no record.
	release string

	// admitted says that the join ledger holds the node's number, address and
	// member identity.
	admitted bool

	// featureGate says that the node passes the cluster feature gate.
	featureGate bool

	// joinAttested says that the node passes the join attestation, or that
	// the cluster asks for none.
	joinAttested bool

	// systemNode says that the join ledger records the node as a system node.
	// The loop that runs the passes sets it from the ledger. Only the system
	// shard's rules read it.
	systemNode bool
}

// groupKind says which nodes belong in a group.
type groupKind uint8

const (
	// kindDatabase is a database's group. It has as many replicas as its
	// desired size, on nodes of the tenant's serving set. It is the zero value
	// because it asks for the fewest replicas.
	kindDatabase groupKind = iota

	// kindHome is a tenant's home group. Every node of the tenant's serving
	// set belongs in it, within the tenant's replica quota.
	kindHome

	// kindSystem is the system shard. Every admitted node belongs in it, and
	// no serving set limits it. Only system nodes get a vote in it.
	kindSystem
)

// group is one Raft group as its leader and the cluster's records describe it.
type group struct {
	shardID uint64
	kind    groupKind

	// configIndex names the membership configuration that replicas was read
	// from. A step carries it, so that a step decided on another
	// configuration is refused.
	configIndex uint64

	// desiredSize is how many voters the group should have. The rules read a
	// value below one as one.
	desiredSize int

	// maxReplicas is how many replicas the tenant's quota allows a home group.
	// Zero is no limit. A replacement is not counted against it, because the
	// replica it replaces goes.
	maxReplicas int

	// hasLeader says that the group has a leader.
	hasLeader bool

	// changing says that a membership change is in progress in the group.
	changing bool

	// moving says that a rebalance or a volume move holds the group.
	moving bool

	// dropping says that the group's database or tenant is being dropped.
	dropping bool

	// sealed says that a cluster seal record covers the group.
	sealed bool

	replicas []replica

	// sites is what the group's tenant says of each node. A node without an
	// entry is outside the serving set. The system shard reads none.
	sites []site

	// bannedNodes lists the nodes this group has removed. Their keys stay
	// banned in it, so none of them is added to it again.
	bannedNodes []string
}

// replica is one member of a group.
type replica struct {
	id     uint64
	nodeID string

	// voter is false for an observer.
	voter bool

	// answers says that the replica answers the group's leader. The leader's
	// own replica answers.
	answers bool

	// caughtUp says that an observer has the log up to its leader's.
	caughtUp bool

	// waitsForTenant says that an observer is placed and has not started,
	// because the tenant's barrier is not open on its node.
	waitsForTenant bool

	// lost says that the replica restarted with less than it had acknowledged.
	lost bool
}

// site is one node as a tenant's group sees it.
type site struct {
	nodeID string

	// inServingSet says that the tenant's signed placement policy admits the
	// node. For a tenant with no signed policy it is true of every admitted
	// node.
	inServingSet bool

	// poolHealthy says that the volume pool that would hold the replica on
	// the node is healthy.
	poolHealthy bool
}

// present says whether a group of the given kind can take a replica on the
// node now. A tenant's group takes members only; the system shard is how a
// waiting node becomes one.
func (n node) present(kind groupKind) bool {
	return n.live || (kind == kindSystem && n.advertised)
}

// mayVote says whether a group of the given kind can give a replica on the
// node a vote. The mark counts in the system shard only.
func (n node) mayVote(kind groupKind) bool {
	return kind != kindSystem || n.systemNode
}

// silentPast says whether the node has been silent for the wait.
func (n node) silentPast(wait time.Duration) bool {
	return !n.live && wait > 0 && n.silentFor >= wait
}

// healthy says whether the replica counts toward a majority that answers.
func (r replica) healthy() bool {
	return r.answers && !r.lost
}

// size is the desired size the rules work with.
func (g *group) size() int {
	return max(g.desiredSize, 1)
}

// tally counts the group's voters: all of them, those that answer, and those
// that are lost.
func (g *group) tally() (voters, healthy, lost int) {
	for _, r := range g.replicas {
		if !r.voter {
			continue
		}
		voters++
		if r.healthy() {
			healthy++
		}
		if r.lost {
			lost++
		}
	}
	return voters, healthy, lost
}

// holds says whether the group has a replica of any sort on the node.
func (g *group) holds(nodeID string) bool {
	for _, r := range g.replicas {
		if r.nodeID == nodeID {
			return true
		}
	}
	return false
}

// site returns what the group's tenant says of the node. A node it does not
// name gets the zero site, which admits nothing.
func (g *group) site(nodeID string) site {
	for _, s := range g.sites {
		if s.nodeID == nodeID {
			return s
		}
	}
	return site{nodeID: nodeID}
}

// majority says whether answering voters are a majority of voters.
func majority(answering, voters int) bool {
	return answering > voters/2
}
