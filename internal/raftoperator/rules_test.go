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
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

const (
	testWait    = 30 * time.Minute
	testRelease = "1.4.0"
	testShard   = 7
	testConfig  = 41
)

// testNode is a member that can take a replica of any group.
func testNode(id string) node {
	return node{
		id: id, live: true, release: testRelease,
		admitted: true, featureGate: true, joinAttested: true,
	}
}

func voterOn(id uint64, nodeID string) replica {
	return replica{id: id, nodeID: nodeID, voter: true, answers: true}
}

func observerOn(id uint64, nodeID string) replica {
	return replica{id: id, nodeID: nodeID, answers: true, caughtUp: true}
}

// testState has the nodes n1 to n<nodes> and one group that has nothing to do:
// three voters on n1, n2 and n3, desired size three. The nodes of the system
// shard are system nodes.
func testState(kind groupKind, nodes int) state {
	s := state{settings: settings{on: true, silentNodeWait: testWait}}
	g := group{
		shardID: testShard, kind: kind, configIndex: testConfig,
		desiredSize: 3, hasLeader: true,
		replicas: []replica{voterOn(1, "n1"), voterOn(2, "n2"), voterOn(3, "n3")},
	}
	for i := 1; i <= nodes; i++ {
		id := fmt.Sprintf("n%d", i)
		s.nodes = append(s.nodes, testNode(id))
		s.nodes[i-1].systemNode = kind == kindSystem
		if kind != kindSystem {
			g.sites = append(g.sites, site{nodeID: id, inServingSet: true, poolHealthy: true})
		}
	}
	s.groups = []group{g}
	return s
}

// silence takes the node's member record away, and the answers of its replicas
// with it.
func (s *state) silence(nodeID string, since time.Duration) {
	n := s.node(nodeID)
	n.live, n.silentFor = false, since
	for i := range s.groups {
		for j := range s.groups[i].replicas {
			if r := &s.groups[i].replicas[j]; r.nodeID == nodeID {
				r.answers = false
			}
		}
	}
}

func (s *state) node(id string) *node {
	return &s.nodes[slices.IndexFunc(s.nodes, func(n node) bool { return n.id == id })]
}

// decideOne decides a state of one group.
func decideOne(t *testing.T, s state) decision {
	t.Helper()
	got := decide(s)
	if len(got) != 1 {
		t.Fatalf("decisions = %d, want 1", len(got))
	}
	if got[0].shardID != s.groups[0].shardID {
		t.Fatalf("decision for shard %d, want %d", got[0].shardID, s.groups[0].shardID)
	}
	return got[0]
}

// wantStep fails unless the group's step is due and is the one given.
func wantStep(t *testing.T, s state, kind stepKind, replicaID uint64, nodeID string, why cause) {
	t.Helper()
	d := decideOne(t, s)
	want := step{
		kind: kind, shardID: testShard, configIndex: testConfig,
		replicaID: replicaID, nodeID: nodeID, cause: why,
	}
	if d.step != want || !d.due() {
		t.Fatalf("decision = %+v, want the due step %+v", d, want)
	}
}

// wantWait fails unless the group has no step and waits for what is given.
func wantWait(t *testing.T, s state, w wait) {
	t.Helper()
	if d := decideOne(t, s); d.step != (step{}) || d.wait != w || d.due() {
		t.Fatalf("decision = %+v, want no step and the wait %q", d, w)
	}
}

func TestRules_EachConditionHoldsTheGroup(t *testing.T) {
	// The group has two voters of three and n3 to add, so it has a step
	// whenever nothing holds it.
	base := func() state {
		s := testState(kindDatabase, 3)
		s.groups[0].replicas = s.groups[0].replicas[:2]
		return s
	}
	wantStep(t, base(), stepAddObserver, 0, "n3", causeBelowSize)

	t.Run("settings", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			change func(*settings)
			wait   wait
		}{
			{"report only", func(s *settings) { s.on = false }, waitReportOnly},
			{"paused", func(s *settings) { s.paused = true }, waitPaused},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := base()
				tc.change(&s.settings)
				d := decideOne(t, s)
				if d.due() || d.wait != tc.wait {
					t.Fatalf("decision = %+v, want it held by %q", d, tc.wait)
				}
				if d.step.kind != stepAddObserver || d.step.nodeID != "n3" {
					t.Fatalf("step = %+v, want the step that would be taken", d.step)
				}
			})
		}
	})

	for _, tc := range []struct {
		name   string
		change func(*state)
		wait   wait
	}{
		{"no leader", func(s *state) { s.groups[0].hasLeader = false }, waitLeader},
		{"no majority answers", func(s *state) { s.groups[0].replicas[1].answers = false }, waitMajority},
		{"change in progress", func(s *state) { s.groups[0].changing = true }, waitChange},
		{"rebalance or volume move", func(s *state) { s.groups[0].moving = true }, waitMove},
		{"being dropped", func(s *state) { s.groups[0].dropping = true }, waitDrop},
		{"cluster seal", func(s *state) { s.groups[0].sealed = true }, waitSeal},
		{"replica outside the serving set", func(s *state) { s.groups[0].sites[1].inServingSet = false }, waitServingSet},
		{"replica on a node the tenant does not name", func(s *state) { s.groups[0].sites = s.groups[0].sites[2:] }, waitServingSet},
		{"node not admitted", func(s *state) { s.node("n3").admitted = false }, waitAdmission},
		{"node fails the feature gate", func(s *state) { s.node("n3").featureGate = false }, waitAdmission},
		{"node fails the join attestation", func(s *state) { s.node("n3").joinAttested = false }, waitAdmission},
		{"node has no live record", func(s *state) { s.node("n3").live = false }, waitSpareNode},
		{"node outside the serving set", func(s *state) { s.groups[0].sites[2].inServingSet = false }, waitSpareNode},
		{"volume pool not healthy", func(s *state) { s.groups[0].sites[2].poolHealthy = false }, waitSpareNode},
		{"two releases in the group", func(s *state) { s.node("n2").release = "1.5.0" }, waitRelease},
		{"node to add names another release", func(s *state) { s.node("n3").release = "1.5.0" }, waitRelease},
		{"no live record in the group", func(s *state) {
			s.node("n1").live, s.node("n2").live = false, false
		}, waitRelease},
		{"not founded yet", func(s *state) {
			s.groups[0].hasLeader = false
			s.groups[0].replicas = []replica{{id: 1, nodeID: "n1", waitsForTenant: true}}
		}, waitTenant},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := base()
			tc.change(&s)
			wantWait(t, s, tc.wait)
		})
	}
}

func TestRules_OrderOfSteps(t *testing.T) {
	// Six voters for a desired size of five: every rule of the table applies.
	// Each case takes the reason for the step before it away.
	s := testState(kindHome, 9)
	g := &s.groups[0]
	g.desiredSize = 5
	g.replicas = []replica{
		voterOn(1, "n1"), voterOn(2, "n2"), voterOn(3, "n3"),
		voterOn(4, "n4"), voterOn(5, "n5"), voterOn(6, "n6"),
		observerOn(7, "n7"),
	}
	g.replicas[4].lost, g.replicas[4].answers = true, false
	s.silence("n6", testWait)
	wantStep(t, s, stepReplace, 5, "n5", causeLostReplica)

	g.replicas[4] = voterOn(8, "n5")
	wantStep(t, s, stepRemove, 6, "n6", causeSilentVoter)

	g.desiredSize = 6
	wantStep(t, s, stepPromote, 7, "n7", causeSilentVoter)
	withObserver := slices.Clone(g.replicas)
	g.replicas = g.replicas[:6]
	wantStep(t, s, stepAddObserver, 0, "n7", causeSilentVoter)

	g.replicas = slices.Delete(withObserver, 5, 6)
	wantStep(t, s, stepPromote, 7, "n7", causeBelowSize)

	g.desiredSize = 5
	g.bannedNodes = []string{"n6"}
	wantStep(t, s, stepAddObserver, 0, "n8", causeNodeBelongs)

	g.replicas = append(g.replicas, observerOn(9, "n8"), observerOn(10, "n9"))
	wantWait(t, s, waitNothing)
}

func TestRules_AddsBeforeItRemoves(t *testing.T) {
	for _, kind := range []groupKind{kindDatabase, kindHome, kindSystem} {
		t.Run(fmt.Sprintf("kind %d", kind), func(t *testing.T) {
			s := testState(kind, 4)
			g := &s.groups[0]
			if kind == kindSystem {
				wantStep(t, s, stepAddObserver, 0, "n4", causeNodeBelongs)
			}

			s.silence("n3", testWait-1)
			s.node("n4").live = false
			wantWait(t, s, waitNothing)

			s.node("n4").live = true
			s.silence("n3", testWait)
			wantStep(t, s, stepAddObserver, 0, "n4", causeSilentVoter)

			g.replicas = append(g.replicas, replica{id: 4, nodeID: "n4", answers: true})
			wantWait(t, s, waitCatchUp)

			g.replicas[3].caughtUp = true
			wantStep(t, s, stepPromote, 4, "n4", causeSilentVoter)

			g.replicas[3].voter = true
			wantStep(t, s, stepRemove, 3, "n3", causeSilentVoter)

			g.replicas = slices.Delete(g.replicas, 2, 3)
			g.bannedNodes = []string{"n3"}
			wantWait(t, s, waitNothing)
		})
	}
}

func TestRules_NeverRemovesAVoterThatAnswers(t *testing.T) {
	// More voters than the desired size, and every node answers.
	s := testState(kindDatabase, 5)
	g := &s.groups[0]
	g.replicas = append(g.replicas, voterOn(4, "n4"), voterOn(5, "n5"))
	wantWait(t, s, waitNothing)

	g.desiredSize = 1
	wantWait(t, s, waitNothing)

	// A time left over from an earlier silence says nothing of a live node.
	s.node("n5").silentFor = 10 * testWait
	wantWait(t, s, waitNothing)

	// The replica is stopped, but its node answers.
	g.replicas[4].answers = false
	wantWait(t, s, waitNothing)

	// The wait is not over, or is not set.
	s.silence("n5", testWait-1)
	wantWait(t, s, waitNothing)
	s.silence("n5", testWait)
	s.settings.silentNodeWait = 0
	wantWait(t, s, waitNothing)

	s.settings.silentNodeWait = testWait
	wantStep(t, s, stepRemove, 5, "n5", causeSilentVoter)

	// A node the state does not list has been silent for no time.
	s.nodes = s.nodes[:4]
	wantWait(t, s, waitNothing)
}

func TestRules_NeverBelowTheDesiredSize(t *testing.T) {
	for desired := -1; desired <= 5; desired++ {
		for voters := 1; voters <= 6; voters++ {
			s := testState(kindDatabase, voters)
			g := &s.groups[0]
			g.desiredSize = desired
			g.replicas = nil
			for i := 1; i <= voters; i++ {
				g.replicas = append(g.replicas, voterOn(uint64(i), fmt.Sprintf("n%d", i)))
			}
			// The replica still answers, so that only the size counts.
			s.node("n1").live, s.node("n1").silentFor = false, testWait
			d := decideOne(t, s)
			removes := d.step.kind == stepRemove
			if want := voters > 1 && voters-1 >= desired && voters-1 > (voters-1)/2; removes != want {
				t.Errorf("%d voters, desired size %d: removes = %v, want %v (%+v)", voters, desired, removes, want, d)
			}
		}
	}
}

func TestRules_RemovalLeavesAMajority(t *testing.T) {
	// Three of five voters answer, and the one on the silent node is among
	// them: without it two of four would.
	s := testState(kindDatabase, 5)
	g := &s.groups[0]
	g.replicas = append(g.replicas, voterOn(4, "n4"), voterOn(5, "n5"))
	g.replicas[3].answers, g.replicas[4].answers = false, false
	s.node("n1").live, s.node("n1").silentFor = false, testWait
	wantWait(t, s, waitMajority)

	// Of two silent voters the one that does not answer goes first.
	s.silence("n5", testWait)
	wantStep(t, s, stepRemove, 5, "n5", causeSilentVoter)
}

func TestRules_NoSpareNodeNoChange(t *testing.T) {
	s := testState(kindDatabase, 3)
	s.silence("n3", 100*testWait)
	wantWait(t, s, waitSpareNode)

	t.Run("a silent node is no spare node", func(t *testing.T) {
		s := testState(kindDatabase, 4)
		s.silence("n3", testWait)
		s.silence("n4", 0)
		wantWait(t, s, waitSpareNode)
	})
	t.Run("a node the group removed is no spare node", func(t *testing.T) {
		s := testState(kindDatabase, 4)
		s.silence("n3", testWait)
		s.groups[0].bannedNodes = []string{"n4"}
		wantWait(t, s, waitSpareNode)
	})
	t.Run("a node that waits to join is one for the system shard only", func(t *testing.T) {
		for _, kind := range []groupKind{kindDatabase, kindSystem} {
			s := testState(kind, 4)
			s.silence("n3", testWait)
			s.node("n4").live, s.node("n4").advertised = false, true
			if kind == kindSystem {
				wantStep(t, s, stepAddObserver, 0, "n4", causeSilentVoter)
			} else {
				wantWait(t, s, waitSpareNode)
			}
		}
	})
	t.Run("a growing group waits too", func(t *testing.T) {
		s := testState(kindSystem, 1)
		s.groups[0].replicas = s.groups[0].replicas[:1]
		wantWait(t, s, waitSystemNode)
	})
}

func TestRules_MixedReleasesNoChange(t *testing.T) {
	// Every step of the table, each with one node of the group on another
	// release.
	for name, change := range map[string]func(*state){
		"replace": func(s *state) { s.groups[0].replicas[2].lost = true },
		"remove": func(s *state) {
			s.groups[0].replicas = append(s.groups[0].replicas, voterOn(4, "n4"))
			s.silence("n3", testWait)
		},
		"replace a silent voter": func(s *state) { s.silence("n3", testWait) },
		"promote": func(s *state) {
			s.groups[0].replicas[2] = observerOn(3, "n3")
		},
		"add": func(s *state) { s.groups[0].replicas = s.groups[0].replicas[:2] },
	} {
		t.Run(name, func(t *testing.T) {
			s := testState(kindDatabase, 4)
			change(&s)
			if d := decideOne(t, s); !d.due() {
				t.Fatalf("decision = %+v, want a step while one release runs", d)
			}
			s.node("n2").release = "1.5.0"
			wantWait(t, s, waitRelease)
		})
	}

	// A silent node has no record, so its release does not count.
	s := testState(kindDatabase, 4)
	s.silence("n3", testWait)
	s.node("n3").release = "1.3.0"
	wantStep(t, s, stepAddObserver, 0, "n4", causeSilentVoter)

	// Nodes that all name no release do not name the same one.
	unnamed := testState(kindDatabase, 4)
	unnamed.silence("n3", testWait)
	for i := range unnamed.nodes {
		unnamed.nodes[i].release = ""
	}
	wantWait(t, unnamed, waitRelease)

	// The spare node has to name the group's release.
	s.node("n4").release = "1.5.0"
	wantWait(t, s, waitRelease)
}

func TestRules_LostMajorityIsAPersonsAct(t *testing.T) {
	s := testState(kindDatabase, 5)
	g := &s.groups[0]
	for i := 1; i < 3; i++ {
		g.replicas[i].lost, g.replicas[i].answers = true, false
	}
	wantWait(t, s, waitPerson)

	// A group that lost its majority has no leader either.
	g.hasLeader = false
	wantWait(t, s, waitPerson)

	// Voters that are away can come back. That is no person's act.
	for i := 1; i < 3; i++ {
		g.replicas[i].lost = false
	}
	g.hasLeader = true
	wantWait(t, s, waitMajority)

	// A lost replica that says it answers is no part of the majority.
	g.replicas[1].answers, g.replicas[1].lost = true, true
	wantWait(t, s, waitMajority)

	// One lost voter of three is replaced.
	g.replicas[2].answers = true
	wantStep(t, s, stepReplace, 2, "n2", causeLostReplica)
}

func TestRules_LostReplica(t *testing.T) {
	lost := func(kind groupKind) state {
		s := testState(kind, 3)
		r := &s.groups[0].replicas[2]
		r.lost, r.answers = true, false
		return s
	}

	t.Run("on a node with an unhealthy volume pool", func(t *testing.T) {
		s := lost(kindDatabase)
		s.groups[0].sites[2].poolHealthy = false
		wantWait(t, s, waitVolumePool)
	})
	t.Run("on a node that is away", func(t *testing.T) {
		s := lost(kindDatabase)
		s.silence("n3", testWait-1)
		wantWait(t, s, waitNode)
	})
	t.Run("on a silent node it is replaced as a silent voter", func(t *testing.T) {
		s := lost(kindDatabase)
		s.nodes = append(s.nodes, testNode("n4"))
		s.groups[0].sites = append(s.groups[0].sites, site{nodeID: "n4", inServingSet: true, poolHealthy: true})
		s.silence("n3", testWait)
		wantStep(t, s, stepAddObserver, 0, "n4", causeSilentVoter)
	})
	t.Run("of the system shard, on a node that waits to be added", func(t *testing.T) {
		s := lost(kindSystem)
		s.silence("n3", testWait)
		s.node("n3").advertised = true
		wantStep(t, s, stepReplace, 3, "n3", causeLostReplica)
	})
}

// systemShard is the system shard of testState in which only the nodes named
// are system nodes.
func systemShard(nodes int, systemNodes ...string) state {
	s := testState(kindSystem, nodes)
	for i := range s.nodes {
		s.nodes[i].systemNode = slices.Contains(systemNodes, s.nodes[i].id)
	}
	return s
}

func TestRules_SystemShardPromotesOnlySystemNodes(t *testing.T) {
	t.Run("below the desired size", func(t *testing.T) {
		s := systemShard(4, "n1", "n2", "n4")
		g := &s.groups[0]
		g.replicas = append(g.replicas[:2], observerOn(3, "n3"), observerOn(4, "n4"))
		wantStep(t, s, stepPromote, 4, "n4", causeBelowSize)

		// Without the mark the same observer stays one.
		s.node("n4").systemNode = false
		wantWait(t, s, waitSystemNode)

		// The mark alone is not enough.
		s.node("n4").systemNode = true
		g.replicas[3].caughtUp = false
		wantWait(t, s, waitCatchUp)
	})
	t.Run("for a silent voter", func(t *testing.T) {
		s := systemShard(5, "n1", "n2", "n3", "n5")
		g := &s.groups[0]
		g.replicas = append(g.replicas, observerOn(4, "n4"), observerOn(5, "n5"))
		s.silence("n3", testWait)
		wantStep(t, s, stepPromote, 5, "n5", causeSilentVoter)

		s.node("n5").systemNode = false
		wantWait(t, s, waitSystemNode)
	})
	t.Run("at the desired size nobody", func(t *testing.T) {
		s := systemShard(5, "n1", "n2", "n3")
		g := &s.groups[0]
		g.replicas = append(g.replicas, observerOn(4, "n4"), observerOn(5, "n5"))
		wantWait(t, s, waitNothing)
	})
}

func TestRules_SystemShardSpareNodeIsASystemNode(t *testing.T) {
	t.Run("for a silent voter", func(t *testing.T) {
		s := systemShard(5, "n1", "n2", "n3", "n5")
		s.silence("n3", testWait)
		wantStep(t, s, stepAddObserver, 0, "n5", causeSilentVoter)
	})
	t.Run("for a shard below its desired size", func(t *testing.T) {
		s := systemShard(5, "n1", "n2", "n5")
		g := &s.groups[0]
		g.replicas = g.replicas[:2]
		wantStep(t, s, stepAddObserver, 0, "n5", causeBelowSize)

		// An observer on another node that is catching up holds it up in
		// neither case.
		g.replicas = append(g.replicas, replica{id: 3, nodeID: "n3", answers: true})
		wantStep(t, s, stepAddObserver, 0, "n5", causeBelowSize)
		g.replicas = append(g.replicas, voterOn(4, "n4"))
		s.silence("n4", testWait)
		wantStep(t, s, stepAddObserver, 0, "n5", causeSilentVoter)
	})
	t.Run("for a lost voter", func(t *testing.T) {
		s := systemShard(3, "n1", "n2")
		r := &s.groups[0].replicas[2]
		r.lost, r.answers = true, false
		wantWait(t, s, waitSystemNode)

		// A lost observer has no vote to hand on.
		s.groups[0].desiredSize = 2
		r.voter = false
		wantStep(t, s, stepReplace, 3, "n3", causeLostReplica)

		r.voter = true
		s.node("n3").systemNode = true
		wantStep(t, s, stepReplace, 3, "n3", causeLostReplica)
	})
}

func TestRules_SystemShardWaitsForASystemNode(t *testing.T) {
	for name, change := range map[string]func(*state){
		"silent voter": func(s *state) { s.silence("n3", testWait) },
		"below the desired size": func(s *state) {
			s.groups[0].replicas = slices.Delete(s.groups[0].replicas, 2, 3)
			s.groups[0].bannedNodes = []string{"n3"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := systemShard(4, "n1", "n2", "n3")
			change(&s)

			// The other node belongs in the shard, and not for a vote.
			wantStep(t, s, stepAddObserver, 0, "n4", causeNodeBelongs)
			g := &s.groups[0]
			g.replicas = append(g.replicas, replica{id: 4, nodeID: "n4", answers: true})
			wantWait(t, s, waitSystemNode)
			g.replicas[len(g.replicas)-1].caughtUp = true
			wantWait(t, s, waitSystemNode)

			// A system node that is not admitted yet is named by what it
			// lacks, and one that is ends the wait.
			n := testNode("n5")
			n.systemNode, n.admitted = true, false
			s.nodes = append(s.nodes, n)
			wantWait(t, s, waitAdmission)
			s.node("n5").admitted = true
			if d := decideOne(t, s); !d.due() || d.step.kind != stepAddObserver || d.step.nodeID != "n5" {
				t.Fatalf("decision = %+v, want an observer on n5", d)
			}
		})
	}
}

func TestRules_LostSystemMajorityPromotesNobody(t *testing.T) {
	away := func() state {
		s := systemShard(5, "n1", "n2", "n3")
		g := &s.groups[0]
		g.replicas = append(g.replicas, observerOn(4, "n4"), observerOn(5, "n5"))
		s.silence("n2", testWait)
		s.silence("n3", testWait)
		return s
	}

	s := away()
	wantWait(t, s, waitMajority)
	s.groups[0].hasLeader = false
	wantWait(t, s, waitLeader)

	lost := away()
	lost.groups[0].replicas[1].lost, lost.groups[0].replicas[2].lost = true, true
	wantWait(t, lost, waitPerson)

	// One of the two returns. The shard has its majority again, and the two
	// observers still get no vote for the node that stays away.
	s = away()
	s.node("n2").live = true
	s.groups[0].replicas[1].answers = true
	wantWait(t, s, waitSystemNode)
}

func TestRules_TenantGroupsIgnoreTheMark(t *testing.T) {
	// Every step that gives a vote or leads to one, with the mark on no node
	// and on every node.
	for name, tc := range map[string]struct {
		change func(*state)
		kind   stepKind
		id     uint64
		nodeID string
		cause  cause
	}{
		"promote": {func(s *state) {
			s.groups[0].replicas[2] = observerOn(3, "n3")
		}, stepPromote, 3, "n3", causeBelowSize},
		"promote for a silent voter": {func(s *state) {
			s.groups[0].replicas = append(s.groups[0].replicas, observerOn(4, "n4"))
			s.silence("n3", testWait)
		}, stepPromote, 4, "n4", causeSilentVoter},
		"add": {func(s *state) {
			s.groups[0].replicas = s.groups[0].replicas[:2]
			s.groups[0].bannedNodes = []string{"n3"}
		}, stepAddObserver, 0, "n4", causeBelowSize},
		"add for a silent voter": {func(s *state) {
			s.silence("n3", testWait)
		}, stepAddObserver, 0, "n4", causeSilentVoter},
		"replace": {func(s *state) {
			s.groups[0].replicas[2].lost = true
		}, stepReplace, 3, "n3", causeLostReplica},
	} {
		for _, kind := range []groupKind{kindDatabase, kindHome} {
			for _, marked := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, kind %d, marked %v", name, kind, marked), func(t *testing.T) {
					s := testState(kind, 4)
					for i := range s.nodes {
						s.nodes[i].systemNode = marked
					}
					tc.change(&s)
					wantStep(t, s, tc.kind, tc.id, tc.nodeID, tc.cause)
				})
			}
		}
	}

	s := testState(kindDatabase, 3)
	s.silence("n3", testWait)
	wantWait(t, s, waitSpareNode)
}

func TestRules_OneNewReplicaPerNode(t *testing.T) {
	// Three groups with two voters of three, and only n3 to add.
	s := testState(kindDatabase, 3)
	s.groups[0].replicas = s.groups[0].replicas[:2]
	for i := uint64(1); i < 3; i++ {
		g := s.groups[0]
		g.shardID = testShard + i
		g.replicas = slices.Clone(g.replicas)
		s.groups = append(s.groups, g)
	}
	check := func(want ...string) {
		t.Helper()
		for i, d := range decide(s) {
			got := string(d.wait)
			if d.due() {
				got = string(d.step.kind) + " " + d.step.nodeID
			}
			if got != want[i] {
				t.Fatalf("group %d: %q, want %q", i, got, want[i])
			}
		}
	}
	check("add-observer n3", string(waitReceiving), string(waitReceiving))

	// The first group's observer is catching up: n3 stays taken.
	s.groups[0].replicas = append(s.groups[0].replicas, replica{id: 3, nodeID: "n3", answers: true})
	check(string(waitCatchUp), string(waitReceiving), string(waitReceiving))

	// An observer that waits for its tenant holds up no other group.
	s.groups[0].replicas[2] = replica{id: 3, nodeID: "n3", waitsForTenant: true}
	check(string(waitTenant), "add-observer n3", string(waitReceiving))

	// A replacement of a lost replica takes its node too.
	s.groups[0].replicas[2] = replica{id: 3, nodeID: "n3", voter: true, lost: true}
	check("replace n3", string(waitReceiving), string(waitReceiving))

	// With a second node to add, the group after it goes there.
	s.nodes = append(s.nodes, testNode("n4"))
	for i := range s.groups {
		s.groups[i].sites = append(slices.Clone(s.groups[i].sites), site{nodeID: "n4", inServingSet: true, poolHealthy: true})
	}
	check("replace n3", "add-observer n4", string(waitReceiving))
}

func TestRules_OutsideTheServingSetIsNoSpareNode(t *testing.T) {
	for _, kind := range []groupKind{kindDatabase, kindHome} {
		s := testState(kind, 5)
		s.silence("n3", testWait)
		s.groups[0].sites = s.groups[0].sites[:4]
		s.groups[0].sites[3].inServingSet = false
		wantWait(t, s, waitSpareNode)

		s.groups[0].sites[3].inServingSet = true
		wantStep(t, s, stepAddObserver, 0, "n4", causeSilentVoter)
	}
}

func TestRules_ObserverOfAGrowingGroup(t *testing.T) {
	grow := func(kind groupKind, r replica) state {
		s := testState(kind, 4)
		s.groups[0].replicas = append(s.groups[0].replicas[:2:2], r)
		return s
	}

	t.Run("waits for its tenant", func(t *testing.T) {
		s := grow(kindDatabase, replica{id: 3, nodeID: "n3", waitsForTenant: true})
		wantWait(t, s, waitTenant)
	})
	t.Run("of a home group that waits holds up no other node", func(t *testing.T) {
		s := grow(kindHome, replica{id: 3, nodeID: "n3", waitsForTenant: true})
		wantStep(t, s, stepAddObserver, 0, "n4", causeBelowSize)
		s.nodes = s.nodes[:3]
		wantWait(t, s, waitTenant)
	})
	t.Run("on a node that is away", func(t *testing.T) {
		s := grow(kindDatabase, observerOn(3, "n3"))
		s.silence("n3", testWait-1)
		wantWait(t, s, waitNode)

		// It is left in place after the wait, and the group grows elsewhere.
		s.silence("n3", testWait)
		wantStep(t, s, stepAddObserver, 0, "n4", causeBelowSize)
	})
	t.Run("that catches up counts before one that waits", func(t *testing.T) {
		s := testState(kindDatabase, 3)
		s.groups[0].replicas = []replica{
			voterOn(1, "n1"),
			{id: 2, nodeID: "n2", answers: true},
			{id: 3, nodeID: "n3", waitsForTenant: true},
		}
		wantWait(t, s, waitCatchUp)
	})
}

func TestRules_HomeGroupStaysWithinTheQuota(t *testing.T) {
	s := testState(kindHome, 5)
	s.groups[0].maxReplicas = 4
	wantStep(t, s, stepAddObserver, 0, "n4", causeNodeBelongs)

	s.groups[0].maxReplicas = 3
	wantWait(t, s, waitNothing)

	s.groups[0].desiredSize = 5
	wantWait(t, s, waitQuota)

	// A replacement is not counted: the voter it replaces goes.
	s.groups[0].desiredSize = 3
	s.silence("n3", testWait)
	wantStep(t, s, stepAddObserver, 0, "n4", causeSilentVoter)
}

func TestRules_AddsOnTheNodeWithTheFewestReplicas(t *testing.T) {
	s := testState(kindDatabase, 5)
	s.silence("n3", testWait)
	other := testState(kindDatabase, 5).groups[0]
	other.shardID++
	other.desiredSize = 1
	other.replicas = []replica{voterOn(1, "n4")}
	s.groups = append(s.groups, other)
	if d := decide(s)[0]; !d.due() || d.step.nodeID != "n5" {
		t.Fatalf("decision = %+v, want an observer on n5", d)
	}
}

func TestRules_SameStateSameDecisions(t *testing.T) {
	s := testState(kindSystem, 6)
	s.silence("n3", testWait)
	want := decide(s)
	slices.Reverse(s.nodes)
	slices.Reverse(s.groups[0].replicas)
	if got := decide(s); !slices.Equal(got, want) {
		t.Fatalf("decisions = %+v, want %+v", got, want)
	}
}

// dice reads small numbers from a fuzz input, and zeros after its end.
type dice struct{ data []byte }

func (d *dice) n(limit int) int {
	if len(d.data) == 0 {
		return 0
	}
	b := d.data[0]
	d.data = d.data[1:]
	return int(b) % limit
}

// rarely is true for one value in eight.
func (d *dice) rarely() bool { return d.n(8) == 7 }

func (d *dice) node(id string) node {
	n := testNode(id)
	n.live = !d.rarely() && !d.rarely()
	n.silentFor = time.Duration(d.n(3)) * testWait / 2
	n.advertised = d.rarely()
	n.admitted = !d.rarely()
	n.systemNode = d.n(3) != 0
	if d.rarely() && d.rarely() {
		n.release = "1.5.0"
	}
	return n
}

func (d *dice) state() state {
	s := state{settings: settings{on: true, silentNodeWait: testWait}}
	nodes := 1 + d.n(7)
	for i := range nodes {
		s.nodes = append(s.nodes, d.node(fmt.Sprintf("n%d", i+1)))
	}
	for i := range 1 + d.n(3) {
		g := group{
			shardID: uint64(i + 1), kind: groupKind(d.n(3)),
			desiredSize: d.n(6), maxReplicas: d.n(8), hasLeader: true,
		}
		for j := range nodes {
			id := s.nodes[j].id
			if g.kind != kindSystem {
				g.sites = append(g.sites, site{nodeID: id, inServingSet: true, poolHealthy: !d.rarely()})
			}
			if d.n(3) == 0 {
				g.sites = slices.DeleteFunc(g.sites, func(s site) bool { return s.nodeID == id && d.rarely() })
				continue
			}
			g.replicas = append(g.replicas, replica{
				id: uint64(j + 1), nodeID: id, voter: d.n(4) != 0,
				answers: !d.rarely(), caughtUp: d.n(2) == 0,
				waitsForTenant: d.rarely(), lost: d.rarely(),
			})
		}
		s.groups = append(s.groups, g)
	}
	return s
}

// voters returns the group's voters and those of them that answer, counted
// apart from the code under test.
func voters(g group) (all, answering int) {
	for _, r := range g.replicas {
		if r.voter {
			all++
			if r.answers && !r.lost {
				answering++
			}
		}
	}
	return all, answering
}

// apply takes the step on the group and fails if the rules do not allow it.
func apply(t *testing.T, s *state, g *group, st step, newID uint64) {
	t.Helper()
	i := slices.IndexFunc(g.replicas, func(r replica) bool { return r.id == st.replicaID })
	if st.kind != stepAddObserver && (i < 0 || g.replicas[i].nodeID != st.nodeID) {
		t.Fatalf("step %+v names no replica of %+v", st, g.replicas)
	}
	switch st.kind {
	case stepReplace:
		if !g.replicas[i].lost {
			t.Fatalf("step %+v replaces a replica that is not lost", st)
		}
		g.replicas[i] = replica{id: newID, nodeID: st.nodeID, voter: g.replicas[i].voter, answers: true, caughtUp: true}
	case stepRemove:
		if n := s.node(st.nodeID); n.live || n.silentFor < s.settings.silentNodeWait {
			t.Fatalf("step %+v removes a voter whose node is %+v", st, *n)
		}
		g.replicas = slices.Delete(g.replicas, i, i+1)
		g.bannedNodes = append(g.bannedNodes, st.nodeID)
		if all, _ := voters(*g); all < g.desiredSize {
			t.Fatalf("step %+v leaves %d voters, desired size %d", st, all, g.desiredSize)
		}
	case stepPromote:
		if r := g.replicas[i]; r.voter || !r.caughtUp {
			t.Fatalf("step %+v promotes %+v", st, r)
		}
		g.replicas[i].voter = true
	case stepAddObserver:
		if slices.ContainsFunc(g.replicas, func(r replica) bool { return r.nodeID == st.nodeID }) {
			t.Fatalf("step %+v adds a second replica on its node", st)
		}
		if g.kind != kindSystem && !slices.Contains(g.sites, site{nodeID: st.nodeID, inServingSet: true, poolHealthy: true}) {
			t.Fatalf("step %+v adds a replica where the tenant takes none", st)
		}
		g.replicas = append(g.replicas, replica{id: newID, nodeID: st.nodeID, answers: true})
	default:
		t.Fatalf("a due step of the kind %q", st.kind)
	}
}

// fuzzPasses runs passes over random states and takes the steps they decide.
// Between two passes observers catch up and nodes change. It calls check after
// each step, with the group as it was before the step and as it is now.
func fuzzPasses(f *testing.F, check func(t *testing.T, s *state, before, after group, st step)) {
	rng := rand.New(rand.NewPCG(3260, 5))
	for range 512 {
		seed := make([]byte, 256)
		for i := range seed {
			seed[i] = byte(rng.UintN(256))
		}
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		d := &dice{data: data}
		s := d.state()
		newID := uint64(100)
		for range 12 {
			receiving := make(map[string]bool)
			for i, dec := range decide(s) {
				if !dec.due() {
					continue
				}
				g := &s.groups[i]
				if dec.step.kind == stepAddObserver || dec.step.kind == stepReplace {
					if receiving[dec.step.nodeID] {
						t.Fatalf("node %s gets two new replicas in one pass", dec.step.nodeID)
					}
					receiving[dec.step.nodeID] = true
				}
				newID++
				before := *g
				before.replicas = slices.Clone(g.replicas)
				apply(t, &s, g, dec.step, newID)
				check(t, &s, before, *g, dec.step)
			}
			for i := range s.groups {
				for j := range s.groups[i].replicas {
					if r := &s.groups[i].replicas[j]; !r.voter && r.answers {
						r.caughtUp = true
					}
				}
			}
			if len(d.data) > 0 {
				id := s.nodes[d.n(len(s.nodes))].id
				*s.node(id) = d.node(id)
			}
		}
	})
}

// FuzzRules_NeverLosesAMajority: whatever the states are, a majority of the
// configuration that a step leaves answers.
func FuzzRules_NeverLosesAMajority(f *testing.F) {
	fuzzPasses(f, func(t *testing.T, _ *state, _, after group, st step) {
		if all, answering := voters(after); 2*answering <= all {
			t.Fatalf("after %+v %d of %d voters answer", st, answering, all)
		}
	})
}

// FuzzRules_SystemVotersAreSystemNodes: whatever the states are, a replica
// that votes in the system shard after a step and did not before is on a
// system node, and so is an observer that is added for a vote.
func FuzzRules_SystemVotersAreSystemNodes(f *testing.F) {
	fuzzPasses(f, func(t *testing.T, s *state, before, after group, st step) {
		if after.kind != kindSystem {
			return
		}
		for _, r := range after.replicas {
			voted := slices.ContainsFunc(before.replicas, func(b replica) bool { return b.id == r.id && b.voter })
			if r.voter && !voted && !s.node(r.nodeID).systemNode {
				t.Fatalf("step %+v gives %+v a vote on a node that is no system node", st, r)
			}
		}
		if st.kind == stepAddObserver && st.cause != causeNodeBelongs && !s.node(st.nodeID).systemNode {
			t.Fatalf("step %+v adds an observer for a vote on a node that is no system node", st)
		}
	})
}
