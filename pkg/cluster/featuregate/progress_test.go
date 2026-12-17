// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package featuregate

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
)

// closed reports whether ch is closed, without blocking.
func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Progress closes when a member advertises or withdraws, and when the
// members a committed-acknowledgement round waits on change; an
// advertisement that changes nothing, and a round still waiting on the
// same members, are no progress (go-qrdb#2624).
func TestGateProgress_AdvertisementsAndRoundAcknowledgements(t *testing.T) {
	g := decisionGate(t)
	joined := cluster.MemberEvent{Type: cluster.MemberJoined,
		Member: cluster.Member{NodeID: 2, Address: "n2:7000", Features: []string{string(GuardedWrites)}}}

	p := g.Progress()
	g.apply(0, joined)
	if !closed(p) {
		t.Fatal("a member advertising is no progress")
	}

	p = g.Progress()
	g.apply(0, joined)
	if closed(p) {
		t.Fatal("an advertisement that changes nothing is progress")
	}

	g.apply(0, cluster.MemberEvent{Type: cluster.MemberLeft, Member: joined.Member})
	if !closed(p) {
		t.Fatal("a member withdrawing is no progress")
	}

	p = g.Progress()
	g.noteWaiting(GuardedWrites, []uint64{2, 3})
	if !closed(p) {
		t.Fatal("a round starting to wait is no progress")
	}
	p = g.Progress()
	g.noteWaiting(GuardedWrites, []uint64{2, 3})
	if closed(p) {
		t.Fatal("a round waiting on the same members is progress")
	}
	g.noteWaiting(GuardedWrites, []uint64{3})
	if !closed(p) {
		t.Fatal("a member acknowledging is no progress")
	}
}
