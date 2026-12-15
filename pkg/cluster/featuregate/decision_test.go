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
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// putDecision writes the decision record of f as member id decided it,
// straight through the store, as nothing in the package writes withdrawn.
func putDecision(t *testing.T, kv ActivationKV, f feature.Feature, s DecisionState, id uint64) {
	t.Helper()
	value, err := json.Marshal(DecisionRecord{Feature: f, State: s, ReplicaID: id})
	if err != nil {
		t.Fatal(err)
	}
	won, err := kv.PutIfAbsent(context.Background(), decisionKey(f), value)
	if err != nil || !won {
		t.Fatalf("put decision %s %s: won=%v err=%v", f, s, won, err)
	}
}

// An unsupported feature held prepared does not stop the N binary's boot
// check; held committed, it refuses with an error naming the feature.
func TestCheckLedger_RefusesCommittedOnlyAndNamesTheFeature(t *testing.T) {
	const future feature.Feature = "future-opcode"
	dir := t.TempDir()
	if err := RecordPrepared(dir, future); err != nil {
		t.Fatal(err)
	}
	if err := CheckLedger(dir); err != nil {
		t.Fatalf("prepared entry refused the boot: %v", err)
	}
	if err := RecordCommitted(dir, future); err != nil {
		t.Fatal(err)
	}
	err := CheckLedger(dir)
	var unsupported *UnsupportedFeatureError
	if !errors.As(err, &unsupported) || unsupported.Feature != future {
		t.Fatalf("CheckLedger = %v, want *UnsupportedFeatureError naming %s", err, future)
	}
	prepared, err := ReadPrepared(dir)
	if err != nil || slices.Contains(prepared, future) {
		t.Fatalf("committed feature still prepared: %v %v", prepared, err)
	}
}

// Every member decides at once: exactly one write is the decision, and
// every member reads the same winner.
func TestDecideActivated_ConcurrentDecisionsOneWins(t *testing.T) {
	f := GuardedWrites
	kv := newMemKV()
	// Not started: a started third member would decide on its own once
	// every member has recorded.
	gates := make([]*Gate, 3)
	for i := range gates {
		g, err := New(Config{Self: Self{ReplicaID: uint64(i + 1), Address: "n:7000"},
			SystemShardID: systemShard, Members: threeNodes(), LedgerDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		gates[i] = g
	}
	recs := make([]DecisionRecord, len(gates))
	wins := make([]bool, len(gates))
	errs := make([]error, len(gates))
	var wg sync.WaitGroup
	for i, g := range gates {
		wg.Add(1)
		go func() {
			defer wg.Done()
			recs[i], wins[i], errs[i] = g.decideActivated(context.Background(), kv, f)
		}()
	}
	wg.Wait()
	winners := 0
	for i := range gates {
		if errs[i] != nil {
			t.Fatalf("member %d: %v", i+1, errs[i])
		}
		if wins[i] {
			winners++
		}
		if !reflect.DeepEqual(recs[i], recs[0]) || recs[i].State != DecisionActivated {
			t.Fatalf("member %d read %+v, member 1 read %+v", i+1, recs[i], recs[0])
		}
	}
	if winners != 1 {
		t.Fatalf("%d decisions won, want exactly 1", winners)
	}
}

// A withdrawn decision stands against a later activation: the loser reads
// it, enables nothing, and stays prepared.
func TestActivate_WithdrawnDecisionClearsMembersPrepared(t *testing.T) {
	f := GuardedWrites
	dir := t.TempDir()
	g, kv := recordGate(t, dir)
	markRecorded(t, kv, f, 2)
	markRecorded(t, kv, f, 3)
	putDecision(t, kv, f, DecisionWithdrawn, 2)

	rec, won, err := g.decideActivated(context.Background(), kv, f)
	if err != nil || won || rec.State != DecisionWithdrawn || rec.ReplicaID != 2 {
		t.Fatalf("decideActivated = %+v won=%v err=%v, want member 2's withdrawn", rec, won, err)
	}
	if err := RecordPrepared(dir, f); err != nil {
		t.Fatal(err)
	}
	markRecorded(t, kv, f, 1)
	g.activate(context.Background(), kv)
	if g.Activated(f) || kv.has(ActivationPrefix+string(f)) {
		t.Fatal("withdrawn feature activated")
	}
	committed, _ := ReadLedger(dir)
	prepared, _ := ReadPrepared(dir)
	if slices.Contains(committed, f) || slices.Contains(prepared, f) {
		t.Fatalf("ledger committed=%v prepared=%v, want %s in neither", committed, prepared, f)
	}
	if kv.has(recordedKey(f, 1)) || !kv.has(recordedKey(f, 2)) {
		t.Fatal("reading the withdrawal must drop this member's recorded key and only its own")
	}
	if rec, _, _ := readDecision(context.Background(), kv, f); rec.State != DecisionWithdrawn {
		t.Fatalf("decision = %+v, want withdrawn while member 2 is a member", rec)
	}
}

// A member down while the decision committed holds the feature prepared;
// on restart it reads the decision and commits, with or without the
// activation mirror written.
func TestStart_RestartAfterDecisionCommits(t *testing.T) {
	for _, mirrored := range []bool{false, true} {
		t.Run(map[bool]string{false: "decision only", true: "decision and mirror"}[mirrored], func(t *testing.T) {
			f := GuardedWrites
			dir := t.TempDir()
			kv := newMemKV()
			if err := RecordPrepared(dir, f); err != nil {
				t.Fatal(err)
			}
			putDecision(t, kv, f, DecisionActivated, 2)
			markCommitted(t, kv, f, 2) // the members that were up acknowledged it
			markCommitted(t, kv, f, 3)
			if mirrored {
				value, _ := json.Marshal(activationRecord{Feature: f, ReplicaID: 2})
				if _, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(f), value); err != nil {
					t.Fatal(err)
				}
			}
			g := StartThreeNodeTestGate(t, 1, dir, kv)
			if !g.Activated(f) {
				t.Fatal("restarted member did not enable the decided feature")
			}
			committed, err := ReadLedger(dir)
			if err != nil || !slices.Contains(committed, f) {
				t.Fatalf("ledger committed = %v (%v), want %s", committed, err, f)
			}
		})
	}
}
