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

package featuregate_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// realStores opens the system shard's store as each of three members sees
// it: one local engine in standalone, a Raft-replicated shard in raft.
var realStores = []struct {
	mode string
	open func(t *testing.T) [3]featuregate.ActivationKV
}{
	{"standalone", func(t *testing.T) [3]featuregate.ActivationKV {
		host := backend.NewLocalBackend(engine.NewKVEngine(memory.NewStorage()))
		kv := service.NewKVService(host, 0)
		return [3]featuregate.ActivationKV{kv, kv, kv}
	}},
	{"raft", func(t *testing.T) [3]featuregate.ActivationKV {
		if testing.Short() {
			t.Skip("starts a three-node Raft cluster")
		}
		raft := raftharness.NewCluster(t, 3)
		var kvs [3]featuregate.ActivationKV
		for i, host := range raft.Hosts {
			kvs[i] = service.NewKVService(raftbackend.New(host), shard.ShardKV)
		}
		return kvs
	}},
}

func forEachRealStore(t *testing.T, run func(t *testing.T, kvs [3]featuregate.ActivationKV)) {
	for _, s := range realStores {
		t.Run(s.mode, func(t *testing.T) { run(t, s.open(t)) })
	}
}

func ledgerHolds(t *testing.T, dir string, f feature.Feature) (prepared, committed bool) {
	t.Helper()
	p, err := featuregate.ReadPrepared(dir)
	if err != nil {
		t.Fatal(err)
	}
	c, err := featuregate.ReadLedger(dir)
	if err != nil {
		t.Fatal(err)
	}
	return slices.Contains(p, f), slices.Contains(c, f)
}

// Acceptance 1: an activation that never commits, because a member never
// prepared, leaves the members that did prepared, writes no decision, and
// the N binary's boot check passes on that ledger.
func TestRealStore_UncommittedActivationLeavesMembersPrepared(t *testing.T) {
	forEachRealStore(t, func(t *testing.T, kvs [3]featuregate.ActivationKV) {
		f := featuregate.GuardedWrites
		dirs := [2]string{t.TempDir(), t.TempDir()}
		for i, dir := range dirs { // member 3 never starts
			featuregate.StartThreeNodeTestGate(t, uint64(i+1), dir, kvs[i])
		}
		for i, dir := range dirs {
			if p, c := ledgerHolds(t, dir, f); !p || c {
				t.Fatalf("member %d: prepared=%v committed=%v, want prepared only", i+1, p, c)
			}
		}
		decisions, err := kvs[0].ListAll(context.Background(), featuregate.DecisionPrefix)
		if err != nil || len(decisions) != 0 {
			t.Fatalf("decisions = %v (%v), want none", decisions, err)
		}
		featuregate.AsBinaryWithout(t, f)
		for i, dir := range dirs {
			if err := featuregate.CheckLedger(dir); err != nil {
				t.Fatalf("member %d: N refused a prepared ledger: %v", i+1, err)
			}
		}
	})
}

// Acceptance 2: a committed activation moves every member to committed,
// and the N binary refuses with the typed error naming the feature.
func TestRealStore_CommittedActivationRefusesN(t *testing.T) {
	forEachRealStore(t, func(t *testing.T, kvs [3]featuregate.ActivationKV) {
		f := featuregate.GuardedWrites
		var dirs [3]string
		gates := make([]*featuregate.Gate, 3)
		for i := range dirs {
			dirs[i] = t.TempDir()
			gates[i] = featuregate.StartThreeNodeTestGate(t, uint64(i+1), dirs[i], kvs[i])
		}
		for i, g := range gates { // every member acknowledges the decision
			g.ActivateOnce(context.Background(), kvs[i])
		}
		for i, g := range gates { // the refresh after the round completed
			g.ActivateOnce(context.Background(), kvs[i])
			if !g.Activated(f) {
				t.Fatalf("member %d did not enable %s", i+1, f)
			}
			if p, c := ledgerHolds(t, dirs[i], f); p || !c {
				t.Fatalf("member %d: prepared=%v committed=%v, want committed", i+1, p, c)
			}
		}
		featuregate.AsBinaryWithout(t, f)
		for i, dir := range dirs {
			var unsupported *featuregate.UnsupportedFeatureError
			err := featuregate.CheckLedger(dir)
			if !errors.As(err, &unsupported) || unsupported.Feature != f {
				t.Fatalf("member %d: CheckLedger = %v, want *UnsupportedFeatureError naming %s", i+1, err, f)
			}
		}
	})
}

// Acceptance 3: two members decide one feature at once; exactly one
// compare-and-swap wins and the other reads the winner.
func TestRealStore_ConcurrentDecisionsOneWins(t *testing.T) {
	forEachRealStore(t, func(t *testing.T, kvs [3]featuregate.ActivationKV) {
		f := featuregate.GuardedWrites
		var (
			recs [2]featuregate.DecisionRecord
			wins [2]bool
			errs [2]error
			wg   sync.WaitGroup
		)
		for i := range recs {
			g := featuregate.NewThreeNodeTestGate(t, uint64(i+1), t.TempDir())
			wg.Add(1)
			go func() {
				defer wg.Done()
				recs[i], wins[i], errs[i] = g.DecideActivated(context.Background(), kvs[i], f)
			}()
		}
		wg.Wait()
		if errs[0] != nil || errs[1] != nil {
			t.Fatalf("decide: %v, %v", errs[0], errs[1])
		}
		if wins[0] == wins[1] {
			t.Fatalf("wins = %v, want exactly one", wins)
		}
		if !reflect.DeepEqual(recs[0], recs[1]) || recs[0].State != featuregate.DecisionActivated {
			t.Fatalf("members read %+v and %+v, want one activated decision", recs[0], recs[1])
		}
		winner := uint64(1)
		if wins[1] {
			winner = 2
		}
		if recs[0].ReplicaID != winner {
			t.Fatalf("decision names member %d, the winner is %d", recs[0].ReplicaID, winner)
		}
	})
}

// Acceptance 4: a member down while the cluster committed holds the
// feature prepared; on restart it reads the decision and commits.
func TestRealStore_RestartedMemberCommitsFromTheDecision(t *testing.T) {
	forEachRealStore(t, func(t *testing.T, kvs [3]featuregate.ActivationKV) {
		f := featuregate.GuardedWrites
		dir := t.TempDir()
		if err := featuregate.RecordPrepared(dir, f); err != nil {
			t.Fatal(err)
		}
		decider := featuregate.NewThreeNodeTestGate(t, 2, t.TempDir())
		if _, won, err := decider.DecideActivated(context.Background(), kvs[1], f); err != nil || !won {
			t.Fatalf("decide: won=%v err=%v", won, err)
		}
		g := featuregate.StartThreeNodeTestGate(t, 1, dir, kvs[0])
		if g.Activated(f) {
			t.Fatalf("restarted member enabled %s before every member committed", f)
		}
		if p, c := ledgerHolds(t, dir, f); p || !c {
			t.Fatalf("prepared=%v committed=%v, want committed", p, c)
		}
		for i := 1; i < 3; i++ { // the other members acknowledge the decision
			featuregate.StartThreeNodeTestGate(t, uint64(i+1), t.TempDir(), kvs[i])
		}
		g.ActivateOnce(context.Background(), kvs[0])
		if !g.Activated(f) {
			t.Fatalf("restarted member did not enable %s", f)
		}
		if p, c := ledgerHolds(t, dir, f); p || !c {
			t.Fatalf("prepared=%v committed=%v, want committed", p, c)
		}
	})
}

// #2123: a member down while the activation commits holds the feature
// prepared only. No member enables the feature until every committed
// member has acknowledged committed. Restarted on a release that carries
// the decision check (this one and later, simulated by AsBinaryWithout),
// it is refused from the decision. A release before the check reads only
// the activation key, which the open round never writes: it starts, and
// the round still waits for it, so no member enables the feature.
func TestRealStore_DownMemberRestartedOnNRefusesBeforeEnable(t *testing.T) {
	forEachRealStore(t, func(t *testing.T, kvs [3]featuregate.ActivationKV) {
		ctx := context.Background()
		f := featuregate.GuardedWrites
		gates := make([]*featuregate.Gate, 2)
		for i := range gates {
			gates[i] = featuregate.StartThreeNodeTestGate(t, uint64(i+1), t.TempDir(), kvs[i])
		}
		dir3 := t.TempDir() // member 3 prepared, then went down
		if err := featuregate.RecordPrepared(dir3, f); err != nil {
			t.Fatal(err)
		}
		if _, err := kvs[2].PutIfAbsent(ctx, featuregate.RecordedKey(f, 3), nil); err != nil {
			t.Fatal(err)
		}
		if _, _, err := gates[0].DecideActivated(ctx, kvs[0], f); err != nil {
			t.Fatalf("decide: %v", err)
		}
		for i, g := range gates {
			g.ActivateOnce(ctx, kvs[i])
		}
		for i, g := range gates {
			if g.Activated(f) {
				t.Fatalf("member %d enabled %s before member 3 committed", i+1, f)
			}
		}
		keys, err := kvs[0].ListAll(ctx, featuregate.ActivationPrefix)
		if err != nil || len(keys) != 0 {
			t.Fatalf("activation keys = %v (%v), want none", keys, err)
		}
		featuregate.AsBinaryWithout(t, f)
		// cmd/qrdbd checks the ledger before any shard opens, then the
		// cluster's activations.
		if err := featuregate.CheckLedger(dir3); err != nil {
			t.Fatalf("member 3: CheckLedger refused a prepared ledger: %v", err)
		}
		var unsupported *featuregate.UnsupportedFeatureError
		err = featuregate.CheckActivated(ctx, kvs[2])
		if !errors.As(err, &unsupported) || unsupported.Feature != f {
			t.Fatalf("member 3: CheckActivated = %v, want *UnsupportedFeatureError naming %s", err, f)
		}
		// A release before the decision check reads only the activation
		// keys: none is written while the round waits on member 3, so that
		// release starts, never acknowledges, and the feature stays off.
		if old, err := featuregate.ActivatedFeatures(ctx, kvs[2]); err != nil || len(old) != 0 {
			t.Fatalf("member 3 on the previous release: activations = %v (%v), want none", old, err)
		}
		for i, g := range gates {
			g.ActivateOnce(ctx, kvs[i])
			if g.Activated(f) {
				t.Fatalf("member %d enabled %s while member 3 runs the previous release", i+1, f)
			}
		}
	})
}
