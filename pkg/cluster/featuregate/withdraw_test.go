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
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// withdrawGate starts member self of a three-node cluster on kv, reading
// its membership from members so a test can remove a member.
func withdrawGate(t *testing.T, self uint64, dir string, kv ActivationKV, members *fakeMembers) *Gate {
	t.Helper()
	g, _ := withdrawGateStore(t, self, dir, kv, members)
	return g
}

// withdrawGateStore is withdrawGate returning the lease store the gate
// reads the other members' advertisements from.
func withdrawGateStore(t *testing.T, self uint64, dir string, kv ActivationKV, members *fakeMembers) (*Gate, *leaseStore) {
	t.Helper()
	store := newLeaseStore()
	for id := uint64(1); id <= 3; id++ {
		if id != self {
			store.advertise(t, id, fmt.Sprintf("n%d:7000", id), SupportedNames()...)
		}
	}
	g, err := New(Config{Self: Self{ReplicaID: self, Address: fmt.Sprintf("n%d:7000", self)},
		SystemShardID: systemShard, Members: members, RefreshInterval: time.Hour, LedgerDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	if err := g.Start(context.Background(), kv, store); err != nil {
		t.Fatal(err)
	}
	return g, store
}

func decisionOf(t *testing.T, kv ActivationKV, f feature.Feature) DecisionRecord {
	t.Helper()
	rec, _, err := readDecision(context.Background(), kv, f)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func writeDecision(t *testing.T, kv ActivationKV, rec DecisionRecord) {
	t.Helper()
	if _, err := kv.PutIfAbsent(context.Background(), decisionKey(rec.Feature), encodeDecision(rec)); err != nil {
		t.Fatal(err)
	}
}

func preparedHolds(t *testing.T, dir string, f feature.Feature) bool {
	t.Helper()
	prepared, err := ReadPrepared(dir)
	if err != nil {
		t.Fatal(err)
	}
	return slices.Contains(prepared, f)
}

func TestWithdraw_NamesSelfAndIsIdempotent(t *testing.T) {
	f := GuardedWrites
	ctx := context.Background()
	kv, members := newMemKV(), threeNodes()
	dir1, dir2 := t.TempDir(), t.TempDir()
	g1 := withdrawGate(t, 1, dir1, kv, members)
	g2 := withdrawGate(t, 2, dir2, kv, members)
	if !preparedHolds(t, dir2, f) || !kv.has(recordedKey(f, 2)) {
		t.Fatal("a started member must be prepared and recorded")
	}

	if err := g2.Withdraw(ctx, f); err != nil {
		t.Fatal(err)
	}
	want := DecisionRecord{Feature: f, State: DecisionWithdrawn, ReplicaID: 2, WithdrawnBy: []uint64{2}}
	if rec := decisionOf(t, kv, f); !reflect.DeepEqual(rec, want) {
		t.Fatalf("decision = %+v, want %+v", rec, want)
	}
	if preparedHolds(t, dir2, f) || kv.has(recordedKey(f, 2)) {
		t.Fatal("withdraw must drop the member's prepared entry and recorded key")
	}

	for range 2 {
		if err := g1.Withdraw(ctx, f); err != nil {
			t.Fatal(err)
		}
	}
	want.WithdrawnBy = []uint64{2, 1}
	if rec := decisionOf(t, kv, f); !reflect.DeepEqual(rec, want) {
		t.Fatalf("decision = %+v, want %+v", rec, want)
	}
	if g1.Activated(f) || g2.Activated(f) {
		t.Fatal("withdrawn feature activated")
	}
}

func TestWithdraw_Refusals(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites

	unstarted, err := New(Config{Self: Self{ReplicaID: 1, Address: "n1:7000"}, SystemShardID: systemShard,
		Members: threeNodes(), RefreshInterval: time.Hour, LedgerDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	var storeErr *StoreError
	if err := unstarted.Withdraw(ctx, f); !errors.As(err, &storeErr) {
		t.Fatalf("unstarted gate: err = %v, want *StoreError", err)
	}

	kv := newMemKV()
	g := withdrawGate(t, 1, t.TempDir(), kv, threeNodes())
	var unknown *UnknownFeatureError
	if err := g.Withdraw(ctx, feature.Feature("no_such_feature")); !errors.As(err, &unknown) ||
		!strings.Contains(err.Error(), "no_such_feature") {
		t.Fatalf("unknown feature: err = %v, want *UnknownFeatureError", err)
	}

	putDecision(t, kv, f, DecisionActivated, 2)
	var activated *WithdrawActivatedError
	if err := g.Withdraw(ctx, f); !errors.As(err, &activated) || activated.Feature != f ||
		!strings.Contains(err.Error(), string(f)) {
		t.Fatalf("activated feature: err = %v, want *WithdrawActivatedError", err)
	}

	failing := newMemKV()
	gf := withdrawGate(t, 1, t.TempDir(), failing, threeNodes())
	failing.putErr = errors.New("store down")
	if err := gf.Withdraw(ctx, f); !errors.As(err, &storeErr) {
		t.Fatalf("failing store: err = %v, want *StoreError", err)
	}
	failing.putErr = nil
	writeDecision(t, failing, DecisionRecord{Feature: f, State: DecisionWithdrawn, ReplicaID: 2, WithdrawnBy: []uint64{2}})
	failing.putErr = errors.New("store down")
	if err := gf.Withdraw(ctx, f); !errors.As(err, &storeErr) {
		t.Fatalf("failing swap: err = %v, want *StoreError", err)
	}
}

func TestUnsupportedFeatureError_NamesWithdrawCommand(t *testing.T) {
	msg := (&UnsupportedFeatureError{Feature: GuardedWrites}).Error()
	if want := "qrdb cluster features withdraw " + string(GuardedWrites); !strings.Contains(msg, want) {
		t.Fatalf("error %q does not name %q", msg, want)
	}
}

func TestWithdraw_FromOpenKeepsEpoch(t *testing.T) {
	f := GuardedWrites
	kv := newMemKV()
	g := withdrawGate(t, 1, t.TempDir(), kv, threeNodes())
	writeDecision(t, kv, DecisionRecord{Feature: f, State: DecisionOpen, ReplicaID: 3, Epoch: 3})
	if err := g.Withdraw(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	want := DecisionRecord{Feature: f, State: DecisionWithdrawn, ReplicaID: 1, WithdrawnBy: []uint64{1}, Epoch: 3}
	if rec := decisionOf(t, kv, f); !reflect.DeepEqual(rec, want) {
		t.Fatalf("decision = %+v, want %+v", rec, want)
	}
}

func TestWithdraw_RestartClearsPrepared(t *testing.T) {
	f := GuardedWrites
	kv, dir := newMemKV(), t.TempDir()
	putDecision(t, kv, f, DecisionWithdrawn, 2)
	if err := RecordPrepared(dir, f); err != nil {
		t.Fatal(err)
	}
	markRecorded(t, kv, f, 1)
	g := withdrawGate(t, 1, dir, kv, threeNodes())
	if preparedHolds(t, dir, f) || kv.has(recordedKey(f, 1)) || g.Activated(f) {
		t.Fatal("a restarted member must drop a withdrawn feature's prepared entry and recorded key")
	}
	if rec := decisionOf(t, kv, f); rec.State != DecisionWithdrawn {
		t.Fatalf("decision = %+v, want withdrawn while its writer is a member", rec)
	}
}

func TestWithdraw_AutoClearAfterRemovalThenActivates(t *testing.T) {
	f := GuardedWrites
	ctx := context.Background()
	kv, members := newMemKV(), threeNodes()
	dir1 := t.TempDir()
	g1, store1 := withdrawGateStore(t, 1, dir1, kv, members)
	g2 := withdrawGate(t, 2, t.TempDir(), kv, members)
	if err := g2.Withdraw(ctx, f); err != nil {
		t.Fatal(err)
	}

	g1.activate(ctx, kv)
	if rec := decisionOf(t, kv, f); rec.State != DecisionWithdrawn {
		t.Fatalf("decision = %+v, want withdrawn while member 2 remains", rec)
	}
	if preparedHolds(t, dir1, f) {
		t.Fatal("member 1 kept a withdrawn feature prepared")
	}

	members.set(systemShard, 4, map[uint64]string{1: "n1:7000", 3: "n3:7000"})
	g1.activate(ctx, kv)
	if rec := decisionOf(t, kv, f); rec.State != DecisionOpen || rec.Epoch != 1 {
		t.Fatalf("decision = %+v, want open at epoch 1 once every withdrawer is removed", rec)
	}

	markRecorded(t, kv, f, 3)
	store1.expire(2) // the removed member is shut down
	g1.activate(ctx, kv)
	if rec := decisionOf(t, kv, f); rec.State != DecisionActivated || rec.Epoch != 1 || rec.ReplicaID != 1 {
		t.Fatalf("decision = %+v, want member 1's activation at epoch 1", rec)
	}

	if !g1.Activated(f) {
		t.Fatalf("member 1 did not enable %s after deciding it", f)
	}

	store1.advertise(t, 2, "n2:7000", SupportedNames()...) // member 2 restarts to rejoin
	_, err := g1.AdmitReplicaAt(systemShard, "n2:7000")
	var untold *UntoldCandidateError
	if !errors.As(err, &untold) || untold.Feature != f {
		t.Fatalf("rejoin of removed member 2: err = %v, want *UntoldCandidateError for %s", err, f)
	}
}

func TestWithdraw_NoAutoClearWhileOneWithdrawerRemains(t *testing.T) {
	f := GuardedWrites
	ctx := context.Background()
	kv, members := newMemKV(), threeNodes()
	g1 := withdrawGate(t, 1, t.TempDir(), kv, members)
	writeDecision(t, kv, DecisionRecord{Feature: f, State: DecisionWithdrawn, ReplicaID: 2, WithdrawnBy: []uint64{2, 3}})
	members.set(systemShard, 4, map[uint64]string{1: "n1:7000", 3: "n3:7000"})
	g1.activate(ctx, kv)
	if rec := decisionOf(t, kv, f); rec.State != DecisionWithdrawn {
		t.Fatalf("decision = %+v, want withdrawn while member 3 remains", rec)
	}
	members.set(systemShard, 5, map[uint64]string{1: "n1:7000"})
	members.setWitnesses(systemShard, map[uint64]string{2: "n2:7000"})
	g1.activate(ctx, kv)
	if rec := decisionOf(t, kv, f); rec.State != DecisionWithdrawn {
		t.Fatalf("decision = %+v, want withdrawn while withdrawer 2 is a witness", rec)
	}
}

func TestClearPrepared(t *testing.T) {
	dir := t.TempDir()
	if err := ClearPrepared(dir, GuardedWrites); err != nil {
		t.Fatalf("clear on an empty ledger: %v", err)
	}
	if err := RecordPrepared(dir, GuardedWrites); err != nil {
		t.Fatal(err)
	}
	if err := ClearPrepared(dir, GuardedWrites); err != nil || preparedHolds(t, dir, GuardedWrites) {
		t.Fatalf("clear: err=%v, prepared still held=%v", err, preparedHolds(t, dir, GuardedWrites))
	}
}
