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
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// recordGate is node 1 of threeNodes with its ledger in dir, every node
// advertising every supported feature.
func recordGate(t *testing.T, dir string) (*Gate, *memKV) {
	t.Helper()
	store, kv := newLeaseStore(), newMemKV()
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	g, err := New(Config{Self: Self{ReplicaID: 1, Address: "n1:7000"}, SystemShardID: systemShard,
		Members: threeNodes(), RefreshInterval: time.Hour, LedgerDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	if err := g.Start(context.Background(), kv, store); err != nil {
		t.Fatal(err)
	}
	return g, kv
}

// Record before activate (Codex round 20 P0): the cluster activates a
// feature only once every system-shard member has recorded it in its own
// ledger. A member that crashes after the activation, before its gate
// observes it, has already recorded the feature, so CheckLedger refuses
// the older binary before its replica replays an entry that needs it.
func TestActivate_EveryMemberRecordsBeforeTheClusterActivates(t *testing.T) {
	f := GuardedWrites
	dir := t.TempDir()
	g, kv := recordGate(t, dir)
	ctx := context.Background()

	g.activate(ctx, kv)
	if kv.has(ActivationPrefix + string(f)) {
		t.Fatalf("%s activated cluster-wide before nodes 2 and 3 recorded it in their ledgers", f)
	}
	if g.Activated(f) {
		t.Fatalf("%s enabled before the cluster activated it", f)
	}
	prepared, err := ReadPrepared(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(prepared, f) {
		t.Fatalf("node 1 ledger prepares %v, lacks %s once every member supports it", prepared, f)
	}
	if committed, err := ReadLedger(dir); err != nil || slices.Contains(committed, f) {
		t.Fatalf("node 1 ledger commits %v (err %v) before the cluster decided %s", committed, err, f)
	}
	if err := CheckLedger(dir); err != nil {
		t.Fatalf("a prepared entry refuses a binary: %v", err)
	}
	if !kv.has(recordedKey(f, 1)) {
		t.Fatalf("node 1 did not announce that its ledger records %s", f)
	}

	markRecorded(t, kv, f, 2)
	g.activate(ctx, kv)
	if kv.has(ActivationPrefix + string(f)) {
		t.Fatalf("%s activated cluster-wide before node 3 recorded it", f)
	}

	markRecorded(t, kv, f, 3)
	g.activate(ctx, kv)
	if kv.has(ActivationPrefix+string(f)) || g.Activated(f) {
		t.Fatalf("%s activated before nodes 2 and 3 acknowledged the decision", f)
	}
	if !kv.has(committedKey(f, 1)) {
		t.Fatalf("node 1 did not acknowledge the decision of %s", f)
	}
	markCommitted(t, kv, f, 2) // the peers' gates read the decision
	markCommitted(t, kv, f, 3)
	g.activate(ctx, kv)
	if !kv.has(ActivationPrefix + string(f)) {
		t.Fatalf("%s not activated once every member recorded it", f)
	}
	if !g.Activated(f) {
		t.Fatalf("%s not enabled after the activation", f)
	}
	if committed, err := ReadLedger(dir); err != nil || !slices.Contains(committed, f) {
		t.Fatalf("node 1 ledger commits %v (err %v) after the activation, lacks %s", committed, err, f)
	}
}

// TestActivate_WaitsForAnEnrolledCandidateToBeTold proves an activation is
// held while a node that enrolled (advertised) but is not yet a committed
// member was neither told of the feature nor recorded it: member add would
// refuse that candidate if the feature activated in between.
func TestActivate_WaitsForAnEnrolledCandidateToBeTold(t *testing.T) {
	for _, tc := range []struct {
		name string
		mark func(t *testing.T, kv *memKV, f feature.Feature)
	}{
		{name: "told at enrolment", mark: func(t *testing.T, kv *memKV, f feature.Feature) { markTold(t, kv, 5, f) }},
		{name: "recorded since", mark: func(t *testing.T, kv *memKV, f feature.Feature) { markRecorded(t, kv, f, 5) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := GuardedWrites
			store, kv := newLeaseStore(), newMemKV()
			store.advertise(t, 2, "n2:7000", SupportedNames()...)
			store.advertise(t, 3, "n3:7000", SupportedNames()...)
			store.advertise(t, 5, "n5:7000", SupportedNames()...)
			g, err := New(Config{Self: Self{ReplicaID: 1, Address: "n1:7000"}, SystemShardID: systemShard,
				Members: threeNodes(), RefreshInterval: time.Hour, LedgerDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = g.Close() })
			ctx := context.Background()
			if err := g.Start(ctx, kv, store); err != nil {
				t.Fatal(err)
			}

			markRecorded(t, kv, f, 2)
			markRecorded(t, kv, f, 3)
			g.activate(ctx, kv)
			if kv.has(ActivationPrefix + string(f)) {
				t.Fatalf("%s activated while enrolled candidate 5 was neither told of it nor recorded it", f)
			}

			tc.mark(t, kv, f)
			g.activate(ctx, kv)        // decides, and node 1 acknowledges
			markCommitted(t, kv, f, 2) // the peers' gates read the decision
			markCommitted(t, kv, f, 3)
			g.activate(ctx, kv)
			if !kv.has(ActivationPrefix + string(f)) {
				t.Fatalf("%s not activated once candidate 5 %s", f, tc.name)
			}
		})
	}
}

// A member whose ledger cannot be written announces nothing, so the cluster
// never activates the feature: no node can hold entries that need it.
func TestActivate_UnwritableLedgerBlocksTheClusterActivation(t *testing.T) {
	dir := readOnlyDir(t)
	f := GuardedWrites
	g, kv := recordGate(t, dir)
	markRecorded(t, kv, f, 2)
	markRecorded(t, kv, f, 3)
	g.activate(context.Background(), kv)
	if kv.has(recordedKey(f, 1)) {
		t.Fatal("node 1 announced a ledger record it could not write")
	}
	if kv.has(ActivationPrefix + string(f)) {
		t.Fatalf("%s activated cluster-wide though node 1 could not record it", f)
	}
	if g.Activated(f) {
		t.Fatalf("%s enabled though the ledger could not record it", f)
	}
}

// A record-store failure leaves the feature unannounced and inactive.
func TestActivate_RecordStoreFailureActivatesNothing(t *testing.T) {
	f := GuardedWrites
	g, kv := recordGate(t, t.TempDir())
	kv.mu.Lock()
	kv.data[recordedKey(f, 2)] = nil
	kv.data[recordedKey(f, 3)] = nil
	kv.putErr = errors.New("store down")
	kv.mu.Unlock()
	g.activate(context.Background(), kv)
	kv.mu.Lock()
	kv.putErr = nil
	kv.mu.Unlock()
	if kv.has(ActivationPrefix+string(f)) || g.Activated(f) {
		t.Fatalf("%s activated though node 1's record announcement failed", f)
	}
}

func markRecorded(t *testing.T, kv *memKV, f feature.Feature, id uint64) {
	t.Helper()
	if _, err := kv.PutIfAbsent(context.Background(), recordedKey(f, id), nil); err != nil {
		t.Fatal(err)
	}
}

// markCommitted writes member id's acknowledgement that its ledger holds f
// as committed, as its gate does once it reads the activated decision.
func markCommitted(t *testing.T, kv ActivationKV, f feature.Feature, id uint64) {
	t.Helper()
	if _, err := kv.PutIfAbsent(context.Background(), committedKey(f, id), nil); err != nil {
		t.Fatal(err)
	}
}

// peersRecordedKV is a store in which nodes 2, 3 and 4 (threeNodes' peers
// and a test witness) have announced a ledger record of every supported
// feature, as their own gates would once every member supports it, and
// acknowledged it committed, as their gates would once they read the
// activated decision: a test of one gate with advertised peers activates
// on the peers' records and completes the committed round on its own
// acknowledgement.
func peersRecordedKV(t *testing.T) *memKV {
	t.Helper()
	kv := newMemKV()
	for _, f := range supported {
		for _, id := range []uint64{2, 3, 4} {
			markRecorded(t, kv, f, id)
			markCommitted(t, kv, f, id)
		}
	}
	return kv
}

// markTold writes what a signing member records when its enrolment reply
// tells the joiner id of the activated features fs (every supported
// feature when fs is empty).
func markTold(t *testing.T, kv ActivationKV, id uint64, fs ...feature.Feature) {
	t.Helper()
	if len(fs) == 0 {
		fs = supported
	}
	for _, f := range fs {
		if _, err := kv.PutIfAbsent(context.Background(), toldKey(f, id), nil); err != nil {
			t.Fatal(err)
		}
	}
}

// withSystemMemberN4 adds node 4 ("n4:7000") to m's system shard as a
// committed replica, so a data-shard admission test can name a member that
// advertises nothing (an unannounced non-member is refused outright).
func withSystemMemberN4(m *fakeMembers) *fakeMembers {
	m.set(systemShard, 4, map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000", 4: "n4:7000"})
	return m
}
