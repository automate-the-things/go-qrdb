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

package placement_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
)

func admissionTestKey(tenantID string) string { return placementpolicy.Prefix + tenantID }

// newAdmittingStore returns a store over kv whose admission decides by the
// tenant's record in kv: no record admits every node, and a record admits the
// one node it names. asked counts the decisions.
func newAdmittingStore(t *testing.T, kv *fenceGuardedKV, asked *int) *placement.Store {
	t.Helper()
	return newAdmittingStoreOver(t, kv, kv, asked)
}

// newAdmittingStoreOver is newAdmittingStore over a kv that wraps records, the
// data the admission decides by.
func newAdmittingStoreOver(t *testing.T, kv placement.KV, records *fenceGuardedKV, asked *int, opts ...placement.StoreOption) *placement.Store {
	t.Helper()
	s, err := placement.NewStore(kv, append(opts, placement.WithReplicaAdmission(placement.ReplicaAdmission{
		RecordKey: admissionTestKey,
		Admit: func(_ context.Context, tenantID, raftAddr string) error {
			*asked++
			if record := records.raw(admissionTestKey(tenantID)); record != nil && string(record) != raftAddr {
				return &placementpolicy.NodeRefusedError{Tenant: tenantID, Node: raftAddr, Reason: placementpolicy.ReasonNotInSet}
			}
			return nil
		},
	}))...)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return s
}

func requireAdmissionRefusal(t *testing.T, err error, raftAddr string) {
	t.Helper()
	var refused *placementpolicy.NodeRefusedError
	if !errors.As(err, &refused) || refused.Tenant != "t1" || refused.Node != raftAddr {
		t.Fatalf("error = %v, want the *placementpolicy.NodeRefusedError of %s", err, raftAddr)
	}
}

// TestReplicaAddFence_PolicyChangedSinceReadRefused: a policy recorded after
// the added node was admitted and before the placement is written is decided
// by before anything is written, on every write that adds a replica.
func TestReplicaAddFence_PolicyChangedSinceReadRefused(t *testing.T) {
	cur := fencePlacement("n1")
	next := withReplica(cur, "n2", placement.ReplicaStateObserver)
	created := fencePlacement("n2")
	created.Database = "db2"
	for _, tc := range []struct {
		name   string
		target *placement.Placement
		write  func(s *placement.Store) error
	}{
		{"compare and swap", cur, func(s *placement.Store) error {
			swapped, err := s.CompareAndSwapPlacement(context.Background(), cur, next)
			if swapped {
				t.Error("swapped = true for a refused node")
			}
			return err
		}},
		{"put", cur, func(s *placement.Store) error { return s.Put(context.Background(), next) }},
		{"claim", created, func(s *placement.Store) error {
			claimed, _, err := s.ClaimPlacement(context.Background(), created)
			if claimed {
				t.Error("claimed = true for a refused node")
			}
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := newFenceGuardedKV()
			seedPlacement(t, kv, cur)
			before := placementRaw(kv, tc.target)
			kv.beforeBatch = func(data map[string][]byte) { data[admissionTestKey("t1")] = []byte("n1:1") }
			asked := 0

			requireAdmissionRefusal(t, tc.write(newAdmittingStore(t, kv, &asked)), "n2:1")
			if !bytes.Equal(placementRaw(kv, tc.target), before) {
				t.Fatal("the placement changed under a refused replica add")
			}
			if asked != 2 || kv.batches != 1 {
				t.Fatalf("admission asked %d times over %d batches, want it asked again after the one refused batch", asked, kv.batches)
			}
		})
	}
}

// TestReplicaAdmission_ChangedPolicyThatStillAdmitsIsWritten: a policy that
// changed and still admits the node does not fail the write, and one that
// changes under every attempt is a conflict, not an endless loop.
func TestReplicaAdmission_ChangedPolicyThatStillAdmitsIsWritten(t *testing.T) {
	ctx := context.Background()
	cur := fencePlacement("n1")
	next := withReplica(cur, "n2", placement.ReplicaStateObserver)

	kv := newFenceGuardedKV()
	seedPlacement(t, kv, cur)
	kv.beforeBatch = func(data map[string][]byte) { data[admissionTestKey("t1")] = []byte("n2:1") }
	asked := 0
	swapped, err := newAdmittingStore(t, kv, &asked).CompareAndSwapPlacement(ctx, cur, next)
	if err != nil || !swapped {
		t.Fatalf("CompareAndSwapPlacement = (%v, %v), want the admitted node written", swapped, err)
	}

	kv = newFenceGuardedKV()
	seedPlacement(t, kv, cur)
	kv.beforeBatch = func(data map[string][]byte) {
		if data[admissionTestKey("t1")] == nil {
			data[admissionTestKey("t1")] = []byte("n2:1")
			return
		}
		delete(data, admissionTestKey("t1"))
	}
	swapped, err = newAdmittingStore(t, kv, &asked).CompareAndSwapPlacement(ctx, cur, next)
	var conflict *placement.ConflictError
	if swapped || !errors.As(err, &conflict) {
		t.Fatalf("CompareAndSwapPlacement = (%v, %v), want a *placement.ConflictError", swapped, err)
	}
}

// TestReplicaAdmission_AsksOnlyForAddedReplicas: a write that adds no replica
// is not asked for the ones the tenant already has, so a replica that lost
// its admission can still be demoted and removed.
func TestReplicaAdmission_AsksOnlyForAddedReplicas(t *testing.T) {
	ctx := context.Background()
	kv := newFenceGuardedKV()
	cur := fencePlacement("n1", "n2")
	seedPlacement(t, kv, cur)
	kv.set(admissionTestKey("t1"), []byte("n1:1"))
	asked := 0
	s := newAdmittingStore(t, kv, &asked)

	if swapped, err := s.CompareAndSwapPlacement(ctx, cur, fencePlacement("n1")); err != nil || !swapped {
		t.Fatalf("CompareAndSwapPlacement = (%v, %v), want the refused replica removed", swapped, err)
	}
	if asked != 0 {
		t.Fatalf("admission asked %d times for a write that adds no replica", asked)
	}
	if has, err := s.HasAdmissionRecord(ctx, "t1"); err != nil || !has {
		t.Fatalf("HasAdmissionRecord(t1) = (%v, %v), want true", has, err)
	}
	if has, err := s.HasAdmissionRecord(ctx, "t2"); err != nil || has {
		t.Fatalf("HasAdmissionRecord(t2) = (%v, %v), want false", has, err)
	}
}

// recordReadFailsKV fails the failAt-th read of the tenant's admission record.
type recordReadFailsKV struct {
	*fenceGuardedKV
	failAt int
	reads  int
}

func (k *recordReadFailsKV) Get(ctx context.Context, key string) ([]byte, error) {
	if key == admissionTestKey("t1") {
		k.reads++
		if k.reads == k.failAt {
			return nil, errInjectedKV
		}
	}
	return k.fenceGuardedKV.Get(ctx, key)
}

// TestReplicaAdmission_UnreadableRecordFailsTheWrite: a record that cannot be
// read, before the admission is asked or after the batch was refused, fails the
// write as a store error, and nothing is written.
func TestReplicaAdmission_UnreadableRecordFailsTheWrite(t *testing.T) {
	ctx := context.Background()
	cur := fencePlacement("n1")
	next := withReplica(cur, "n2", placement.ReplicaStateObserver)
	for _, tc := range []struct {
		name          string
		failAt, asked int
	}{
		{"before the admission is asked", 1, 0},
		{"after the batch was refused", 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := newFenceGuardedKV()
			seedPlacement(t, inner, cur)
			before := placementRaw(inner, cur)
			inner.beforeBatch = func(data map[string][]byte) { data[admissionTestKey("t1")] = []byte("n2:1") }
			asked := 0
			s := newAdmittingStoreOver(t, &recordReadFailsKV{fenceGuardedKV: inner, failAt: tc.failAt}, inner, &asked)

			swapped, err := s.CompareAndSwapPlacement(ctx, cur, next)
			requireStoreErr(t, err, errInjectedKV)
			if swapped || !bytes.Equal(placementRaw(inner, cur), before) {
				t.Fatalf("swapped = %v, want nothing written", swapped)
			}
			if asked != tc.asked {
				t.Fatalf("admission asked %d times, want %d", asked, tc.asked)
			}
		})
	}

	inner := newFenceGuardedKV()
	asked := 0
	s := newAdmittingStoreOver(t, &recordReadFailsKV{fenceGuardedKV: inner, failAt: 1}, inner, &asked)
	has, err := s.HasAdmissionRecord(ctx, "t1")
	requireStoreErr(t, err, errInjectedKV)
	if has {
		t.Fatal("HasAdmissionRecord = true for a record that could not be read")
	}
}

// TestReplicaAdmission_ChangedPlacementDeclines: a batch refused because the
// placement changed, under an unchanged policy, declines like a plain
// compare-and-swap and leaves the other writer's placement.
func TestReplicaAdmission_ChangedPlacementDeclines(t *testing.T) {
	kv := newFenceGuardedKV()
	cur := fencePlacement("n1")
	seedPlacement(t, kv, fencePlacement("n1", "n3"))
	before := placementRaw(kv, cur)
	asked := 0

	swapped, err := newAdmittingStore(t, kv, &asked).CompareAndSwapPlacement(context.Background(), cur, withReplica(cur, "n2", placement.ReplicaStateObserver))
	if err != nil || swapped {
		t.Fatalf("CompareAndSwapPlacement = (%v, %v), want (false, nil)", swapped, err)
	}
	if asked != 1 || kv.batches != 1 || !bytes.Equal(placementRaw(kv, cur), before) {
		t.Fatalf("asked %d times over %d batches, want one refused batch and the stored placement kept", asked, kv.batches)
	}
}

// TestReplicaAdmission_PutWritesAnAdmittedReplica: a Put adding an admitted
// replica is stored by the guarded batch, never by a plain write.
func TestReplicaAdmission_PutWritesAnAdmittedReplica(t *testing.T) {
	ctx := context.Background()
	kv := newFenceGuardedKV()
	cur := fencePlacement("n1")
	seedPlacement(t, kv, cur)
	kv.set(admissionTestKey("t1"), []byte("n2:1"))
	asked := 0
	s := newAdmittingStore(t, kv, &asked)

	if err := s.Put(ctx, withReplica(cur, "n2", placement.ReplicaStateObserver)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := s.Get(ctx, "t1", "db1")
	if err != nil || len(got.Replicas) != 2 || got.Replicas[1].NodeID != "n2" {
		t.Fatalf("Get = (%+v, %v), want the replica on n2 stored", got, err)
	}
	if asked != 1 || kv.batches != 1 || kv.plainPuts != 0 {
		t.Fatalf("asked=%d batches=%d plainPuts=%d, want one guarded batch", asked, kv.batches, kv.plainPuts)
	}
}

// TestReplicaAdmission_WithoutGuardedCapabilityFailsClosed: a KV that cannot
// guard the record refuses a replica add instead of writing it unguarded.
func TestReplicaAdmission_WithoutGuardedCapabilityFailsClosed(t *testing.T) {
	kv := newFenceGuardedKV()
	asked := 0
	p := fencePlacement("n1")
	err := newAdmittingStoreOver(t, plainOnlyKV{inner: kv}, kv, &asked).Put(context.Background(), p)
	var unsupported *placement.AtomicWriteUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("Put = %v, want *placement.AtomicWriteUnsupportedError", err)
	}
	if placementRaw(kv, p) != nil {
		t.Fatal("the placement was written without its guard")
	}
}

// TestReplicaAdmission_ComposesWithTheFence: an admitted node is still refused
// while the tenant's fence key is present.
func TestReplicaAdmission_ComposesWithTheFence(t *testing.T) {
	kv := newFenceGuardedKV()
	kv.set(fenceTestKey("t1"), []byte("journal"))
	asked := 0
	p := fencePlacement("n1")
	s := newAdmittingStoreOver(t, kv, kv, &asked, placement.WithReplicaAddFence(fenceTestKey, func(tenantID string, fence []byte) error {
		return &fenceTestRefusalError{TenantID: tenantID, Fence: string(fence)}
	}))
	requireFenceRefusal(t, s.Put(context.Background(), p))
	if asked != 1 || placementRaw(kv, p) != nil {
		t.Fatalf("asked %d times, want the admitted node refused by the fence and nothing written", asked)
	}
}

// TestReplicaAdmission_AbsentOrIncompleteAdmitsEveryNode: a nil store, a store
// with no admission and one whose admission lacks a function admit every node,
// have no record, answer no join and write without a guard.
func TestReplicaAdmission_AbsentOrIncompleteAdmitsEveryNode(t *testing.T) {
	ctx := context.Background()
	refuse := func(context.Context, string, string) error { return errors.New("refused") }
	for name, opts := range map[string][]placement.StoreOption{
		"no admission":  nil,
		"no record key": {placement.WithReplicaAdmission(placement.ReplicaAdmission{Admit: refuse, AnswersJoins: true})},
		"no admit":      {placement.WithReplicaAdmission(placement.ReplicaAdmission{RecordKey: admissionTestKey, AnswersJoins: true})},
	} {
		t.Run(name, func(t *testing.T) {
			kv := newFenceGuardedKV()
			kv.set(admissionTestKey("t1"), []byte("n9:1"))
			s, err := placement.NewStore(kv, opts...)
			if err != nil {
				t.Fatalf("NewStore: %v", err)
			}
			requireAdmitsEveryNode(t, s)
			if err := s.Put(ctx, fencePlacement("n1")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if kv.batches != 0 || kv.plainPuts != 1 {
				t.Fatalf("batches=%d plainPuts=%d, want one plain write", kv.batches, kv.plainPuts)
			}
		})
	}
	t.Run("nil store", func(t *testing.T) { requireAdmitsEveryNode(t, nil) })
}

func requireAdmitsEveryNode(t *testing.T, s *placement.Store) {
	t.Helper()
	if err := s.AdmitReplica(context.Background(), "t1", "n1:1"); err != nil {
		t.Errorf("AdmitReplica = %v, want nil", err)
	}
	if has, err := s.HasAdmissionRecord(context.Background(), "t1"); err != nil || has {
		t.Errorf("HasAdmissionRecord = (%v, %v), want (false, nil)", has, err)
	}
	if s.AdmissionAnswersJoins() {
		t.Error("AdmissionAnswersJoins = true without an admission")
	}
}

// TestAdmitReplica_AnswersTheRefusalUnwrapped: AdmitReplica answers what the
// admission answers, the refusal unwrapped.
func TestAdmitReplica_AnswersTheRefusalUnwrapped(t *testing.T) {
	ctx := context.Background()
	kv := newFenceGuardedKV()
	kv.set(admissionTestKey("t1"), []byte("n1:1"))
	asked := 0
	s := newAdmittingStore(t, kv, &asked)

	if err := s.AdmitReplica(ctx, "t1", "n1:1"); err != nil {
		t.Fatalf("AdmitReplica(n1) = %v, want nil", err)
	}
	err := s.AdmitReplica(ctx, "t1", "n2:1")
	requireAdmissionRefusal(t, err, "n2:1")
	var wrapped *placement.StoreError
	if errors.As(err, &wrapped) {
		t.Fatalf("AdmitReplica(n2) = %v, want the refusal unwrapped", err)
	}
}

// TestAdmissionAnswersJoins_ReportsTheConfiguredAnswer: a store answers for a
// join attestation only when its admission says that it does.
func TestAdmissionAnswersJoins_ReportsTheConfiguredAnswer(t *testing.T) {
	for _, want := range []bool{true, false} {
		s, err := placement.NewStore(newFenceGuardedKV(), placement.WithReplicaAdmission(placement.ReplicaAdmission{
			RecordKey:    admissionTestKey,
			Admit:        func(context.Context, string, string) error { return nil },
			AnswersJoins: want,
		}))
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		if got := s.AdmissionAnswersJoins(); got != want {
			t.Errorf("AdmissionAnswersJoins = %v, want %v", got, want)
		}
	}
}

type fixedTopology []placement.NodeLoad

func (f fixedTopology) Nodes() []placement.NodeLoad { return f }

// TestClusterSize_CountsOnlyAdmittedNodes: a node any admission refuses is not
// counted, so a replication factor is clamped to the nodes that may be used.
func TestClusterSize_CountsOnlyAdmittedNodes(t *testing.T) {
	s, err := placement.NewScheduler(fixedTopology{
		{NodeID: "n1", RaftAddr: "n1:1", Healthy: true},
		{NodeID: "n2", RaftAddr: "n2:1", Healthy: true},
		{NodeID: "n3", RaftAddr: "n3:1"},
	})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	refusing := func(refused string) func(string) error {
		return func(raftAddr string) error {
			if raftAddr == refused {
				return &placementpolicy.NodeRefusedError{Tenant: "t1", Node: raftAddr, Reason: placementpolicy.ReasonNotInSet}
			}
			return nil
		}
	}
	if got := s.ClusterSize(refusing("n2:1")); got != 2 {
		t.Errorf("ClusterSize refusing n2 = %d, want 2", got)
	}
	if got := s.ClusterSize(refusing("n2:1"), refusing("n3:1")); got != 1 {
		t.Errorf("ClusterSize refusing n2 and n3 = %d, want 1", got)
	}
}
