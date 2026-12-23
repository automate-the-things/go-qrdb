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
	s, err := placement.NewStore(kv, placement.WithReplicaAdmission(placement.ReplicaAdmission{
		RecordKey: admissionTestKey,
		Admit: func(_ context.Context, tenantID, raftAddr string) error {
			*asked++
			if record := kv.raw(admissionTestKey(tenantID)); record != nil && string(record) != raftAddr {
				return &placementpolicy.NodeRefusedError{Tenant: tenantID, Node: raftAddr, Reason: placementpolicy.ReasonNotInSet}
			}
			return nil
		},
	}))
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
