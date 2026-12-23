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

package server

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
)

// TestReconcileOnce_RefusedNodeStartsNothingAndRegistersNoShell: a node the
// tenant's placement policy refuses starts no replica and registers no tenant
// shell, so it fetches no barrier. A replica that already runs here, or that
// this host holds a durable record of, is not stopped by losing admission.
func TestReconcileOnce_RefusedNodeStartsNothingAndRegistersNoShell(t *testing.T) {
	ctx := context.Background()
	p := placement1("acme", "orders", 1001)
	kv := newMemKV()
	plain, err := placement.NewStore(kv)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := plain.Put(ctx, p); err != nil {
		t.Fatalf("store.Put: %v", err)
	}
	admitted := false
	store, err := placement.NewStore(kv, placement.WithReplicaAdmission(placement.ReplicaAdmission{
		RecordKey: func(tenantID string) string { return placementpolicy.Prefix + tenantID },
		Admit: func(_ context.Context, tenantID, raftAddr string) error {
			if admitted {
				return nil
			}
			return &placementpolicy.NodeRefusedError{Tenant: tenantID, Node: raftAddr, Reason: placementpolicy.ReasonNotInSet}
		},
	}))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	reconcile := func(factory ShardLifecycle, barriers BarrierReadiness) int {
		shells := &countingShellRegistrar{}
		r := NewTenantShardReconciler(store, factory, "local:1", nil, WithBarrierReadiness(barriers))
		r.SetShellRegistrar(shells)
		r.ReconcileOnce(ctx)
		return shells.count()
	}
	ready := newFakeBarrierReadiness()
	ready.markReady("acme")

	fresh := newFakeShardLifecycle()
	if shells := reconcile(fresh, newFakeBarrierReadiness()); shells != 0 || fresh.attachCount() != 0 {
		t.Fatalf("refused node with no barrier registered %d shells and attached %d shards, want none", shells, fresh.attachCount())
	}
	if shells := reconcile(fresh, ready); shells != 0 || fresh.attachCount() != 0 {
		t.Fatalf("refused node with a barrier registered %d shells and attached %d shards, want none", shells, fresh.attachCount())
	}

	held := &recordingShardLifecycle{fakeShardLifecycle: newFakeShardLifecycle(), records: map[[2]uint64]bool{{1001, 1}: true}}
	reconcile(held, ready)
	if held.attachCount() != 1 {
		t.Fatalf("a replica this host holds a record of attached %d times on restart, want 1", held.attachCount())
	}
	reconcile(held, ready)
	if !held.isStarted("acme", "orders") {
		t.Fatal("a running replica was stopped when its node lost admission")
	}

	admitted = true
	if shells := reconcile(fresh, newFakeBarrierReadiness()); shells != 1 {
		t.Fatalf("admitted node with no barrier registered %d shells, want 1", shells)
	}
	reconcile(fresh, ready)
	if fresh.attachCount() != 1 {
		t.Fatalf("admitted node attached %d times, want 1", fresh.attachCount())
	}
}
