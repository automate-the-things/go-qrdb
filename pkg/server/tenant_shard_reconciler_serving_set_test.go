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
)

// TestTenantShardReconciler_ServingSetRefuses proves the reconciler refuses
// a placement naming this node for a tenant whose serving set refuses it: no
// barrier shell is registered and no shard attached, on the pass and on the
// watch event; once the filter admits the node, the shard starts.
func TestTenantShardReconciler_ServingSetRefuses(t *testing.T) {
	factory := newFakeShardLifecycle()
	barriers := newFakeBarrierReadiness()
	p := placement1("acme", "orders", 1001)
	r, _ := newTestReconciler(t, factory, barriers, p)
	shells := &countingShellRegistrar{}
	r.SetShellRegistrar(shells)
	var asked []string
	r.SetServingSetFilter(func(tenantID string, shardID uint64, raftAddr string) error {
		asked = append(asked, raftAddr)
		return &placement.NodeRefusedError{TenantID: tenantID, NodeID: raftAddr, Reason: placement.NodeRefusalNotInSet}
	})

	r.ReconcileOnce(context.Background())
	r.handleEvent(context.Background(), placement.Event{Type: placement.EventPut, TenantID: "acme", Database: "orders", Placement: p})
	if factory.attachCount() != 0 || shells.count() != 0 {
		t.Fatalf("refused node: attaches = %d, shells = %d, want 0 and 0", factory.attachCount(), shells.count())
	}
	if len(asked) != 2 || asked[0] != "local:1" {
		t.Fatalf("filter asked about %v, want this node local:1 twice", asked)
	}

	r.SetServingSetFilter(nil)
	barriers.markReady("acme")
	r.ReconcileOnce(context.Background())
	if factory.attachCount() != 1 || !factory.isStarted("acme", "orders") {
		t.Fatalf("filter cleared: attaches = %d, started = %v", factory.attachCount(), factory.isStarted("acme", "orders"))
	}
}
