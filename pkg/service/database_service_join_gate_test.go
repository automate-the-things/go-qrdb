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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestCreateForTenant_JoinGateRefusesMultiReplica verifies that with a
// join-attestation gate set a dedicated-raft create of more than one replica
// is refused before any placement is written or any key is distributed, so
// no reconciler finds a placement to found a group from, while a
// one-replica create still succeeds.
func TestCreateForTenant_JoinGateRefusesMultiReplica(t *testing.T) {
	t.Parallel()

	gate, err := cluster.NewJoinAttestationGate(cluster.JoinAttestationConfig{})
	if err != nil {
		t.Fatalf("NewJoinAttestationGate: %v", err)
	}
	dist := &captureDistributor{}
	lookup := &fakeTenantBarrierLookup{tb: newTestTenantBarrier(t, "rt")}
	raftInfo := &tenant.TenantInfo{ID: "rt", IsolationType: tenant.IsolationRaft}
	svc, store := newDistributorDatabaseService(t, raftInfo, dist, lookup, "node1:63001",
		healthyNodes("node1", "node2", "node3"))
	ds, ok := svc.(*DatabaseService)
	if !ok {
		t.Fatalf("service is %T, want *DatabaseService", svc)
	}
	WithDatabaseJoinAttestation(gate)(ds)

	ctx := tenant.WithTenantID(context.Background(), "rt")
	cfg := testDBConfig("payments")
	cfg.Replicas = 3
	_, err = svc.CreateForTenant(ctx, cfg)
	var jerr *cluster.JoinAttestationError
	if !errors.As(err, &jerr) || jerr.Reason != cluster.JoinAttestationMissing {
		t.Fatalf("3-replica create = %v, want *cluster.JoinAttestationError (missing)", err)
	}
	if len(dist.calls) != 0 {
		t.Errorf("DistributeTenantKey called %d times on a refused create, want 0", len(dist.calls))
	}
	placed, err := store.List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(placed) != 0 {
		t.Fatalf("refused create wrote %d placements, want 0", len(placed))
	}

	single := testDBConfig("ledger")
	single.Replicas = 1
	if _, err := svc.CreateForTenant(ctx, single); err != nil {
		t.Fatalf("1-replica create under the gate: %v", err)
	}
	if placed, err = store.List(context.Background()); err != nil || len(placed) != 1 {
		t.Fatalf("after the 1-replica create List = %d placements, %v; want 1", len(placed), err)
	}
}
