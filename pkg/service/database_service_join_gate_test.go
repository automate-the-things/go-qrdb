// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
	cfg := testRaftDBConfig("payments")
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

	single := testRaftDBConfig("ledger")
	single.Replicas = 1
	if _, err := svc.CreateForTenant(ctx, single); err != nil {
		t.Fatalf("1-replica create under the gate: %v", err)
	}
	if placed, err = store.List(context.Background()); err != nil || len(placed) != 1 {
		t.Fatalf("after the 1-replica create List = %d placements, %v; want 1", len(placed), err)
	}
}
