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

//go:build !integration

package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// awaitFeatureActive waits until every node judges feature active
// cluster-wide.
func awaitFeatureActive(t *testing.T, nodes []*Node, feature feature.Feature) {
	t.Helper()
	deadline := time.Now().Add(clusterFormationBudget)
	poll := time.NewTicker(clusterPollInterval)
	defer poll.Stop()
	for i, n := range nodes {
		if n.featureGate == nil {
			t.Fatalf("node %d gates no features", i)
		}
		for !n.featureGate.Enabled(0, feature) {
			if time.Now().After(deadline) {
				t.Fatalf("node %d: %s not active within %s", i, feature, clusterFormationBudget)
			}
			<-poll.C
		}
	}
}

// Every member an sdk/go/node composer builds acknowledges an undo another
// member ran, while it serves: the undo runs on the leader, nothing restarts
// and no reconcile is requested, so the id is released only when both
// followers' undone-tenant watches have acknowledged it.
func TestClusteredNode_FollowersAcknowledgeAnUndoWhileServing(t *testing.T) {
	// An auth-disabled node serves no tenant but the system tenant under a
	// strict cluster floor, and a FIPS-140 build sets that floor at boot
	// (tenant.StrictIsolationAuthDisabledError): this test of tenant data on
	// an auth-disabled node runs as a non-FIPS build would.
	withoutFIPSFloor(t)
	ca, replicas := newFormationReplicas(t, 3)
	nodes, err := bootFormationCluster(t, ca, replicas, func(self uint64) string {
		return peerIdentitySpecs(t, self, replicas)
	})
	if err != nil {
		t.Fatalf("NewClusteredNode: %v", err)
	}
	awaitFeatureActive(t, nodes, featuregate.TenantUndo)

	leaderID := awaitAgreedLeader(t, nodes)
	var leader *Node
	for i, r := range replicas {
		if r.id == leaderID {
			leader = nodes[i]
		}
	}
	if leader == nil {
		t.Fatalf("leader %d is not a booted replica", leaderID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), clusterFormationBudget)
	defer cancel()
	tenants := leader.Services().Tenant
	if _, err := tenants.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	undoer, ok := tenants.(tenant.CreateUndoer)
	if !ok {
		t.Fatalf("tenant service %T cannot undo a create", tenants)
	}
	if err := undoer.UndoCreateTenant(ctx, "acme"); err != nil {
		t.Fatalf("UndoCreateTenant: %v", err)
	}

	// Shorter than ctx, so a missing acknowledgement reports the pending
	// nodes rather than a create cut off by the deadline.
	deadline := time.Now().Add(clusterFormationBudget / 2)
	poll := time.NewTicker(clusterPollInterval)
	defer poll.Stop()
	for {
		_, err := tenants.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin())
		if err == nil {
			return
		}
		var pending *tenant.TenantUndoPendingError
		if !errors.As(err, &pending) {
			t.Fatalf("re-create of the undone id: %v, want success once every member acknowledged", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("id still awaits %v; the followers' watches never acknowledged", pending.Pending)
		}
		<-poll.C
	}
}
