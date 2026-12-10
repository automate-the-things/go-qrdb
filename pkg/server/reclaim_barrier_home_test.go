// Copyright (c) 2025 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestReclaim_BarrierTenantDropIsReclaimedFromItsHomeAndVectorStore: row
// 1729 slice 5. A barrier tenant's dropped database is reclaimed from the
// store that holds it -- the tenant's real data home and its own vector
// store (TenantVectors) -- not from the system store or the node's vectors.
// The tenant's other database, in the same home and vector store, is left.
func TestReclaim_BarrierTenantDropIsReclaimedFromItsHomeAndVectorStore(t *testing.T) {
	homes, vectors := newTestHomes(t, homeTestRegistry(t, "acme"), t.TempDir(), 8)
	ctx := tenantCtx("acme")
	home := mustServices(t, homes, "acme")
	dropped, kept := tenant.ComposeNamespace("acme", "appdb"), tenant.ComposeNamespace("acme", "other")
	for _, ns := range []string{dropped, kept} {
		if err := home.KV.Put(ctx, ns+"k", []byte("v")); err != nil {
			t.Fatalf("seed %sk: %v", ns, err)
		}
		vec := vectors.Service("acme")
		if _, err := vec.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: ns + "emb", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
			t.Fatalf("CreateNamespace(%semb): %v", ns, err)
		}
		if _, err := vec.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: ns + "emb", ID: 1, Vector: []float32{1, 0}}); err != nil {
			t.Fatalf("UpsertVector(%semb): %v", ns, err)
		}
	}

	system := newMockKVService()
	reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: system})
	reclaim.SetStoreResolver(&storeResolver{
		homes:        homes,
		vectors:      vectors,
		tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationBarrier},
		systemTenant: tenantid.System,
	})
	// A database created before incarnations: its absent marker is live.
	if err := reclaim.FenceDatabaseKeyspace(ctx, "acme", "appdb", "", "claim-1"); err != nil {
		t.Fatalf("FenceDatabaseKeyspace: %v", err)
	}
	if err := reclaim.ReclaimDatabaseKeyspace(ctx, "acme", "appdb", "", "claim-1"); err != nil {
		t.Fatalf("ReclaimDatabaseKeyspace: %v", err)
	}

	if left, err := home.MVCC.ListAll(ctx, dropped); err != nil || len(left) != 0 {
		t.Fatalf("the dropped database's keys in the home = %v, %v; want none", left, err)
	}
	if left, err := home.MVCC.ListAll(ctx, kept); err != nil || len(left) != 1 {
		t.Fatalf("the other database's keys in the home = %v, %v; want its one key", left, err)
	}
	list, err := vectors.Service("acme").ListNamespaces(ctx, &service.ListNamespacesRequest{})
	if err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	var names []string
	for _, ns := range list.Namespaces {
		names = append(names, ns.Namespace)
	}
	if len(names) != 1 || names[0] != kept+"emb" {
		t.Fatalf("the tenant's vector namespaces = %v, want only %semb", names, kept)
	}
	for key := range system.store {
		if len(key) >= len(dropped) && key[:len(dropped)] == dropped {
			t.Fatalf("the reclaim wrote the dropped database's data into the system store: %s", key)
		}
	}
}
