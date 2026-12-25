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

//go:build qrdb_vector

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// The tests in this file store vectors through the HNSW-backed vector
// service, which a build without qrdb_vector does not have.

// isolatingTenants reports id with the given isolation, as a seal-enabled tenant service records it.
type isolatingTenants struct {
	tenant.TenantServicer
	id        string
	isolation tenant.IsolationType
}

func (s isolatingTenants) GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error) {
	info, err := s.TenantServicer.GetTenant(ctx, tenantID)
	if err != nil || tenantID != s.id {
		return info, err
	}
	cp := *info
	cp.IsolationType = s.isolation
	return &cp, nil
}

// isolatedVectorNode returns a node whose StoreResolver keeps acme in a home of the given isolation and beta prefix-scoped.
func isolatedVectorNode(t *testing.T, isolation tenant.IsolationType) (*Node, *seal.BarrierRegistry, *vector.MemoryVectorStorage) {
	t.Helper()
	ctx := context.Background()
	reg := newHomeRegistry(t)
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("acme-passphrase"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	tb, err := reg.RegisterTenant(ctx, "acme", seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
	if err != nil {
		t.Fatalf("RegisterTenant: %v", err)
	}
	if err := tb.Barrier().Initialize(ctx, seal.MustCredentials(ctx, []byte("acme-passphrase"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	shared := kvstore.NewMemoryKVStore()
	tenants, err := tenant.NewKVTenantService(shared, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	for _, id := range []string{"acme", "beta"} {
		if _, err := tenants.CreateTenant(ctx, id, id, tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
	}
	resolver, err := tenant.NewStoreResolver(shared, reg, isolatingTenants{TenantServicer: tenants, id: "acme", isolation: isolation})
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	nodeWide := vector.NewMemoryVectorStorage()
	vec, err := service.NewVectorService(nodeWide, quietLogger(t))
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	return &Node{StoreResolver: resolver, Vector: vec, Database: &provisioningDatabase{}, homeBackend: database.BackendMemory}, reg, nodeWide
}

// requireVectorsInHome checks acme's vectors land in home's vector keyspace and beta's in nodeWide.
func requireVectorsInHome(t *testing.T, n *Node, home kvstore.KVStore, nodeWide *vector.MemoryVectorStorage) {
	t.Helper()
	for _, id := range []string{"acme", "beta"} {
		ctx := tenant.WithTenantID(context.Background(), id)
		if _, err := n.Vector.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
			t.Fatalf("CreateNamespace(%s): %v", id, err)
		}
		if _, err := n.Vector.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{1, 0}}); err != nil {
			t.Fatalf("UpsertVector(%s): %v", id, err)
		}
		got, err := n.Vector.GetVector(ctx, &service.GetVectorRequest{Namespace: "docs", ID: 1})
		if err != nil || !got.Found {
			t.Fatalf("GetVector(%s) = %+v, %v; want found", id, got, err)
		}
	}
	keys, err := home.List(context.Background(), "__vector/")
	if err != nil {
		t.Fatalf("List(home): %v", err)
	}
	if len(keys) == 0 {
		t.Fatal("acme's home store holds no vector key")
	}
	spaces, err := nodeWide.ListNamespaces(context.Background())
	if err != nil {
		t.Fatalf("ListNamespaces(node-wide): %v", err)
	}
	if len(spaces) != 1 || !strings.HasPrefix(spaces[0].Name, "beta") {
		t.Fatalf("node-wide namespaces = %+v, want beta's only", spaces)
	}
}

func TestAttachLocalTenantHomes_VectorsInTenantBarrier(t *testing.T) {
	n, reg, nodeWide := isolatedVectorNode(t, tenant.IsolationBarrier)
	if !AttachLocalTenantHomes(n, reg, nil) {
		t.Fatal("AttachLocalTenantHomes = false, want true")
	}
	if err := attachVectorTenantHomes(n); err != nil {
		t.Fatalf("attachVectorTenantHomes: %v", err)
	}
	home, err := n.StoreResolver.Resolve(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Resolve(acme): %v", err)
	}
	requireVectorsInHome(t, n, home, nodeWide)

	if err := reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant(acme): %v", err)
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err = n.Vector.GetVector(ctx, &service.GetVectorRequest{Namespace: "docs", ID: 1})
	if !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("GetVector on a sealed home = %v, want ErrTenantSealed", err)
	}
}

func TestAttachTenantHomes_VectorsInHomeGroup(t *testing.T) {
	n, _, nodeWide := isolatedVectorNode(t, tenant.IsolationRaft)
	group := newMapKVServicer()
	if !AttachTenantHomes(n, &fakeHomeServices{svcs: &server.DatabaseServices{KV: group, Transaction: group}}) {
		t.Fatal("AttachTenantHomes = false, want true")
	}
	if err := attachVectorTenantHomes(n); err != nil {
		t.Fatalf("attachVectorTenantHomes: %v", err)
	}
	home, err := n.StoreResolver.Resolve(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Resolve(acme): %v", err)
	}
	requireVectorsInHome(t, n, home, nodeWide)
	if keys := group.keysWithPrefix("__vector/"); len(keys) == 0 {
		t.Fatal("the home group's store holds no vector key")
	}
}
