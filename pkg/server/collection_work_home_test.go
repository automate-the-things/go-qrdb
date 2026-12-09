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
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// localHomesResolver resolves a tenant to its standalone home store, the
// store tenant.LocalHomes keeps under the tenant's own barrier.
type localHomesResolver struct{ homes *tenant.LocalHomes }

func (r localHomesResolver) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	return r.homes.HomeStore(ctx, tenantID)
}

// listingBarrierTenants knows one barrier tenant and lists it, so the
// sweeper finds the tenant whose home it must sweep.
type listingBarrierTenants struct {
	isolationTenantServicer
	id string
}

func (s *listingBarrierTenants) ListTenants(_ context.Context) ([]tenant.TenantInfo, error) {
	return []tenant.TenantInfo{{ID: s.id, Name: s.id, IsolationType: tenant.IsolationBarrier}}, nil
}

// barrierTenantHome registers and initializes a barrier tenant on a real
// pooled barrier registry and returns its real standalone home store.
func barrierTenantHome(t *testing.T, id string) (tenant.StoreResolver, kvstore.KVStore) {
	t.Helper()
	ctx := context.Background()
	reg := newVolumePooledRegistryWith(t, seal.NewNoneStrategy())
	if _, err := reg.RegisterBarrierTenant(ctx, id, false); err != nil {
		t.Fatalf("RegisterBarrierTenant(%s): %v", id, err)
	}
	if err := reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant(%s): %v", id, err)
	}
	homes, err := tenant.NewLocalHomes(reg)
	if err != nil {
		t.Fatalf("NewLocalHomes: %v", err)
	}
	home, err := homes.HomeStore(ctx, id)
	if err != nil {
		t.Fatalf("HomeStore(%s): %v", id, err)
	}
	return localHomesResolver{homes: homes}, home
}

func homeCollectionWork(t *testing.T, home kvstore.KVStore) []string {
	t.Helper()
	var keys []string
	err := home.Scan(context.Background(), service.CollectionWorkPrefix, func(key string, _ []byte) error {
		keys = append(keys, key)
		return nil
	})
	if err != nil {
		t.Fatalf("scan the home's collection work: %v", err)
	}
	return keys
}

// TestCollectionWorkJournal_BarrierTenantJournalsInItsHome_Standalone pins
// row 1729 slice 3 in standalone mode: a barrier tenant's collection work
// journal is written to the tenant's home store, under its own barrier, and
// the system shard holds no journal key of the tenant; a drop interrupted
// after DROPPING is found in the home by the sweeper, finished, and its
// entry settled in the home.
func TestCollectionWorkJournal_BarrierTenantJournalsInItsHome_Standalone(t *testing.T) {
	ctx := context.Background()
	const tenantID = "tenant-a"
	homes, home := barrierTenantHome(t, tenantID)
	tenants := &listingBarrierTenants{isolationTenantServicer: isolationTenantServicer{isolation: tenant.IsolationBarrier}, id: tenantID}

	kv, svcs := sharedCollectionStore()
	dbReg := NewDatabaseServiceRegistry("system")
	dbReg.Register("system", svcs)
	reg := NewRESTServiceRegistry(dbReg, nil, "system",
		WithDatabaseCatalog(staticCatalog{}),
		WithTenantServicer(tenants),
		withCollectionWorkHomes(homes))
	coll, err := reg.CollectionService(tenantID, "appdb")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coll.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "appdb", Name: "events"}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "appdb", Collection: "events", Document: map[string]interface{}{"k": "v"}}); err != nil {
		t.Fatal(err)
	}

	// Residue scan of the system shard: no journal key of the tenant.
	for key := range kv.store {
		if strings.Contains(key, service.CollectionWorkPrefix) {
			t.Fatalf("the barrier tenant's collection work is in the system shard: %s", key)
		}
	}
	if got := homeCollectionWork(t, home); len(got) != 1 || !strings.Contains(got[0], tenantID+"/appdb/events") {
		t.Fatalf("home collection work = %v, want the one entry of %s/appdb/events", got, tenantID)
	}

	markCollectionDropping(t, kv)
	node := New(testConfig(t, false, false), kv, &mockAdminService{},
		WithDatabaseServiceRegistry(dbReg),
		WithTenantService(tenants),
		WithCollectionWorkHomes(homes),
		WithCollectionSweepLeader(func() bool { return true }))
	sweeper := &collectionSweeper{
		registry:   node.buildServiceRegistry(),
		targets:    node.collectionSweepTargets,
		staleAfter: time.Minute,
		logger:     slog.Default(),
	}
	if got := sweeper.sweepOnce(ctx); got != 1 {
		t.Fatalf("sweepOnce finished %d collections, want 1", got)
	}
	for key := range kv.store {
		if strings.Contains(key, "__sys:collections/") || strings.Contains(key, "__col:") {
			t.Fatalf("the interrupted drop was not finished: %s survives", key)
		}
	}
	if got := homeCollectionWork(t, home); len(got) != 0 {
		t.Fatalf("the finished collection's work entry survives in the home: %v", got)
	}
}

// TestCollectionWorkJournal_BarrierTenantWithoutHomesFailsClosed pins that
// a barrier tenant's collection create is refused when no home resolver is
// wired, rather than journaled in the shared store.
func TestCollectionWorkJournal_BarrierTenantWithoutHomesFailsClosed(t *testing.T) {
	ctx := context.Background()
	kv, svcs := sharedCollectionStore()
	dbReg := NewDatabaseServiceRegistry("system")
	dbReg.Register("system", svcs)
	reg := NewRESTServiceRegistry(dbReg, nil, "system",
		WithDatabaseCatalog(staticCatalog{}),
		WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationBarrier}))
	coll, err := reg.CollectionService("tenant-a", "appdb")
	if err != nil {
		t.Fatal(err)
	}
	_, err = coll.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "appdb", Name: "events"})
	if !errors.Is(err, ErrCollectionWorkHomesNotWired) {
		t.Fatalf("CreateCollection without homes = %v, want ErrCollectionWorkHomesNotWired", err)
	}
	for key := range kv.store {
		if strings.Contains(key, service.CollectionWorkPrefix) {
			t.Fatalf("collection work journaled in the shared store: %s", key)
		}
	}
}
