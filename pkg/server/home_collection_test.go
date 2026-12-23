// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// homeTenant is the barrier-isolated tenant of the home fixtures.
const homeTenant = "hg"

// errHomeSealed is what fakeLocalHomes refuses an open with.
var errHomeSealed = errors.New("home sealed")

// fakeLocalHomes is a localHomeSource over one tenant's home engines. It
// counts the operations that hold the home open.
type fakeLocalHomes struct {
	svcs *DatabaseServices

	mu     sync.Mutex
	held   int
	opens  int
	sealed bool
}

// OpenHomeServices implements localHomeSource.
func (h *fakeLocalHomes) OpenHomeServices(_ context.Context, tenantID string) (*DatabaseServices, func(), error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if tenantID != homeTenant {
		return nil, nil, seal.ErrTenantNotFound
	}
	if h.sealed {
		return nil, nil, errHomeSealed
	}
	h.held++
	h.opens++
	return h.svcs, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.held--
	}, nil
}

// OpenHomes implements localHomeSource.
func (h *fakeLocalHomes) OpenHomes() []string { return []string{homeTenant} }

// barrierTenants reports every tenant barrier isolated, and lists homeTenant.
type barrierTenants struct {
	isolationTenantServicer
}

// ListTenants implements tenant.TenantServicer.
func (b *barrierTenants) ListTenants(ctx context.Context) ([]tenant.TenantInfo, error) {
	info, err := b.GetTenant(ctx, homeTenant)
	if err != nil {
		return nil, err
	}
	return []tenant.TenantInfo{*info}, nil
}

// homeNode is a node with a barrier tenant "hg" that owns the shared-store
// database "orders", and the tenant's home beside the system store.
type homeNode struct {
	srv    *Server
	mgr    *database.Manager
	system *memory.MemoryStorage // every key of the system store
	raw    *DatabaseServices     // the system store's engines
	home   *DatabaseServices     // the home's engines
	local  *fakeLocalHomes       // nil on Raft
}

// newHomeNode returns the standalone or the Raft homeNode.
func newHomeNode(t *testing.T, raft bool) *homeNode {
	t.Helper()
	ctx := context.Background()
	n := &homeNode{system: memory.NewStorage()}
	eng, err := engine.NewMVCCEngine(n.system)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	n.raw = rawServices(host)

	var opts []ServerOption
	reg := newVolumePooledRegistry(t)
	root, _ := registerVolumeTenant(t, reg, homeTenant)
	if raft {
		raftHost, mux := newSharedTestHostAt(t, t.TempDir(), newTestSystemBarrier(t))
		src := newFakeRaftInfoSource()
		src.add(homeTenant, database.TenantHomeName, 2410, root)
		src.setDedicated(homeTenant, database.TenantHomeName)
		f := NewRaftBackendFactory(raftHost, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
			volTestLogger(), WithMultiplexLogDB(mux))
		t.Cleanup(func() { _ = f.CloseAll() })
		if n.home, err = f.Services(ctx, homeTenant, database.TenantHomeName); err != nil {
			t.Fatalf("home group: %v", err)
		}
		opts = append(opts, WithRaftBackendFactory(f))
	} else {
		n.home = rawServices(newGatedHost(t))
		n.local = &fakeLocalHomes{svcs: n.home}
		homecoord.SetHomeServices(reg, n.local)
	}

	reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: n.raw.KV, Index: n.raw.Index})
	n.mgr = databasetest.NewManager(nil, t.TempDir())
	n.mgr.SetKeyspaceReclaimer(reclaim)
	dbReg := NewDatabaseServiceRegistry(tenant.DefaultDatabase)
	dbReg.Register(tenant.DefaultDatabase, n.raw)
	n.srv = New(testConfig(t, false, false), n.raw.KV, &mockAdminService{}, append(opts,
		WithBarrierRegistry(reg),
		WithTenantService(&barrierTenants{isolationTenantServicer{isolation: tenant.IsolationBarrier}}),
		WithDatabaseManager(n.mgr),
		WithKeyspaceReclaimService(reclaim),
		WithDatabaseServiceRegistry(dbReg),
		WithCollectionSweepLeader(func() bool { return true }))...)
	if _, err := n.mgr.Create(database.DatabaseConfig{
		TenantID: homeTenant, Name: "orders", Backend: database.BackendMemory,
	}); err != nil {
		t.Fatalf("Create(orders): %v", err)
	}
	return n
}

// onBothHomes runs fn on a standalone and on a Raft homeNode.
func onBothHomes(t *testing.T, fn func(t *testing.T, n *homeNode)) {
	t.Helper()
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) {
			n := newHomeNode(t, raft)
			fn(t, n)
			if n.local != nil && (n.local.held != 0 || n.local.opens == 0) {
				t.Fatalf("%d of %d home opens were not released", n.local.held, n.local.opens)
			}
		})
	}
}

// collections returns the tenant's collection service for db, resolved as a
// transport resolves it.
func (n *homeNode) collections(t *testing.T, db string) service.CollectionServicer {
	t.Helper()
	svc, err := n.srv.buildServiceRegistry().CollectionService(homeTenant, db)
	if err != nil {
		t.Fatalf("CollectionService(%q): %v", db, err)
	}
	return svc
}

// fill creates the collection events, indexed on kind, in db and inserts one
// document whose ID the collection's sequence allots.
func (n *homeNode) fill(t *testing.T, db string) uint64 {
	t.Helper()
	ctx := context.Background()
	coll := n.collections(t, db)
	if _, err := coll.CreateCollection(ctx, &service.CreateCollectionRequest{
		Database: db, Name: "events", IDStrategy: service.IDStrategyIncrement,
		Indexes: []service.IndexDefinition{{FieldName: "kind"}},
	}); err != nil {
		t.Fatalf("CreateCollection(%q): %v", db, err)
	}
	doc, err := coll.InsertDocument(ctx, &service.InsertDocumentRequest{
		Database: db, Collection: "events", Document: map[string]any{"kind": "login"},
	})
	if err != nil {
		t.Fatalf("InsertDocument(%q): %v", db, err)
	}
	return doc.ID
}

// assertSystemStoreClean fails if the system store holds an index catalog
// entry, a journal entry or a collection key of the tenant.
func (n *homeNode) assertSystemStoreClean(t *testing.T) {
	t.Helper()
	keys, err := n.system.List(nil)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) == 0 {
		t.Fatal("the scan of the system store saw no key at all")
	}
	for _, k := range keys {
		key := string(k)
		for _, bad := range []string{index.CatalogPrefix, collectionWorkPrefix, "__col:", "__sys:collections/", "events"} {
			if strings.Contains(key, bad) {
				t.Errorf("the system store holds %q (%q)", key, bad)
			}
		}
	}
}

// homeKeys returns the home's keys containing part. A listing of the whole
// store leaves the reserved keys out, so the work journal is read by its own
// prefix, as the sweeper reads it.
func (n *homeNode) homeKeys(t *testing.T, part string) []string {
	t.Helper()
	keys, err := n.home.KV.ListAll(context.Background(), "")
	if err != nil {
		t.Fatalf("home ListAll: %v", err)
	}
	work, err := n.home.KV.Scan(context.Background(), collectionWorkPrefix)
	if err != nil {
		t.Fatalf("home Scan: %v", err)
	}
	for key := range work {
		keys = append(keys, key)
	}
	var out []string
	for _, key := range keys {
		if strings.Contains(key, part) {
			out = append(out, key)
		}
	}
	return out
}

// homeIndexes returns the names in the home's index catalog.
func (n *homeNode) homeIndexes(t *testing.T) []string {
	t.Helper()
	names, err := n.home.Index.(*service.IndexService).ListIndexes(context.Background())
	if err != nil {
		t.Fatalf("home ListIndexes: %v", err)
	}
	return names
}

// TestIndexCatalog_LivesInTenantHome_StandaloneAndRaft: a barrier tenant's
// collection, its index catalog entry and its documents are written to the
// tenant's home; a scan of the system store finds none of them.
func TestIndexCatalog_LivesInTenantHome_StandaloneAndRaft(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		for _, db := range []string{tenant.DefaultDatabase, "orders"} {
			id := n.fill(t, db)
			ns := tenant.ComposeNamespace(homeTenant, db)
			found := false
			for _, name := range n.homeIndexes(t) {
				found = found || strings.HasPrefix(name, ns)
			}
			if !found {
				t.Errorf("the home's index catalog %v has no index under %q", n.homeIndexes(t), ns)
			}
			// A second registry is a second transport: it reads the same home.
			got, err := n.collections(t, db).GetDocument(ctx, &service.GetDocumentRequest{
				Database: db, Collection: "events", ID: id,
			})
			if err != nil || got.Document["kind"] != "login" {
				t.Errorf("GetDocument(%q) = %v, %v; want the inserted document", db, got, err)
			}
		}
		n.assertSystemStoreClean(t)
	})
}

// TestCollectionSweeper_ReclaimsFromHome_StandaloneAndRaft: a drop that
// crashed after marking its collection leaves its journal entry in the
// tenant's home, and the sweeper finds it there, finishes the drop and
// settles the entry.
func TestCollectionSweeper_ReclaimsFromHome_StandaloneAndRaft(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		n.fill(t, "orders")
		if len(n.homeKeys(t, collectionWorkPrefix)) == 0 {
			t.Fatal("the create left no work journal entry in the home")
		}
		n.markDropping(t)
		n.assertSystemStoreClean(t)

		sweeper := &collectionSweeper{
			registry:   n.srv.buildServiceRegistry(),
			targets:    n.srv.collectionSweepTargets,
			staleAfter: time.Minute,
			logger:     slog.New(slog.DiscardHandler),
		}
		if got := sweeper.sweepOnce(ctx); got != 1 {
			t.Fatalf("sweepOnce finished %d collections, want 1", got)
		}
		for _, part := range []string{"events", collectionWorkPrefix} {
			if keys := n.homeKeys(t, part); len(keys) != 0 {
				t.Errorf("the finished drop left %v in the home", keys)
			}
		}
		if names := n.homeIndexes(t); len(names) != 0 {
			t.Errorf("the finished drop left the indexes %v", names)
		}
	})
}

// markDropping rewrites the home's collection records into the state a drop
// that crashed after its first write leaves behind, entered an hour ago.
func (n *homeNode) markDropping(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	keys := n.homeKeys(t, "__sys:collections/")
	if len(keys) == 0 {
		t.Fatal("no collection record in the home")
	}
	for _, key := range keys {
		raw, err := n.home.KV.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get(%s): %v", key, err)
		}
		var info service.CollectionInfo
		if err := json.Unmarshal(raw, &info); err != nil {
			t.Fatalf("decode %s: %v", key, err)
		}
		info.State = service.CollectionStateDropping
		info.StateSince = time.Now().Add(-time.Hour)
		data, err := json.Marshal(&info)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.home.KV.Put(ctx, key, data); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}
}

// TestDropDatabase_ReclaimsHomeCollections: dropping a barrier tenant's
// database removes its collections from the home and keeps every other record
// there, the tenant's identity records and its other databases included. A
// write that resolved the database before the drop is refused by the home.
func TestDropDatabase_ReclaimsHomeCollections(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		n.fill(t, "orders")
		n.fill(t, tenant.DefaultDatabase)
		identity := homeTenant + "/orders/identity-record"
		if err := n.home.KV.Put(ctx, identity, []byte("r")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		late := n.collections(t, "orders")

		if err := n.mgr.DropForTenant(tenant.WithTenantID(ctx, homeTenant), "orders"); err != nil {
			t.Fatalf("Drop: %v", err)
		}
		ns := tenant.ComposeNamespace(homeTenant, "orders")
		for _, key := range n.homeKeys(t, "events") {
			if strings.HasPrefix(key, ns) {
				t.Errorf("the drop left %q in the home", key)
			}
		}
		for _, name := range n.homeIndexes(t) {
			if strings.HasPrefix(name, ns) {
				t.Errorf("the drop left the index %q", name)
			}
		}
		if got, err := n.home.KV.Get(ctx, identity); err != nil || string(got) != "r" {
			t.Errorf("identity record = %q, %v; want it kept", got, err)
		}
		info, err := n.collections(t, tenant.DefaultDatabase).GetCollectionInfo(ctx, tenant.DefaultDatabase, "events")
		if err != nil || info.DocumentCount != 1 {
			t.Errorf("the default database's collection = %+v, %v; want it kept", info, err)
		}
		if _, err := late.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "orders", Name: "late"}); err == nil {
			t.Error("a create resolved before the drop was stored after it")
		}
	})
}

// TestHomeCollection_SealedHomeRefuses: while the home cannot be opened, a
// collection call returns that error and nothing falls back to the system
// store.
func TestHomeCollection_SealedHomeRefuses(t *testing.T) {
	n := newHomeNode(t, false)
	coll := n.collections(t, "orders")
	n.local.sealed = true
	ctx := context.Background()
	if _, err := coll.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "orders", Name: "events"}); !errors.Is(err, errHomeSealed) {
		t.Fatalf("CreateCollection = %v, want errHomeSealed", err)
	}
	if _, err := coll.ListCollections(ctx, &service.ListCollectionsRequest{Database: "orders"}); !errors.Is(err, errHomeSealed) {
		t.Fatalf("ListCollections = %v, want errHomeSealed", err)
	}
	if _, err := n.mgr.Create(database.DatabaseConfig{TenantID: homeTenant, Name: "late", Backend: database.BackendMemory}); err == nil {
		t.Fatal("a database was created with no marker in its sealed home")
	}
	n.assertSystemStoreClean(t)
}
