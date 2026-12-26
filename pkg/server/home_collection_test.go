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
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// homeTenant is the barrier-isolated tenant of the home fixtures.
const homeTenant = "hg"

// errHomeSealed is what fakeLocalHomes refuses an open with.
var errHomeSealed = errors.New("home sealed")

// fakeLocalHomes is a localHomeSource over one tenant's home engines. It
// counts the operations that hold the home open.
type fakeLocalHomes struct {
	svcs *DatabaseServices
	each *DatabaseServices // HomeServices' engines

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

// HomeServices implements localHomeSource.
func (h *fakeLocalHomes) HomeServices(tenantID string) (*DatabaseServices, error) {
	if tenantID != homeTenant {
		return nil, seal.ErrTenantNotFound
	}
	return h.each, nil
}

// SweepServices implements localHomeSource.
func (h *fakeLocalHomes) SweepServices(string) *DatabaseServices { return h.each }

// openedHost opens the home for each call that reaches the store.
type openedHost struct {
	service.Host
	homes *fakeLocalHomes
}

func (o *openedHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	_, release, err := o.homes.OpenHomeServices(ctx, homeTenant)
	if err != nil {
		return sm.Result{}, err
	}
	defer release()
	return o.Host.SyncPropose(ctx, shardID, cmd)
}

func (o *openedHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
	return o.SyncPropose(ctx, shardID, cmd)
}

func (o *openedHost) SyncRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	_, release, err := o.homes.OpenHomeServices(ctx, homeTenant)
	if err != nil {
		return nil, err
	}
	defer release()
	return o.Host.SyncRead(ctx, shardID, query)
}

// PeekHomeServices implements localHomeSource: it is not counted in opens.
func (h *fakeLocalHomes) PeekHomeServices(ctx context.Context, tenantID string) (*DatabaseServices, func(), error) {
	svcs, release, err := h.OpenHomeServices(ctx, tenantID)
	if err == nil {
		h.mu.Lock()
		h.opens--
		h.mu.Unlock()
	}
	return svcs, release, err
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

// newHomeNodeHost returns a host over store that serves every engine a
// database is served from, time series included.
func newHomeNodeHost(t *testing.T, store *memory.MemoryStorage) *backend.LocalBackend {
	t.Helper()
	ts, err := timeseries.New(store)
	if err != nil {
		t.Fatalf("timeseries.New: %v", err)
	}
	eng, err := engine.NewMVCCEngine(store, engine.WithMVCCTimeSeries(ts))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	return host
}

// newHomeNode returns the standalone or the Raft homeNode.
func newHomeNode(t *testing.T, raft bool) *homeNode {
	t.Helper()
	ctx := context.Background()
	n := &homeNode{system: memory.NewStorage()}
	n.raw = rawServices(newHomeNodeHost(t, n.system))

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
		home, err := f.Services(ctx, homeTenant, database.TenantHomeName)
		if err != nil {
			t.Fatalf("home group: %v", err)
		}
		n.home = home
		opts = append(opts, WithRaftBackendFactory(f))
	} else {
		homeHost := newHomeNodeHost(t, memory.NewStorage())
		n.home = rawServices(homeHost)
		n.local = &fakeLocalHomes{svcs: n.home}
		n.local.each = rawServices(&openedHost{Host: homeHost, homes: n.local})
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
// prefix, as the sweeper reads it, and the metric names by the time-series
// engine that owns them.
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
	if timeSeriesCompiled {
		metrics, err := n.home.TimeSeries.ListMetricsWithConsistency(context.Background(), "", 0,
			consistency.ReadOptions{Consistency: consistency.Strong})
		if err != nil {
			t.Fatalf("home ListMetrics: %v", err)
		}
		keys = append(keys, metrics...)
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
		identity := homeTenant + "/__sys:users/identity-record"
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

// TestCollectionSweeper_IdleHomeIsNotUsed: a pass over a standalone home with
// no work only peeks at it, so the home still closes when idle; a home with
// work is used until the work is settled.
func TestCollectionSweeper_IdleHomeIsNotUsed(t *testing.T) {
	ctx := context.Background()
	n := newHomeNode(t, false)
	n.fill(t, "orders")
	sweeper := &collectionSweeper{
		registry:   n.srv.buildServiceRegistry(),
		targets:    n.srv.collectionSweepTargets,
		staleAfter: time.Minute,
		logger:     slog.New(slog.DiscardHandler),
	}
	before := n.local.opens
	sweeper.sweepOnce(ctx)
	if n.local.opens == before {
		t.Error("the sweep of a home with work did not use it")
	}
	if keys := n.homeKeys(t, collectionWorkPrefix); len(keys) != 0 {
		t.Fatalf("the sweep left the settled work %v", keys)
	}
	before = n.local.opens
	sweeper.sweepOnce(ctx)
	if n.local.opens != before {
		t.Errorf("a pass over a home with no work used it %d times", n.local.opens-before)
	}
	if n.local.held != 0 {
		t.Errorf("the passes left %d holds on the home", n.local.held)
	}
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

// refusingHome is a homeOpener whose home cannot be opened.
func refusingHome(context.Context) (*DatabaseServices, func(), error) {
	return nil, nil, errHomeSealed
}

// countedHome returns an opener of svcs and the count of its open holds.
func countedHome(svcs *DatabaseServices) (homeOpener, *int) {
	held := new(int)
	return func(context.Context) (*DatabaseServices, func(), error) {
		*held++
		return svcs, func() { *held-- }, nil
	}, held
}

// collectionCalls is every operation of a home collection service, by name.
func collectionCalls(c *homeCollection) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"CreateCollection": func(ctx context.Context) error {
			_, err := c.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "orders", Name: "events"})
			return err
		},
		"DropCollection": func(ctx context.Context) error {
			return c.DropCollection(ctx, &service.DropCollectionRequest{Database: "orders", Name: "events"})
		},
		"DropCollectionMetered": func(ctx context.Context) error {
			_, err := c.DropCollectionMetered(ctx, &service.DropCollectionRequest{Database: "orders", Name: "events"})
			return err
		},
		"ListCollections": func(ctx context.Context) error {
			_, err := c.ListCollections(ctx, &service.ListCollectionsRequest{Database: "orders"})
			return err
		},
		"GetCollectionInfo": func(ctx context.Context) error {
			_, err := c.GetCollectionInfo(ctx, "orders", "events")
			return err
		},
		"InsertDocument": func(ctx context.Context) error {
			_, err := c.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "orders", Collection: "events", Document: map[string]any{"k": "v"}})
			return err
		},
		"GetDocument": func(ctx context.Context) error {
			_, err := c.GetDocument(ctx, &service.GetDocumentRequest{Database: "orders", Collection: "events", ID: 1})
			return err
		},
		"UpdateDocument": func(ctx context.Context) error {
			_, err := c.UpdateDocument(ctx, &service.UpdateDocumentRequest{Database: "orders", Collection: "events", ID: 1, Document: map[string]any{"k": "v"}})
			return err
		},
		"UpsertDocument": func(ctx context.Context) error {
			_, err := c.UpsertDocument(ctx, &service.UpsertDocumentRequest{Database: "orders", Collection: "events", ID: 1, Document: map[string]any{"k": "v"}})
			return err
		},
		"DeleteDocument": func(ctx context.Context) error {
			_, err := c.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "orders", Collection: "events", ID: 1})
			return err
		},
		"ListDocuments": func(ctx context.Context) error {
			_, err := c.ListDocuments(ctx, &service.ListDocumentsRequest{Database: "orders", Collection: "events"})
			return err
		},
		"SweepStuckCollections": func(ctx context.Context) error {
			_, err := c.SweepStuckCollections(ctx, "orders", time.Minute)
			return err
		},
	}
}

// TestHomeCollection_EveryCallReturnsTheRefusal: a home that cannot be opened
// refuses every operation with its own error, and a home with no key-value
// engine answers every one as unsupported and is released.
func TestHomeCollection_EveryCallReturnsTheRefusal(t *testing.T) {
	ctx := context.Background()
	for name, call := range collectionCalls(&homeCollection{open: refusingHome, tenant: homeTenant, db: "orders"}) {
		if err := call(ctx); !errors.Is(err, errHomeSealed) {
			t.Errorf("%s over a sealed home = %v, want errHomeSealed", name, err)
		}
	}

	open, held := countedHome(&DatabaseServices{})
	for name, call := range collectionCalls(&homeCollection{open: open, cache: newCompositeCollectionCache(), tenant: homeTenant, db: "orders"}) {
		var unsupported *service.CapabilityUnsupportedError
		if err := call(ctx); !errors.As(err, &unsupported) {
			t.Errorf("%s over a home with no engine = %v, want CapabilityUnsupportedError", name, err)
		}
		if *held != 0 {
			t.Fatalf("%s left the home held", name)
		}
	}
}

// TestHomeCollection_OptionalCapabilitiesUnsupported: a collection service
// that can neither sweep nor meter a drop is answered as unsupported, not as
// a sweep or a drop that found nothing.
func TestHomeCollection_OptionalCapabilitiesUnsupported(t *testing.T) {
	home := &DatabaseServices{}
	open, held := countedHome(home)
	cache := newCompositeCollectionCache()
	cache.entries[tenant.ComposeNamespace(homeTenant, "orders")] = &compositeCollectionEntry{
		src: home, svc: struct{ service.CollectionServicer }{},
	}
	calls := collectionCalls(&homeCollection{open: open, cache: cache, tenant: homeTenant, db: "orders"})
	for _, name := range []string{"SweepStuckCollections", "DropCollectionMetered"} {
		var unsupported *service.CapabilityUnsupportedError
		if err := calls[name](context.Background()); !errors.As(err, &unsupported) {
			t.Errorf("%s = %v, want CapabilityUnsupportedError", name, err)
		}
	}
	if *held != 0 {
		t.Errorf("the refusals left %d holds on the home", *held)
	}
}

// TestHomeCollection_DocumentLifecycle: every document operation acts on the
// one collection in the home, and a metered drop reports the bytes it freed.
func TestHomeCollection_DocumentLifecycle(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		id := n.fill(t, "orders")
		coll := n.collections(t, "orders")
		kind := func(id uint64) any {
			t.Helper()
			got, err := coll.GetDocument(ctx, &service.GetDocumentRequest{Database: "orders", Collection: "events", ID: id})
			if err != nil {
				t.Fatalf("GetDocument(%d): %v", id, err)
			}
			return got.Document["kind"]
		}

		if _, err := coll.UpdateDocument(ctx, &service.UpdateDocumentRequest{
			Database: "orders", Collection: "events", ID: id, Document: map[string]any{"kind": "logout"},
		}); err != nil || kind(id) != "logout" {
			t.Fatalf("UpdateDocument: %v, stored kind %v", err, kind(id))
		}
		up, err := coll.UpsertDocument(ctx, &service.UpsertDocumentRequest{
			Database: "orders", Collection: "events", ID: id + 10, Document: map[string]any{"kind": "alert"},
		})
		if err != nil || up.Replaced || kind(id+10) != "alert" {
			t.Fatalf("UpsertDocument = %+v, %v; want a new document", up, err)
		}
		if docs, err := coll.ListDocuments(ctx, &service.ListDocumentsRequest{Database: "orders", Collection: "events"}); err != nil || len(docs.Documents) != 2 {
			t.Fatalf("ListDocuments = %+v, %v; want both documents", docs, err)
		}
		if del, err := coll.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "orders", Collection: "events", ID: id}); err != nil || !del.Deleted {
			t.Fatalf("DeleteDocument = %+v, %v", del, err)
		}
		if _, err := coll.GetDocument(ctx, &service.GetDocumentRequest{Database: "orders", Collection: "events", ID: id}); err == nil {
			t.Fatal("the deleted document is still served")
		}
		if list, err := coll.ListCollections(ctx, &service.ListCollectionsRequest{Database: "orders"}); err != nil || len(list.Collections) != 1 || list.Collections[0].Name != "events" {
			t.Fatalf("ListCollections = %+v, %v; want events", list, err)
		}
		freed, err := coll.(service.CollectionDropMeter).DropCollectionMetered(ctx, &service.DropCollectionRequest{Database: "orders", Name: "events"})
		if err != nil || freed <= 0 {
			t.Fatalf("DropCollectionMetered = %d, %v; want the freed bytes", freed, err)
		}
		if keys := n.homeKeys(t, "__col:"); len(keys) != 0 {
			t.Errorf("the drop left %v in the home", keys)
		}

		n.fill(t, "orders")
		if err := coll.DropCollection(ctx, &service.DropCollectionRequest{Database: "orders", Name: "events"}); err != nil {
			t.Fatalf("DropCollection: %v", err)
		}
		var notFound *service.CollectionNotFoundError
		if _, err := coll.GetCollectionInfo(ctx, "orders", "events"); !errors.As(err, &notFound) {
			t.Errorf("GetCollectionInfo after the drop = %v, want CollectionNotFoundError", err)
		}
		n.assertSystemStoreClean(t)
	})
}

// TestHomeCollection_DamagedRecord: a collection record in the home that does
// not decode is an error, not a missing collection, and a missing one is not
// looked for in the system store.
func TestHomeCollection_DamagedRecord(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		id := n.fill(t, "orders")
		coll := n.collections(t, "orders")
		get := &service.GetDocumentRequest{Database: "orders", Collection: "events", ID: id}
		records := n.homeKeys(t, "__sys:collections/")
		if len(records) != 1 {
			t.Fatalf("the home holds the collection records %v, want one", records)
		}
		good, err := n.home.KV.Get(ctx, records[0])
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if err := n.home.KV.Put(ctx, records[0], []byte("{damaged")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		var notFound *service.CollectionNotFoundError
		if _, err := coll.GetCollectionInfo(ctx, "orders", "events"); err == nil || errors.As(err, &notFound) {
			t.Errorf("GetCollectionInfo over a damaged record = %v, want an error other than not found", err)
		}
		if _, err := coll.GetDocument(ctx, get); err == nil {
			t.Error("a document of a collection with a damaged record was served")
		}

		if err := n.home.KV.Delete(ctx, records[0]); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := n.raw.KV.Put(ctx, records[0], good); err != nil {
			t.Fatalf("Put(system): %v", err)
		}
		if _, err := coll.GetCollectionInfo(ctx, "orders", "events"); !errors.As(err, &notFound) {
			t.Errorf("GetCollectionInfo over a missing record = %v, want CollectionNotFoundError", err)
		}
	})
}

// TestHomeKV: each call opens the home, acts on its raw store, and releases
// it; a home that cannot be opened refuses each call.
func TestHomeKV(t *testing.T) {
	ctx := context.Background()
	kv := newMockKVService()
	open, held := countedHome(&DatabaseServices{KV: kv})
	h := &homeKV{open: open}
	check := func(what string, got, want any, err error) {
		t.Helper()
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %v, %v; want %v", what, got, err, want)
		}
		if *held != 0 {
			t.Fatalf("%s left the home held", what)
		}
	}
	check("Put", nil, nil, h.Put(ctx, "a", []byte("1")))
	got, err := h.Get(ctx, "a")
	check("Get", string(got), "1", err)
	ok, err := h.PutIfAbsent(ctx, "a", []byte("2"))
	check("PutIfAbsent of a stored key", ok, false, err)
	ok, err = h.CompareAndSwap(ctx, "a", []byte("1"), []byte("3"))
	check("CompareAndSwap", ok, true, err)
	keys, err := h.ListAll(ctx, "")
	check("ListAll", keys, []string{"a"}, err)
	pairs, err := h.Scan(ctx, "")
	check("Scan", pairs, map[string][]byte{"a": []byte("3")}, err)
	ok, err = h.CompareAndDelete(ctx, "a", []byte("1"))
	check("CompareAndDelete of another value", ok, false, err)
	check("Delete", nil, nil, h.Delete(ctx, "a"))
	check("the store", len(kv.store), 0, nil)

	sealed := &homeKV{open: refusingHome}
	calls := map[string]func() error{
		"Put":              func() error { return sealed.Put(ctx, "a", nil) },
		"Get":              func() error { _, err := sealed.Get(ctx, "a"); return err },
		"PutIfAbsent":      func() error { _, err := sealed.PutIfAbsent(ctx, "a", nil); return err },
		"CompareAndSwap":   func() error { _, err := sealed.CompareAndSwap(ctx, "a", nil, nil); return err },
		"CompareAndDelete": func() error { _, err := sealed.CompareAndDelete(ctx, "a", nil); return err },
		"ListAll":          func() error { _, err := sealed.ListAll(ctx, ""); return err },
		"Scan":             func() error { _, err := sealed.Scan(ctx, ""); return err },
		"Delete":           func() error { return sealed.Delete(ctx, "a") },
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, errHomeSealed) {
			t.Errorf("%s over a sealed home = %v, want errHomeSealed", name, err)
		}
	}
}

// joiningHome is a raftHomeSource whose replica may still be catching up.
type joiningHome struct {
	stubBarrierFence
	joining bool
}

// IsShardJoining implements raftHomeSource.
func (j *joiningHome) IsShardJoining(uint64) bool { return j.joining }

// TestRaftHomeOpener: a home group is opened by its own name, and refused
// while the group cannot be resolved or this replica is catching up.
func TestRaftHomeOpener(t *testing.T) {
	ctx := context.Background()
	src := &joiningHome{stubBarrierFence: stubBarrierFence{kv: newMockKVService()}}
	svcs, release, err := raftHomeOpener(src, homeTenant)(ctx)
	if err != nil || svcs.KV != service.KVServicer(src.kv) {
		t.Fatalf("open = %+v, %v; want the group's engines", svcs, err)
	}
	release()
	if len(src.asks) != 1 || src.asks[0] != database.TenantHomeName {
		t.Errorf("resolved %v, want the home group", src.asks)
	}
	src.joining = true
	var unavailable *rest.IsolationBackendUnavailableError
	if _, _, err := raftHomeOpener(src, homeTenant)(ctx); !errors.As(err, &unavailable) || unavailable.TenantID != homeTenant {
		t.Errorf("open of a joining replica = %v, want IsolationBackendUnavailableError", err)
	}
	src.err = errHomeSealed
	if _, _, err := raftHomeOpener(src, homeTenant)(ctx); !errors.Is(err, errHomeSealed) {
		t.Errorf("open of an unresolvable group = %v, want its error", err)
	}
}

// TestHomeCollections_TenantWithoutAHome: only a barrier tenant on a node
// with tenant homes has its collections moved; every other view keeps the
// collection service it has.
func TestHomeCollections_TenantWithoutAHome(t *testing.T) {
	homes := newVolumePooledRegistry(t)
	homecoord.SetHomeServices(homes, &fakeLocalHomes{})
	barrier := &tenant.TenantInfo{ID: homeTenant, IsolationType: tenant.IsolationBarrier}
	for _, tc := range []struct {
		name   string
		reg    *seal.BarrierRegistry
		tenant string
		info   *tenant.TenantInfo
		moved  bool
	}{
		{"barrier tenant", homes, homeTenant, barrier, true},
		{"no tenant homes", newVolumePooledRegistry(t), homeTenant, barrier, false},
		{"no barrier registry", nil, homeTenant, barrier, false},
		{"volume tenant", homes, homeTenant, &tenant.TenantInfo{IsolationType: tenant.IsolationVolume}, false},
		{"no tenant record", homes, homeTenant, nil, false},
		{"system tenant", homes, "system", barrier, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRESTRegistry(newFilledRegistry(), tc.reg, "system")
			own := service.NewCollectionService(newMockKVService())
			view := r.homeCollections(&DatabaseServices{Collection: own}, tc.tenant, "orders", tc.info, databaseFence{})
			if moved := view.Collection != service.CollectionServicer(own); moved != tc.moved {
				t.Errorf("moved to the home = %v, want %v", moved, tc.moved)
			}
		})
	}
}
