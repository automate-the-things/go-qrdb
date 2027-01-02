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

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// indexLedgerRoot is the prefix of the collections' index ledger in a
// database's keyspace.
const indexLedgerRoot = "__sys:collection-index-ledger/"

// homeTenant is the barrier-isolated tenant of the home fixtures.
const homeTenant = "hg"

// errHomeSealed is what fakeLocalHomes refuses an open with.
var errHomeSealed = errors.New("home sealed")

// errHomeClosed is what fakeLocalHomes refuses a peek into a closed home with.
var errHomeClosed = errors.New("home closed")

// fakeLocalHomes is a localHomeSource over one tenant's home engines. It
// counts the operations that hold the home open.
type fakeLocalHomes struct {
	svcs *DatabaseServices
	each *DatabaseServices // HomeServices' engines

	mu     sync.Mutex
	held   int
	opens  int
	sealed bool
	closed bool   // the home is not open; a use opens it, a peek is refused
	onOpen func() // runs once, inside the next open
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
	if h.onOpen != nil {
		h.onOpen()
		h.onOpen = nil
	}
	h.closed = false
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
	if len(h.OpenHomes()) == 0 {
		return nil, nil, errHomeClosed
	}
	svcs, release, err := h.OpenHomeServices(ctx, tenantID)
	if err == nil {
		h.mu.Lock()
		h.opens--
		h.mu.Unlock()
	}
	return svcs, release, err
}

// OpenHomes implements localHomeSource.
func (h *fakeLocalHomes) OpenHomes() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	return []string{homeTenant}
}

// close closes the home, as the pool does with one that is idle.
func (h *fakeLocalHomes) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
}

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

	reclaim *service.KeyspaceReclaimService
	reg     *seal.BarrierRegistry
	opts    []ServerOption                     // the home backend of the node
	start   func(more ...ServerOption) *Server // builds a server over the node's stores
	restart func(t *testing.T)                 // restarts the node with no traffic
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

	reg := newVolumePooledRegistry(t)
	var opts []ServerOption
	root, _ := registerVolumeTenant(t, reg, homeTenant)
	if raft {
		hostDir, sysBarrier := t.TempDir(), newTestSystemBarrier(t)
		raftHost, mux := newSharedTestHostAt(t, hostDir, sysBarrier)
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
		n.restart = func(t *testing.T) {
			t.Helper()
			if err := errors.Join(f.CloseAll(), raftHost.Close(), reg.SealTenant(homeTenant), sysBarrier.Seal(),
				sysBarrier.Unseal(ctx, seal.MustCredentials(ctx, []byte("mux-shared-wal-test"))),
				reg.UnsealTenant(ctx, homeTenant, seal.Credentials{})); err != nil {
				t.Fatalf("stop and unseal the node: %v", err)
			}
			host2, mux2 := newSharedTestHostAt(t, hostDir, sysBarrier)
			f2 := NewRaftBackendFactory(host2, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
				volTestLogger(), WithMultiplexLogDB(mux2))
			t.Cleanup(func() { _ = f2.CloseAll() })
			// The placement reconciler starts the replicas a node holds: here
			// the only one of the group.
			only := threeVoterPlacement(homeTenant, database.TenantHomeName, 2410)
			only.RF, only.Replicas = 1, only.Replicas[:1]
			if !gatedReconcilerOver(t, f2).ensureStarted(ctx, only) {
				t.Fatal("the restarted node did not start its home replica")
			}
			waitFor(t, func() bool { return f2.LeadsShard(homeTenant, database.TenantHomeName) })
			n.srv = n.start(WithRaftBackendFactory(f2))
			var err error
			if n.home, err = f2.Services(ctx, homeTenant, database.TenantHomeName); err != nil {
				t.Fatalf("home group after the restart: %v", err)
			}
		}
	} else {
		homeHost := newHomeNodeHost(t, memory.NewStorage())
		n.home = rawServices(homeHost)
		n.local = &fakeLocalHomes{svcs: n.home}
		n.local.each = rawServices(&openedHost{Host: homeHost, homes: n.local})
		homecoord.SetHomeServices(reg, n.local)
		n.restart = func(*testing.T) {
			n.local.close()
			n.srv = n.start()
		}
	}

	reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: n.raw.KV, Index: n.raw.Index})
	n.mgr = databasetest.NewManager(nil, t.TempDir())
	n.mgr.SetKeyspaceReclaimer(reclaim)
	dbReg := NewDatabaseServiceRegistry(tenant.DefaultDatabase)
	dbReg.Register(tenant.DefaultDatabase, n.raw)
	n.reclaim = reclaim
	n.reg, n.opts = reg, opts
	n.start = func(more ...ServerOption) *Server {
		return New(testConfig(t, false, false), n.raw.KV, &mockAdminService{}, append([]ServerOption{
			WithBarrierRegistry(reg),
			WithTenantService(&barrierTenants{isolationTenantServicer{isolation: tenant.IsolationBarrier}}),
			WithDatabaseManager(n.mgr),
			WithKeyspaceReclaimService(reclaim),
			WithDatabaseServiceRegistry(dbReg),
			WithCollectionSweepLeader(func() bool { return true }),
		}, more...)...)
	}
	n.srv = n.start(opts...)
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

// TestHomeCollection_CountsAgainstTheCollectionLimit: the collections in a
// barrier tenant's home count against its MaxCollections in every database, a
// recount finds them there, and dropping one or its database gives the slots
// back.
func TestHomeCollection_CountsAgainstTheCollectionLimit(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := tenant.WithTenantID(context.Background(), homeTenant)
		tenants := newFakeTenantStore()
		tenants.add(&tenant.TenantInfo{
			ID: homeTenant, IsolationType: tenant.IsolationBarrier,
			Quotas: &quota.Quotas{MaxCollections: 2, MaxStorageBytes: 1 << 30},
		})
		store := countingTenantStore{usageTenantStore{tenants}}
		dbs := service.NewDatabaseService(n.mgr)
		n.srv = n.start(append(n.opts, WithTenantService(store), WithDatabaseService(dbs))...)
		create := func(db, name string) error {
			_, err := n.collections(t, db).CreateCollection(ctx, &service.CreateCollectionRequest{Database: db, Name: name})
			return err
		}
		wantUsage := func(when string, want int64) {
			t.Helper()
			if used, err := store.GetQuotaUsage(ctx, homeTenant, quota.ResourceCollections); err != nil || used != want {
				t.Errorf("%s: recorded usage = %d, %v; want %d", when, used, err, want)
			}
		}
		wantRefused := func(when string) {
			t.Helper()
			if err := create("orders", "three"); err == nil {
				t.Errorf("%s: a create past the limit was accepted", when)
			} else if _, ok := errors.AsType[*quota.ExceededError](err); !ok {
				t.Errorf("%s: create = %v (%T), want *quota.ExceededError", when, err, err)
			}
		}
		if err := errors.Join(create("orders", "one"), create(tenant.DefaultDatabase, "two")); err != nil {
			t.Fatalf("create up to the limit: %v", err)
		}
		wantUsage("two creates", 2)
		wantRefused("at the limit")

		if _, err := store.SetQuotaUsage(ctx, homeTenant, quota.ResourceCollections, 0); err != nil {
			t.Fatalf("SetQuotaUsage: %v", err)
		}
		wantRefused("with no recorded usage")
		wantUsage("recounted", 2)

		if err := n.collections(t, tenant.DefaultDatabase).DropCollection(ctx,
			&service.DropCollectionRequest{Database: tenant.DefaultDatabase, Name: "two"}); err != nil {
			t.Fatalf("DropCollection: %v", err)
		}
		wantUsage("a collection dropped", 1)
		if err := dbs.DropForTenant(ctx, "orders"); err != nil {
			t.Fatalf("DropForTenant: %v", err)
		}
		wantUsage("its database dropped", 0)
	})
}

// indexes returns the tenant's index service for db, resolved as a transport
// resolves it.
func (n *homeNode) indexes(t *testing.T, db string) service.IndexServicer {
	t.Helper()
	svc, err := n.srv.buildServiceRegistry().IndexService(homeTenant, db)
	if err != nil {
		t.Fatalf("IndexService(%q): %v", db, err)
	}
	return svc
}

// wantOwnershipError fails unless err refuses name.
func wantOwnershipError(t *testing.T, what string, err error, name, owner string) {
	t.Helper()
	if own, ok := errors.AsType[*index.OwnershipError](err); !ok || own.Name != name || !strings.HasPrefix(own.Owner, owner) {
		t.Errorf("%s = %v (%T), want an *index.OwnershipError on %q held by %q", what, err, err, name, owner)
	}
}

// TestHomeIndex_FoundThroughTheIndexService: the index service of a barrier
// tenant's database lists and reads the indexes its collections declare beside
// the explicit ones, all in the home's catalog.
func TestHomeIndex_FoundThroughTheIndexService(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		n.fill(t, tenant.DefaultDatabase)
		n.fill(t, "orders")
		idx := n.indexes(t, "orders")
		if err := idx.CreateIndex(ctx, "by_city", "city", index.IndexConfig{CaseSensitive: true}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		kv, err := n.srv.buildServiceRegistry().KVService(homeTenant, "orders")
		if err != nil {
			t.Fatalf("KVService: %v", err)
		}
		if err := kv.Put(ctx, "k1", []byte(`{"city":"Rome"}`)); err != nil {
			t.Fatalf("Put: %v", err)
		}

		names, err := idx.ListIndexes(ctx)
		slices.Sort(names) // the catalog lists in no set order
		if want := []string{"by_city", "orders.events.kind"}; err != nil || !reflect.DeepEqual(names, want) {
			t.Errorf("ListIndexes = %q, %v; want %q", names, err, want)
		}
		for _, tc := range []struct{ name, value, key string }{
			{"orders.events.kind", "login", "__col:orders:events"},
			{"by_city", "Rome", "k1"},
		} {
			holds := func(key []byte) bool { return strings.HasPrefix(string(key), tc.key) }
			if keys, err := idx.Query(ctx, tc.name, []byte(tc.value)); err != nil || len(keys) != 1 || !holds(keys[0]) {
				t.Errorf("Query(%s) = %q, %v; want one key under %q", tc.name, keys, err, tc.key)
			}
			if got, err := idx.Scan(ctx, tc.name, nil, nil); err != nil || len(got[tc.value]) != 1 || !holds(got[tc.value][0]) {
				t.Errorf("Scan(%s) = %q, %v; want one key under %q", tc.name, got, err, tc.key)
			}
			page, err := idx.Page(ctx, index.IndexPageRequest{IndexName: tc.name, Limit: 10})
			if err != nil || len(page.Entries) != 1 || page.Entries[0].Value != tc.value || !holds(page.Entries[0].Key) {
				t.Errorf("Page(%s) = %v, %v; want one key under %q", tc.name, page, err, tc.key)
			}
		}
		_, err = idx.Query(ctx, "none", []byte("x"))
		if missing, ok := errors.AsType[*service.IndexNotFoundError](err); !ok || missing.Name != "none" {
			t.Errorf("Query(none) = %v (%T), want an *service.IndexNotFoundError on none", err, err)
		}
		_, err = idx.Page(ctx, index.IndexPageRequest{IndexName: "none", Limit: 10})
		if missing, ok := errors.AsType[*service.IndexNotFoundError](err); !ok || missing.Name != "none" {
			t.Errorf("Page(none) = %v (%T), want an *service.IndexNotFoundError on none", err, err)
		}
	})
}

// TestHomeIndex_NameHasOneOwner: a collection in the home and the explicit
// index API of the same database never hold one index name between them,
// whichever comes first, and a refused create leaves nothing behind.
func TestHomeIndex_NameHasOneOwner(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		const held, other = "orders.events.kind", "orders.people.city"
		n.fill(t, "orders")
		idx := n.indexes(t, "orders")
		cfg := index.IndexConfig{CaseSensitive: true}
		wantOwnershipError(t, "CreateIndex on a collection's index", idx.CreateIndex(ctx, held, "kind", cfg), held, "collection:orders/events#")
		wantOwnershipError(t, "DropOwnedIndex on a collection's index", idx.DropOwnedIndex(ctx, held, index.ExplicitOwner), held, "collection:orders/events#")
		if names, err := n.raw.Index.ListIndexes(ctx); err != nil || len(names) != 0 {
			t.Errorf("the shared catalog holds %q, %v after the refused create; want nothing", names, err)
		}

		people := &service.CreateCollectionRequest{
			Database: "orders", Name: "people", Indexes: []service.IndexDefinition{{FieldName: "city"}},
		}
		for range 2 { // the same create again is a success
			if err := idx.CreateIndex(ctx, other, "city", cfg); err != nil {
				t.Fatalf("CreateIndex(%s): %v", other, err)
			}
		}
		_, err := n.collections(t, "orders").CreateCollection(ctx, people)
		wantOwnershipError(t, "CreateCollection on an explicit index", err, other, index.ExplicitOwner)
		names, err := idx.ListIndexes(ctx)
		slices.Sort(names) // the catalog lists in no set order
		if err != nil || !reflect.DeepEqual(names, []string{held, other}) {
			t.Errorf("ListIndexes = %q, %v; want the collection's and the explicit index", names, err)
		}
		if names := n.homeIndexes(t); len(names) != 2 {
			t.Errorf("the home's catalog holds %q after the refused create, want the collection's and the explicit index", names)
		}
		if err := idx.DropOwnedIndex(ctx, other, index.ExplicitOwner); err != nil {
			t.Fatalf("DropOwnedIndex(%s): %v", other, err)
		}
		if _, err := n.collections(t, "orders").CreateCollection(ctx, people); err != nil {
			t.Fatalf("CreateCollection once the name is free: %v", err)
		}

		// A whole-scope teardown drops an index whoever owns it.
		for _, name := range []string{held, other} {
			if err := idx.DropIndex(ctx, name); err != nil {
				t.Errorf("DropIndex(%s): %v", name, err)
			}
		}
		if names, err := idx.ListIndexes(ctx); err != nil || len(names) != 0 {
			t.Errorf("ListIndexes = %q, %v after the drops; want none", names, err)
		}
	})
}

// racingIndex runs before once, inside the next create of an index.
type racingIndex struct {
	service.IndexServicer
	before func()
}

// CreateIndex implements service.IndexServicer.
func (r *racingIndex) CreateIndex(ctx context.Context, name, fieldName string, cfg index.IndexConfig) error {
	if before := r.before; before != nil {
		r.before = nil
		before()
	}
	return r.IndexServicer.CreateIndex(ctx, name, fieldName, cfg)
}

// TestHomeIndex_CreateRacesACollection: an explicit create whose name a
// collection takes meanwhile is refused and leaves no index.
func TestHomeIndex_CreateRacesACollection(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		const name = "orders.events.kind"
		home := n.home
		if n.local != nil {
			home = n.local.each
		}
		held := home.Index
		race := &racingIndex{IndexServicer: held, before: func() { n.fill(t, "orders") }}
		home.Index = race
		err := n.indexes(t, "orders").CreateIndex(ctx, name, "kind", index.IndexConfig{CaseSensitive: true})
		home.Index = held
		if race.before != nil {
			t.Fatal("the explicit create did not reach the home's index engine")
		}
		wantOwnershipError(t, "CreateIndex", err, name, "collection:orders/events#")
		if names, err := n.raw.Index.ListIndexes(ctx); err != nil || len(names) != 0 {
			t.Errorf("the shared catalog holds %q, %v after the refused create; want nothing", names, err)
		}
		if names := n.homeIndexes(t); len(names) != 1 {
			t.Errorf("the home's catalog holds %q, want the collection's index", names)
		}
	})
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

// sweeper returns the collection sweeper of the node's server.
func (n *homeNode) sweeper() *collectionSweeper {
	return &collectionSweeper{
		registry:   n.srv.buildServiceRegistry(),
		targets:    n.srv.collectionSweepTargets,
		staleAfter: time.Minute,
		logger:     slog.New(slog.DiscardHandler),
	}
}

// TestCollectionSweeper_FinishesHomeDropAfterRestart: a drop interrupted
// before a restart is finished by one pass of the restarted node, with no
// call from the tenant: the standalone home is closed, and the Raft home is
// found through the replica this node leads.
func TestCollectionSweeper_FinishesHomeDropAfterRestart(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		n.fill(t, "orders")
		n.markDropping(t)
		n.restart(t)
		if keys := n.homeKeys(t, collectionWorkPrefix); len(keys) != 1 {
			t.Fatalf("the restarted home holds the work %v, want one entry", keys)
		}
		if got := n.sweeper().sweepOnce(context.Background()); got != 1 {
			t.Fatalf("sweepOnce finished %d collections, want 1", got)
		}
		for _, part := range []string{"events", collectionWorkPrefix} {
			if keys := n.homeKeys(t, part); len(keys) != 0 {
				t.Errorf("the finished drop left %v in the home", keys)
			}
		}
	})
}

// TestCollectionSweeper_ClosedHomeOpenedOnlyForWork: a closed home is opened
// by a pass until it was seen to hold no work, and again once an operation
// recorded work in it.
func TestCollectionSweeper_ClosedHomeOpenedOnlyForWork(t *testing.T) {
	ctx := context.Background()
	n := newHomeNode(t, false)
	n.restart(t)
	opened := func() bool {
		t.Helper()
		n.local.close()
		before := n.local.opens
		n.sweeper().sweepOnce(ctx)
		return n.local.opens != before
	}
	if !opened() {
		t.Error("the first pass did not open the closed home")
	}
	if opened() {
		t.Error("a pass opened a closed home seen to hold no work")
	}
	n.fill(t, "orders")
	if !opened() {
		t.Error("a pass did not open the closed home after a create")
	}
	n.local.sealed = true
	n.fillRefused(t)
	if opened() {
		t.Error("a sealed home was opened")
	}
	n.local.sealed = false
	if !opened() {
		t.Error("a home that could not be read was not tried again")
	}
	if n.local.held != 0 {
		t.Errorf("the passes left %d holds on the home", n.local.held)
	}
}

// closedHomes is a localHomeSource whose homes, all empty, are never open. It
// counts the uses of each. The journal of a home whose name starts with "bad"
// cannot be read.
type closedHomes map[string]int

// unreadableKV is a store whose scans fail.
type unreadableKV struct{ *mockKVService }

// Scan implements service.KVServicer.
func (unreadableKV) Scan(context.Context, string) (map[string][]byte, error) {
	return nil, errors.New("damaged journal")
}

// OpenHomeServices implements localHomeSource.
func (c closedHomes) OpenHomeServices(_ context.Context, tenantID string) (*DatabaseServices, func(), error) {
	c[tenantID]++
	if strings.HasPrefix(tenantID, "bad") {
		return &DatabaseServices{KV: unreadableKV{newMockKVService()}}, func() {}, nil
	}
	return &DatabaseServices{KV: newMockKVService()}, func() {}, nil
}

// HomeServices implements localHomeSource.
func (c closedHomes) HomeServices(string) (*DatabaseServices, error) { return nil, errHomeClosed }

// SweepServices implements localHomeSource.
func (c closedHomes) SweepServices(string) *DatabaseServices { return &DatabaseServices{} }

// PeekHomeServices implements localHomeSource.
func (c closedHomes) PeekHomeServices(context.Context, string) (*DatabaseServices, func(), error) {
	return nil, nil, errHomeClosed
}

// OpenHomes implements localHomeSource.
func (c closedHomes) OpenHomes() []string { return nil }

// TestHomeSweepTargets_BoundsClosedHomes: one pass opens a bounded number of
// closed homes, and the passes after it open the others, each home once.
func TestHomeSweepTargets_BoundsClosedHomes(t *testing.T) {
	const tenants = 2*maxClosedHomeSweeps + 1
	homes := closedHomes{}
	reg := newVolumePooledRegistry(t)
	homecoord.SetHomeServices(reg, homes)
	srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{}, WithBarrierRegistry(reg))
	isolation := map[string]tenant.IsolationType{"vol": tenant.IsolationVolume}
	for i := range tenants {
		isolation[fmt.Sprintf("b%d", i)] = tenant.IsolationBarrier
	}
	for pass, want := range []int{maxClosedHomeSweeps, 2 * maxClosedHomeSweeps, tenants, tenants} {
		if got := srv.homeSweepTargets(context.Background(), isolation, nil); len(got) != 0 {
			t.Fatalf("pass %d found the targets %v in empty homes", pass, got)
		}
		if len(homes) != want {
			t.Errorf("%d homes were opened by the end of pass %d, want %d", len(homes), pass, want)
		}
	}
	for id, uses := range homes {
		if uses != 1 || isolation[id] != tenant.IsolationBarrier {
			t.Errorf("home %q was opened %d times", id, uses)
		}
	}

	// A home whose journal cannot be read was opened all the same.
	clear(homes)
	clear(isolation)
	for i := range tenants {
		isolation[fmt.Sprintf("bad%d", i)] = tenant.IsolationBarrier
	}
	for pass := 1; pass <= 3; pass++ {
		srv.homeSweepTargets(context.Background(), isolation, nil)
		opens := 0
		for _, uses := range homes {
			opens += uses
		}
		if opens != pass*maxClosedHomeSweeps {
			t.Errorf("%d unreadable homes were opened by the end of pass %d, want %d", opens, pass, pass*maxClosedHomeSweeps)
		}
	}
}

// replaceTenant undoes the creation of homeTenant and registers the ID again,
// for another tenant.
func (n *homeNode) replaceTenant(t *testing.T) {
	t.Helper()
	if err := n.reg.UnregisterTenant(homeTenant); err != nil {
		t.Fatalf("UnregisterTenant: %v", err)
	}
	if _, err := n.reg.RegisterTenantDefault(homeTenant); err != nil {
		t.Fatalf("RegisterTenantDefault: %v", err)
	}
	if err := n.reg.InitializeTenant(context.Background(), homeTenant, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
}

// nodeResolver returns the store resolver of the node's server.
func (n *homeNode) nodeResolver() *storeResolver {
	r := &storeResolver{homes: n.reg, homesOnly: n.local != nil, tenantSvc: n.srv.opts.tenantSvc, systemTenant: "system"}
	if f := n.srv.opts.raftBackend; f != nil {
		r.raft, r.barrier = f, f
	}
	return r
}

// TestHomeCollection_BoundToTheIncarnation: a collection service and a marker
// store resolved for a tenant are refused once its creation was undone and
// another tenant took the ID, also when that happens while the home opens.
func TestHomeCollection_BoundToTheIncarnation(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		n.fill(t, "orders")
		old := n.collections(t, "orders")
		marker, ok, err := n.nodeResolver().LogFenceTarget(ctx, homeTenant, "orders", "inc-1")
		if err != nil || !ok {
			t.Fatalf("LogFenceTarget = (%v, %v)", ok, err)
		}
		refused := func(when string) {
			t.Helper()
			if got, err := old.ListCollections(ctx, &service.ListCollectionsRequest{Database: "orders"}); !errors.Is(err, homecoord.ErrHomeStoreStale) {
				t.Errorf("ListCollections %s = %+v, %v; want ErrHomeStoreStale", when, got, err)
			}
		}
		if n.local != nil {
			n.local.onOpen = func() { n.replaceTenant(t) }
			refused("while the ID is reused")
			if _, err := marker.KV.Get(ctx, "k"); !errors.Is(err, homecoord.ErrHomeStoreStale) {
				t.Errorf("Get through the marker store of the earlier tenant = %v, want ErrHomeStoreStale", err)
			}
		} else {
			n.replaceTenant(t)
		}
		refused("after the ID was reused")
	})
}

// TestHomes_NoTenantService: on a node with no tenant service, which serves
// every tenant barrier isolated, a tenant's collections, the drop marker of
// its databases and its stuck collections are in the home as well.
func TestHomes_NoTenantService(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		n.srv = n.start(append(n.opts, WithTenantService(nil))...)
		n.fill(t, "orders")
		n.assertSystemStoreClean(t)
		if len(n.homeKeys(t, "events")) == 0 {
			t.Error("the collection is not in the home")
		}
		db, err := n.mgr.Create(database.DatabaseConfig{TenantID: homeTenant, Name: "audit", Backend: database.BackendMemory})
		if err != nil {
			t.Fatalf("Create(audit): %v", err)
		}
		if got, err := n.home.KV.Get(ctx, service.DropFenceKey(homeTenant, "audit")); err != nil || string(got) != db.Incarnation() {
			t.Errorf("marker in the home = %q, %v; want the incarnation of the database", got, err)
		}
		n.markDropping(t)
		if n.local != nil {
			n.local.close()
		}
		if got := n.sweeper().sweepOnce(ctx); got != 1 {
			t.Errorf("sweepOnce finished %d collections, want 1", got)
		}
		if err := n.mgr.DropForTenant(tenant.WithTenantID(ctx, homeTenant), "orders"); err != nil {
			t.Fatalf("Drop: %v", err)
		}
		if keys := n.homeKeys(t, "events"); len(keys) != 0 {
			t.Errorf("the drop left %v in the home", keys)
		}
	})
}

// TestHomes_WithoutAKeyValueEngine: a home whose bundle has no key-value
// engine is refused by every path that opens it, and is not left held.
func TestHomes_WithoutAKeyValueEngine(t *testing.T) {
	ctx := context.Background()
	n := newHomeNode(t, false)
	n.local.svcs = &DatabaseServices{}
	resolver := n.nodeResolver()
	marker, ok, err := resolver.LogFenceTarget(ctx, homeTenant, "orders", "inc-1")
	if err != nil || !ok {
		t.Fatalf("LogFenceTarget = (%v, %v)", ok, err)
	}
	group := &storeResolver{barrier: &stubBarrierFence{empty: true}, tenantSvc: n.srv.opts.tenantSvc}
	for name, call := range map[string]func() error{
		"collection": func() error {
			_, err := n.collections(t, "orders").ListCollections(ctx, &service.ListCollectionsRequest{Database: "orders"})
			return err
		},
		"reclaim": func() error { _, _, _, err := resolver.HomeReclaimTarget(ctx, homeTenant); return err },
		"group marker": func() error {
			_, _, err := group.LogFenceTarget(ctx, homeTenant, "orders", "inc-1")
			return err
		},
		"group reclaim": func() error { _, _, _, err := group.HomeReclaimTarget(ctx, homeTenant); return err },
		"marker":        func() error { return marker.KV.Put(ctx, "k", []byte("v")) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("the empty home panicked: %v", p)
				}
			}()
			var unavailable *rest.IsolationBackendUnavailableError
			if err := call(); !errors.As(err, &unavailable) || unavailable.TenantID != homeTenant {
				t.Errorf("error = %v, want IsolationBackendUnavailableError", err)
			}
		})
	}
	for _, state := range []string{"open", "closed"} {
		t.Run("sweep of the "+state+" home", func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("the empty home panicked: %v", p)
				}
			}()
			n.local.closed = state == "closed"
			if got := n.sweeper().sweepOnce(ctx); got != 0 {
				t.Errorf("sweepOnce finished %d collections in an empty home", got)
			}
		})
	}
	if n.local.held != 0 || n.local.opens == 0 {
		t.Errorf("%d of %d opens of the home were not released", n.local.held, n.local.opens)
	}
}

// TestHomes_DatabaseWithItsOwnStore: a database whose collections are in a
// store of its own takes no marker in a standalone home, so it is created and
// dropped while the home cannot be opened. A database served from the shared
// store still needs the home.
func TestHomes_DatabaseWithItsOwnStore(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), homeTenant)
	n := newHomeNode(t, false)
	n.mgr = databasetest.NewManager(nil, t.TempDir(), database.WithBackendFactory(objstoredb.NewBackendFactory()))
	t.Cleanup(func() { _ = n.mgr.Close() })
	n.mgr.SetKeyspaceReclaimer(n.reclaim)
	n.srv = n.start(WithDatabaseManager(n.mgr))
	n.local.sealed = true

	if _, err := n.mgr.Create(database.DatabaseConfig{
		TenantID: homeTenant, Name: "blobs", Backend: database.BackendObjstore,
		Objstore: &database.DatabaseObjstoreConfig{Provider: "local", Settings: map[string]string{"path": filepath.Join(t.TempDir(), "objects")}},
	}); err != nil {
		t.Fatalf("Create(blobs) with the home sealed: %v", err)
	}
	if err := n.mgr.DropForTenant(ctx, "blobs"); err != nil {
		t.Errorf("Drop(blobs) with the home sealed: %v", err)
	}
	if _, err := n.mgr.Create(database.DatabaseConfig{TenantID: homeTenant, Name: "shared", Backend: database.BackendMemory}); !errors.Is(err, errHomeSealed) {
		t.Errorf("Create(shared) with the home sealed = %v, want errHomeSealed", err)
	}
}

// fillRefused creates a collection the node must refuse.
func (n *homeNode) fillRefused(t *testing.T) {
	t.Helper()
	if _, err := n.collections(t, "orders").CreateCollection(context.Background(),
		&service.CreateCollectionRequest{Database: "orders", Name: "refused"}); err == nil {
		t.Fatal("a create in a home that cannot be opened was stored")
	}
}

// supersedingResolver is the node's store resolver. The first time a
// reclamation resolves the home, before it deletes anything there, it runs
// before.
type supersedingResolver struct {
	*storeResolver
	once   sync.Once
	before func()
}

// HomeReclaimTarget resolves the home a reclamation deletes from.
func (r *supersedingResolver) HomeReclaimTarget(ctx context.Context, tenantID string) (service.ReclaimTarget, func(), bool, error) {
	r.once.Do(r.before)
	return r.storeResolver.HomeReclaimTarget(ctx, tenantID)
}

// TestReclaimHomeCollections_GuardedByTheDropMarker: when a drop starts to
// delete from the home, its marker is already there and nothing is deleted
// yet. A database created again under the name at that point, after another
// drop finished the first one, keeps its collection, document and index: the
// home refuses the deletes of the drop that lost the name.
func TestReclaimHomeCollections_GuardedByTheDropMarker(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		n.fill(t, "orders")
		filled := len(n.homeKeys(t, "events"))
		db, err := n.mgr.GetOwned("orders", homeTenant)
		if err != nil {
			t.Fatalf("GetOwned: %v", err)
		}
		marker := service.DropFenceKey(homeTenant, "orders")
		live, err := n.home.KV.Get(ctx, marker)
		if err != nil || string(live) != db.Incarnation() {
			t.Fatalf("marker of the live database = %q, %v; want its incarnation", live, err)
		}

		barrierSvc := &barrierTenants{isolationTenantServicer{isolation: tenant.IsolationBarrier}}
		resolver := &storeResolver{homes: n.srv.opts.barrierRegistry, homesOnly: n.local != nil, tenantSvc: barrierSvc, systemTenant: "system"}
		if f := n.srv.opts.raftBackend; f != nil {
			resolver.raft, resolver.barrier = f, f
		}
		var kept []string
		n.reclaim.SetStoreResolver(&supersedingResolver{storeResolver: resolver, before: func() {
			got, err := n.home.KV.Get(ctx, marker)
			if err != nil || bytes.Equal(got, live) || !bytes.Contains(got, []byte("claim-1")) {
				t.Errorf("marker at the first delete = %q, %v; want the tombstone of the drop", got, err)
			}
			if keys := n.homeKeys(t, "events"); len(keys) != filled {
				t.Errorf("%d of %d keys are left before the first delete", len(keys), filled)
			}
			for step, err := range []error{
				n.reclaim.FenceDatabaseKeyspace(ctx, homeTenant, "orders", db.Incarnation(), "claim-2"),
				n.reclaim.UnfenceDatabaseKeyspace(ctx, homeTenant, "orders", "successor", "claim-2"),
			} {
				if err != nil {
					t.Fatalf("step %d of the drop that took over: %v", step, err)
				}
			}
			kept = n.homeKeys(t, "events")
		}})

		if err := n.reclaim.FenceDatabaseKeyspace(ctx, homeTenant, "orders", db.Incarnation(), "claim-1"); err != nil {
			t.Fatalf("Fence: %v", err)
		}
		err = n.reclaim.ReclaimDatabaseKeyspace(ctx, homeTenant, "orders", db.Incarnation(), "claim-1")
		var superseded *database.DropSupersededError
		if !errors.As(err, &superseded) {
			t.Fatalf("the drop that lost the name = %v, want DropSupersededError", err)
		}
		if got := n.homeKeys(t, "events"); len(kept) == 0 || len(got) != len(kept) {
			t.Errorf("the superseded drop left %d of the successor's %d keys", len(got), len(kept))
		}
		if len(n.homeIndexes(t)) == 0 {
			t.Error("the superseded drop removed the successor's index")
		}
	})
}

// TestWireStoreResolver_VolumeTenantOnANodeWithHomesOnly: on a node with
// tenant homes and neither tenant hosts nor Raft, a volume tenant's database
// is fenced and reclaimed in the system store, and no home is opened for it.
// The registry refuses the tenant there, so it has no other store.
func TestWireStoreResolver_VolumeTenantOnANodeWithHomesOnly(t *testing.T) {
	ctx := context.Background()
	system := rawServices(newGatedHost(t))
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, homeTenant)
	homes := &fakeLocalHomes{svcs: &DatabaseServices{KV: newMockKVService()}}
	homecoord.SetHomeServices(reg, homes)
	reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: system.KV, Index: system.Index})
	dbReg := NewDatabaseServiceRegistry(tenant.DefaultDatabase)
	dbReg.Register(tenant.DefaultDatabase, system)
	srv := New(testConfig(t, false, false), system.KV, &mockAdminService{},
		WithBarrierRegistry(reg),
		WithTenantService(&isolationTenantServicer{isolation: tenant.IsolationVolume}),
		WithDatabaseServiceRegistry(dbReg),
		WithKeyspaceReclaimService(reclaim))

	key := tenant.ComposeNamespace(homeTenant, "orders") + "k"
	if err := system.KV.Put(ctx, key, []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := reclaim.UnfenceDatabaseKeyspace(ctx, homeTenant, "orders", "inc-1", ""); err != nil {
		t.Fatalf("Unfence: %v", err)
	}
	if err := reclaim.FenceDatabaseKeyspace(ctx, homeTenant, "orders", "inc-1", "claim-1"); err != nil {
		t.Fatalf("Fence: %v", err)
	}
	marker, err := system.KV.Get(ctx, service.DropFenceKey(homeTenant, "orders"))
	if err != nil || !bytes.Contains(marker, []byte("claim-1")) {
		t.Errorf("marker in the system store = %q, %v; want the tombstone of the drop", marker, err)
	}
	if err := reclaim.ReclaimDatabaseKeyspace(ctx, homeTenant, "orders", "inc-1", "claim-1"); err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	if keys, err := system.KV.ListAll(ctx, key); err != nil || len(keys) != 0 {
		t.Errorf("the reclaim left %v, %v in the system store", keys, err)
	}
	if homes.opens != 0 {
		t.Errorf("the drop of a volume tenant's database opened a home %d times", homes.opens)
	}
	var unavailable *rest.IsolationBackendUnavailableError
	if _, err := srv.buildServiceRegistry().CollectionService(homeTenant, "orders"); !errors.As(err, &unavailable) {
		t.Errorf("CollectionService of a volume tenant = %v, want IsolationBackendUnavailableError", err)
	}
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
		ns := tenant.ComposeNamespace(homeTenant, "orders")
		// bookkeeping is what the collections of db keep beside their records.
		bookkeeping := func(db string) []string {
			ns := tenant.ComposeNamespace(homeTenant, db)
			return append(n.homeKeys(t, collectionWorkPrefix+ns), n.homeKeys(t, ns+indexLedgerRoot)...)
		}
		interrupted := ns + indexLedgerRoot + "orders/interrupted-create"
		if err := n.home.KV.Put(ctx, interrupted, []byte("{}")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if got := bookkeeping("orders"); len(got) < 2 {
			t.Fatalf("bookkeeping before the drop = %v, want a journal and a ledger entry", got)
		}
		others := len(bookkeeping(tenant.DefaultDatabase))
		late := n.collections(t, "orders")

		if err := n.mgr.DropForTenant(tenant.WithTenantID(ctx, homeTenant), "orders"); err != nil {
			t.Fatalf("Drop: %v", err)
		}
		if got := bookkeeping("orders"); len(got) != 0 {
			t.Errorf("the drop left the bookkeeping %v in the home", got)
		}
		if got := bookkeeping(tenant.DefaultDatabase); others == 0 || len(got) != others {
			t.Errorf("the default database keeps %v, want its %d entries", got, others)
		}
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

// identifiedKV is a key-value engine a weak pointer can name.
type identifiedKV struct {
	service.KVServicer
	name string
}

// TestHomeCollection_ClosedHomeIsReleased: a registry that served a home keeps
// its engines only while the home is open.
func TestHomeCollection_ClosedHomeIsReleased(t *testing.T) {
	n := newHomeNode(t, false)
	engine := func() weak.Pointer[identifiedKV] {
		kv := &identifiedKV{KVServicer: n.home.KV, name: homeTenant}
		n.home.KV = kv
		return weak.Make(kv)
	}()
	coll := n.collections(t, "orders")
	n.fill(t, "orders")
	list := func() int {
		t.Helper()
		got, err := coll.ListCollections(context.Background(), &service.ListCollectionsRequest{Database: "orders"})
		if err != nil {
			t.Fatalf("ListCollections: %v", err)
		}
		return len(got.Collections)
	}
	if got := list(); got != 1 {
		t.Fatalf("the open home lists %d collections, want 1", got)
	}

	// The home closes, and its tenant's next use opens another bundle.
	n.home = rawServices(newGatedHost(t))
	n.local.svcs = n.home
	waitFor(t, func() bool {
		runtime.GC()
		return engine.Value() == nil
	})
	if got := list(); got != 0 {
		t.Fatalf("the home opened again lists %d collections, want none: it is another store", got)
	}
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
		src: weak.Make(home), svc: struct{ service.CollectionServicer }{},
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
	h := &openedHomeKV{open: open}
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

	sealed := &openedHomeKV{open: refusingHome}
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
	for _, tc := range []struct {
		name   string
		reg    *seal.BarrierRegistry
		tenant string
		mode   tenant.IsolationType
		moved  bool
	}{
		{"barrier tenant", homes, homeTenant, tenant.IsolationBarrier, true},
		{"no tenant homes", newVolumePooledRegistry(t), homeTenant, tenant.IsolationBarrier, false},
		{"no barrier registry", nil, homeTenant, tenant.IsolationBarrier, false},
		{"volume tenant", homes, homeTenant, tenant.IsolationVolume, false},
		{"system tenant", homes, "system", tenant.IsolationBarrier, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRESTRegistry(newFilledRegistry(), tc.reg, "system")
			own := service.NewCollectionService(newMockKVService())
			view := r.homeCollections(&DatabaseServices{Collection: own}, tc.tenant, "orders", tc.mode, databaseFence{})
			if moved := view.Collection != service.CollectionServicer(own); moved != tc.moved {
				t.Errorf("moved to the home = %v, want %v", moved, tc.moved)
			}
		})
	}
}
