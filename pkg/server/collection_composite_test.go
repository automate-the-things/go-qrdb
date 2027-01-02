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
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// recordingIndexService is an IndexServicer that records the index names it is
// asked to create, so a test can tell whether a collection service was built
// WITH an index or without one.
type recordingIndexService struct {
	service.IndexServicer
	created []string
	configs []index.IndexConfig
}

// CreateIndex records the name and the config -- the config carries the
// declared KeyPrefix, which is half of the scope the engine maintains the
// index under -- and succeeds.
func (r *recordingIndexService) CreateIndex(_ context.Context, name, _ string, cfg index.IndexConfig) error {
	r.created = append(r.created, name)
	r.configs = append(r.configs, cfg)
	return nil
}

// DropIndex succeeds without recording; teardown is not what these tests
// measure.
func (r *recordingIndexService) DropIndex(_ context.Context, _ string) error { return nil }

// DropOwnedIndex answers as DropIndex does: this double records no
// ownership, and no test that uses it exercises an owner-checked drop.
func (r *recordingIndexService) DropOwnedIndex(ctx context.Context, name, _ string) error {
	return r.DropIndex(ctx, name)
}

// TestBuildCompositeCollectionServiceRefusesABundleWithNoKV holds the fail
// path: a bundle with no KV servicer has no document store, so there is
// nothing to build a collection over and the builder must say so rather than
// return a service that dereferences nil on first use.
func TestBuildCompositeCollectionServiceRefusesABundleWithNoKV(t *testing.T) {
	if svc := buildCompositeCollectionService(&DatabaseServices{}, nil); svc != nil {
		t.Fatalf("expected nil for a bundle with no KV, got %T", svc)
	}
	if svc := buildCompositeCollectionService(&DatabaseServices{Index: &recordingIndexService{}}, nil); svc != nil {
		t.Fatalf("expected nil for an index-only bundle, got %T", svc)
	}
}

// TestBuildCompositeCollectionServiceBuildsOverWhatTheBundleHas covers the
// two shapes the builder serves rather than refuses. A bundle with KV alone
// yields a collection service with no secondary-index maintenance; a bundle
// that also carries an index yields one that creates the collection's declared
// indexes. The difference is observable, so it is asserted rather than assumed.
func TestBuildCompositeCollectionServiceBuildsOverWhatTheBundleHas(t *testing.T) {
	ctx := context.Background()
	req := &service.CreateCollectionRequest{
		Database: "appdb",
		Name:     "users",
		Indexes:  []service.IndexDefinition{{FieldName: "email"}},
	}

	t.Run("kv only", func(t *testing.T) {
		svc := buildCompositeCollectionService(&DatabaseServices{KV: newMockKVService()}, nil)
		if svc == nil {
			t.Fatal("expected a collection service")
		}
		// Without an index servicer the declared index cannot be built, and
		// the create refuses it rather than recording an index that would
		// never exist; a collection without indexes is served.
		var invalid *service.CollectionInvalidIndexError
		if _, err := svc.CreateCollection(ctx, req); !errors.As(err, &invalid) {
			t.Fatalf("CreateCollection with an index on a KV-only bundle: %v", err)
		}
		plain := &service.CreateCollectionRequest{Database: "appdb", Name: "users"}
		if _, err := svc.CreateCollection(ctx, plain); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		if _, err := svc.GetCollectionInfo(ctx, "appdb", "users"); err != nil {
			t.Fatalf("GetCollectionInfo: %v", err)
		}
	})

	t.Run("kv and index", func(t *testing.T) {
		idx := &recordingIndexService{}
		svc := buildCompositeCollectionService(&DatabaseServices{KV: newMockKVService(), Index: idx}, nil)
		if svc == nil {
			t.Fatal("expected a collection service")
		}
		if _, err := svc.CreateCollection(ctx, req); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		want := []string{"appdb.users.email"}
		if len(idx.created) != len(want) || idx.created[0] != want[0] {
			t.Fatalf("indexes created = %v, want %v -- the bundle's index servicer was not wired", idx.created, want)
		}
	})
}

// TestCompositeCollectionCacheReturnsTheSameServicePerScope is the property
// the cache exists for. A CollectionService owns the per-collection,
// process-local increment ID generators, and applyComposite runs on EVERY
// resolve -- so a service rebuilt per call would restart those counters per
// REQUEST. The identity check is the cheapest true statement of that.
func TestCompositeCollectionCacheReturnsTheSameServicePerScope(t *testing.T) {
	c := newCompositeCollectionCache()
	kv := newMockKVService()
	src := &DatabaseServices{KV: kv}

	first := c.getOrBuild(src, src, "tenant-a", "appdb", service.WriteGuard{})
	second := c.getOrBuild(src, src, "tenant-a", "appdb", service.WriteGuard{})
	if first == nil {
		t.Fatal("expected a collection service")
	}
	if first != second {
		t.Fatal("cache returned a different service for the same (bundle, prefix)")
	}

	other := c.getOrBuild(src, src, "tenant-b", "appdb", service.WriteGuard{})
	if other == first {
		t.Fatal("cache returned the same service for two different tenants")
	}
}

// TestCompositeCollectionCacheRebuildsWhenTheBundleIsReplaced covers the
// invalidation guard. A database dropped and recreated yields a NEW
// *DatabaseServices under the same name; continuing to serve a collection
// service built over the previous, closed engines would be a use-after-close.
func TestCompositeCollectionCacheRebuildsWhenTheBundleIsReplaced(t *testing.T) {
	c := newCompositeCollectionCache()

	first := c.getOrBuild(&DatabaseServices{KV: newMockKVService()}, &DatabaseServices{KV: newMockKVService()}, "tenant-a", "appdb", service.WriteGuard{})
	replacement := &DatabaseServices{KV: newMockKVService()}
	second := c.getOrBuild(replacement, replacement, "tenant-a", "appdb", service.WriteGuard{})

	if first == second {
		t.Fatal("cache kept serving the collection service of a replaced bundle")
	}
	if third := c.getOrBuild(replacement, replacement, "tenant-a", "appdb", service.WriteGuard{}); third != second {
		t.Fatal("cache did not settle on the replacement")
	}
}

// TestCompositeCollectionCacheCachesTheAbsentCase pins that a bundle with no
// collection surface does not re-enter the builder on every request. Without
// it the nil result would look like a cache miss forever.
func TestCompositeCollectionCacheCachesTheAbsentCase(t *testing.T) {
	c := newCompositeCollectionCache()
	src := &DatabaseServices{}
	prefix := tenant.ComposeNamespace("tenant-a", "appdb")

	if svc := c.getOrBuild(src, src, "tenant-a", "appdb", service.WriteGuard{}); svc != nil {
		t.Fatalf("expected nil for a bundle with no KV, got %T", svc)
	}
	c.mu.RLock()
	entry, ok := c.entries[prefix]
	c.mu.RUnlock()
	if !ok {
		t.Fatal("the absent case was not cached")
	}
	if entry.src != weak.Make(src) || entry.svc != nil {
		t.Fatalf("unexpected cache entry %#v", entry)
	}
}

// TestApplyCompositeReusesOneCollectionServicePerScope is the same statement
// through the caller that matters: two resolutions of the same (tenant,
// database) pair must hand back one collection service, not two.
func TestApplyCompositeReusesOneCollectionServicePerScope(t *testing.T) {
	_, svcs := sharedCollectionStore()
	dbReg := NewDatabaseServiceRegistry("appdb")
	dbReg.Register("appdb", svcs)
	reg := NewRESTServiceRegistry(dbReg, nil, tenantid.System).(*restServiceRegistry)

	first, err := reg.CollectionService("tenant-a", "appdb")
	if err != nil {
		t.Fatal(err)
	}
	second, err := reg.CollectionService("tenant-a", "appdb")
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatal("two resolutions of the same scope returned different collection services")
	}
}

// TestCompositeCollectionCacheNilReceiverStillNamespaces covers the
// constructed-by-literal shape: this package's tests build a
// restServiceRegistry directly, so a nil cache must still hand back a
// collection service over the NAMESPACED engines. Returning nil there would
// silently disable the collection surface; panicking would take the whole
// resolve down.
func TestCompositeCollectionCacheNilReceiverStillNamespaces(t *testing.T) {
	var c *compositeCollectionCache
	kv := newMockKVService()
	src := &DatabaseServices{KV: kv}

	svc := c.getOrBuild(src, src, "tenant-a", "appdb", service.WriteGuard{})
	if svc == nil {
		t.Fatal("a nil cache must still build a collection service")
	}
	if _, err := svc.CreateCollection(context.Background(), &service.CreateCollectionRequest{
		Database: "appdb", Name: "users",
	}); err != nil {
		t.Fatalf("CreateCollection through the uncached service: %v", err)
	}
	if _, ok := kv.store["__sys:collections/appdb/users"]; !ok {
		t.Fatalf("expected the bare metadata key from an unwrapped KV, got %v", storeKeys(kv))
	}
}

// TestApplyCompositeNamespacesWithoutTheConstructor is the same statement at
// the caller, over a registry built as a struct literal rather than through
// NewRESTServiceRegistry: the composite collection service must still write
// inside the tenant's namespace.
func TestApplyCompositeNamespacesWithoutTheConstructor(t *testing.T) {
	kv, svcs := sharedCollectionStore()
	reg := &restServiceRegistry{dbReg: NewDatabaseServiceRegistry("appdb")}

	out := reg.applyComposite(svcs, "tenant-a", "appdb", databaseFence{})
	if _, err := out.Collection.CreateCollection(context.Background(), &service.CreateCollectionRequest{
		Database: "appdb", Name: "users",
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, ok := kv.store["tenant-a/appdb/__sys:collections/appdb/users"]; !ok {
		t.Fatalf("metadata key was not namespaced; keys = %v", storeKeys(kv))
	}
}

// TestCompositeCollectionCacheIsSafeForConcurrentUse drives the double-checked
// lock from many goroutines at once. Two things are asserted and neither is
// incidental: every caller gets the SAME service (a racing builder that won
// twice would hand two callers two independent sets of increment ID
// generators), and the run is clean under -race, which is the only way the
// second, write-locked identity check is reached at all.
func TestCompositeCollectionCacheIsSafeForConcurrentUse(t *testing.T) {
	c := newCompositeCollectionCache()
	src := &DatabaseServices{KV: newMockKVService()}

	const goroutines = 32
	results := make(chan service.CollectionServicer, goroutines)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results <- c.getOrBuild(src, src, "tenant-a", "appdb", service.WriteGuard{})
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	var first service.CollectionServicer
	for got := range results {
		if got == nil {
			t.Fatal("a concurrent caller got no collection service")
		}
		if first == nil {
			first = got
			continue
		}
		if got != first {
			t.Fatal("concurrent callers got different collection services for one scope")
		}
	}
}

// usageTenantStore is fakeTenantStore with the usage read the meter's checker
// makes.
type usageTenantStore struct{ *fakeTenantStore }

func (s usageTenantStore) GetQuotaUsage(ctx context.Context, id string, r quota.Resource) (int64, error) {
	q, err := s.Quotas(ctx, id)
	if err != nil {
		return 0, err
	}
	return q.CurrentUsage(r)
}

// TestCollectionQuota_DedicatedRaftShard: a shard attached before any registry
// exists holds its tenant's limit once the registry binds the meter.
func TestCollectionQuota_DedicatedRaftShard(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	ctx := tenant.WithTenantID(context.Background(), "rq")
	dataRoot, _ := registerVolumeTenant(t, reg, "rq")
	src.add("rq", "app", 1000, dataRoot)
	if err := f.Attach(ctx, "rq", "app"); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	store := newFakeTenantStore()
	store.add(&tenant.TenantInfo{ID: "rq", IsolationType: tenant.IsolationRaft, Quotas: &quota.Quotas{MaxCollections: 1}})
	rr := newRESTRegistry(NewDatabaseServiceRegistry("system"), reg, tenantid.System,
		WithTenantServicer(usageTenantStore{store}), withRaftBackendFactory(f))
	rr.catalog = raftCatalogStub{tenantID: "rq", db: "app"}

	svc, err := rr.CollectionService("rq", "app")
	if err != nil {
		t.Fatalf("CollectionService: %v", err)
	}
	create := func(name string) error {
		_, err := svc.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "app", Name: name})
		return err
	}
	if err := create("one"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if exceeded, ok := errors.AsType[*quota.ExceededError](create("two")); !ok || exceeded.Resource != quota.ResourceCollections {
		t.Fatal("a create past the limit was not refused with the quota error")
	}
	if err := svc.DropCollection(ctx, &service.DropCollectionRequest{Database: "app", Name: "one"}); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if err := create("two"); err != nil {
		t.Fatalf("create after the drop: %v", err)
	}
}

// countingTenantStore is usageTenantStore with the counting swap of the tenant
// service: a count raises the recorded usage and never lowers it.
type countingTenantStore struct{ usageTenantStore }

func (s countingTenantStore) CountQuotaUsage(ctx context.Context, id string, r quota.Resource, count func(context.Context) (int64, error)) error {
	held, err := count(ctx)
	if err != nil {
		return err
	}
	used, err := s.GetQuotaUsage(ctx, id, r)
	if err != nil || held <= used {
		return err
	}
	_, err = s.SetQuotaUsage(ctx, id, r, held)
	return err
}

// newCountingTenantStore holds the tenant "acme" to maxCollections.
func newCountingTenantStore(maxCollections int64) countingTenantStore {
	store := newFakeTenantStore()
	store.add(&tenant.TenantInfo{ID: "acme", Quotas: &quota.Quotas{MaxCollections: maxCollections}})
	return countingTenantStore{usageTenantStore{store}}
}

// wantCollectionUsage fails unless acme's recorded usage is want.
func wantCollectionUsage(t *testing.T, store countingTenantStore, want int64) {
	t.Helper()
	if used, err := store.GetQuotaUsage(context.Background(), "acme", quota.ResourceCollections); err != nil || used != want {
		t.Fatalf("recorded usage = %d, %v; want %d", used, err, want)
	}
}

// holding is a held count that always answers n.
func holding(n int64) func(context.Context, string) (int64, error) {
	return func(context.Context, string) (int64, error) { return n, nil }
}

var errCollectionStore = errors.New("store unreadable")

// unlistableKV is a store whose keys cannot be listed.
type unlistableKV struct{ *mockKVService }

func (unlistableKV) ListAll(context.Context, string) ([]string, error) {
	return nil, errCollectionStore
}

// TestNewCollectionMeter_CountsOnlyUnderALimit: a tenant without a limit is
// not counted, and one whose limit cannot be read is an error, whether the
// tenant service serves quotas itself or only through its records.
func TestNewCollectionMeter_CountsOnlyUnderALimit(t *testing.T) {
	if m := newCollectionMeter(nil, holding(1)); m != nil {
		t.Fatal("a meter was built without a tenant service")
	}
	ctx := context.Background()
	recordsOnly := func(limit int64) tenant.TenantServicer {
		return struct{ tenant.TenantServicer }{newCountingTenantStore(limit)}
	}
	for name, tc := range map[string]struct {
		svc  tenant.TenantServicer
		want int64
	}{
		"limit":                  {newCountingTenantStore(9), 7},
		"unlimited":              {newCountingTenantStore(-1), 0},
		"no limit set":           {newCountingTenantStore(0), 0},
		"limit in the record":    {recordsOnly(9), 7},
		"no limit in the record": {recordsOnly(-1), 0},
	} {
		t.Run(name, func(t *testing.T) {
			if n, err := newCollectionMeter(tc.svc, holding(7)).count(ctx, "acme"); err != nil || n != tc.want {
				t.Fatalf("count = %d, %v; want %d", n, err, tc.want)
			}
		})
	}
	m := newCollectionMeter(recordsOnly(9), holding(7))
	if _, err := m.count(ctx, "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("count of an unknown tenant = %v, want ErrTenantNotFound", err)
	}
	if err := m.checker.Check(ctx, "ghost", quota.ResourceCollections); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("check of an unknown tenant = %v, want ErrTenantNotFound", err)
	}
}

// TestCollectionMeter_Raise: the usage is raised to what is held, and a tenant
// service that cannot count leaves it alone.
func TestCollectionMeter_Raise(t *testing.T) {
	store := newCountingTenantStore(9)
	ctx := context.Background()
	if err := newCollectionMeter(store.usageTenantStore, holding(7)).raise(ctx, "acme"); err != nil {
		t.Fatalf("raise without a counter: %v", err)
	}
	wantCollectionUsage(t, store, 0)
	if err := newCollectionMeter(store, holding(7)).raise(ctx, "acme"); err != nil {
		t.Fatalf("raise: %v", err)
	}
	wantCollectionUsage(t, store, 7)
}

// TestLateCollectionMeter_EnforcesOnceBound: a service built before the meter
// exists creates freely, then meets the limit, counting what it already made.
func TestLateCollectionMeter_EnforcesOnceBound(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	var late lateCollectionMeter
	svc := service.NewCollectionService(newMockKVService())
	late.apply(svc)
	create := func(name string) error {
		_, err := svc.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "app", Name: name})
		return err
	}
	drop := func(name string) error {
		return svc.DropCollection(ctx, &service.DropCollectionRequest{Database: "app", Name: name})
	}
	usage := func() int64 {
		t.Helper()
		n, err := late.Usage(ctx, "acme", quota.ResourceCollections)
		if err != nil {
			t.Fatalf("Usage: %v", err)
		}
		return n
	}
	late.bind(nil)
	for _, name := range []string{"one", "two", "three"} {
		if err := create(name); err != nil {
			t.Fatalf("create %s before the meter is bound: %v", name, err)
		}
	}
	if err := drop("three"); err != nil {
		t.Fatalf("drop before the meter is bound: %v", err)
	}
	if n, err := late.count(ctx, "acme"); err != nil || n != 0 || usage() != 0 {
		t.Fatalf("unbound count = %d, %v and usage = %d; want none", n, err, usage())
	}

	store := newCountingTenantStore(2)
	late.bind(newCollectionMeter(store, holding(2)))
	late.bind(newCollectionMeter(newCountingTenantStore(-1), holding(0)))
	if _, ok := errors.AsType[*quota.ExceededError](create("three")); !ok {
		t.Fatal("a create past the bound limit was not refused with the quota error")
	}
	if n, err := late.count(ctx, "acme"); err != nil || n != 2 || usage() != 2 {
		t.Fatalf("bound count = %d, %v and usage = %d; want 2", n, err, usage())
	}
	if err := drop("one"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	wantCollectionUsage(t, store, 1)
}

// TestCountTenantCollections counts a tenant's databases once each: those the
// catalog records and the ones that exist without a record. A database being
// dropped, another tenant's collections and other keys count none.
func TestCountTenantCollections(t *testing.T) {
	dir := t.TempDir()
	mgr := databasetest.NewManager(nil, dir)
	t.Cleanup(func() { _ = mgr.Close() })
	for _, name := range []string{"app", "old"} {
		db, err := mgr.Create(database.DatabaseConfig{Name: name, TenantID: "acme", Backend: database.BackendMemory})
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if name == "old" {
			fenceDropping(t, dir, db)
		}
	}
	svcs := newFilledServices("default")
	kv := newMockKVService()
	svcs.KV = kv
	for _, key := range []string{
		tenant.ComposeNamespace("acme", "app") + collectionMetadataRoot + "app/one",
		tenant.ComposeNamespace("acme", "app") + collectionMetadataRoot + "app/two",
		tenant.ComposeNamespace("acme", "app") + "__col:app:one/doc",
		tenant.ComposeNamespace("acme", "default") + collectionMetadataRoot + "default/three",
		tenant.ComposeNamespace("acme", "old") + collectionMetadataRoot + "old/four",
		tenant.ComposeNamespace("globex", "default") + collectionMetadataRoot + "default/five",
	} {
		kv.store[key] = []byte("{}")
	}
	dbReg := NewDatabaseServiceRegistry("default")
	dbReg.Register("default", svcs)
	rr := newRESTRegistry(dbReg, nil, tenantid.System, WithRegistryDatabaseManager(mgr))
	ctx := context.Background()
	if n, err := rr.countTenantCollections(ctx, "acme"); err != nil || n != 3 {
		t.Fatalf("count = %d, %v; want 3", n, err)
	}
	// A recorded database that is registered too is counted once.
	dbReg.Register("app", svcs)
	if n, err := rr.countTenantCollections(ctx, "acme"); err != nil || n != 3 {
		t.Fatalf("count with app registered = %d, %v; want 3", n, err)
	}

	svcs.KV = nil
	if n, err := rr.countTenantCollections(ctx, "acme"); err != nil || n != 0 {
		t.Fatalf("count without a key-value engine = %d, %v; want 0", n, err)
	}

	svcs.KV = unlistableKV{kv}
	_, err := rr.countTenantCollections(ctx, "acme")
	refused, ok := errors.AsType[*collectionCountError](err)
	if !ok || refused.TenantID != "acme" || refused.Database != "app" || !errors.Is(err, errCollectionStore) {
		t.Fatalf("count over an unreadable store = %v, want a *collectionCountError naming app and its cause", err)
	}
	if !strings.Contains(err.Error(), `"app"`) {
		t.Fatalf("error %q does not name the database", err)
	}

	bare := newRESTRegistry(dbReg, nil, tenantid.System)
	if _, err := bare.countTenantCollections(ctx, "acme"); !errors.Is(err, errCollectionStore) {
		t.Fatalf("count over an unreadable unrecorded database = %v, want its cause", err)
	}
}

// TestCountDatabaseCollections_UnresolvedDatabase: a database the catalog
// still records but that does not resolve cannot be counted; one with no
// record holds nothing.
func TestCountDatabaseCollections_UnresolvedDatabase(t *testing.T) {
	f, reg, _ := newRaftFactory(t)
	registerVolumeTenant(t, reg, "rq")
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.Create(database.DatabaseConfig{Name: "app", TenantID: "rq", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("create: %v", err)
	}
	store := newFakeTenantStore()
	store.add(&tenant.TenantInfo{ID: "rq", IsolationType: tenant.IsolationRaft, Quotas: &quota.Quotas{MaxCollections: 1}})
	rr := newRESTRegistry(NewDatabaseServiceRegistry("system"), reg, tenantid.System,
		WithTenantServicer(usageTenantStore{store}), withRaftBackendFactory(f), WithRegistryDatabaseManager(mgr))
	ctx := context.Background()
	if _, err := rr.countDatabaseCollections(ctx, "rq", "app", true); err == nil {
		t.Fatal("a recorded database that does not resolve was counted")
	} else if _, ok := errors.AsType[*rest.DatabaseNotFoundError](err); !ok {
		t.Fatalf("count = %v (%T), want *rest.DatabaseNotFoundError", err, err)
	}
	for _, recorded := range []bool{true, false} {
		if n, err := rr.countDatabaseCollections(ctx, "rq", "gone", recorded); err != nil || n != 0 {
			t.Fatalf("count of a database with no record (recorded=%t) = %d, %v; want 0", recorded, n, err)
		}
	}
	_, err := rr.countDatabaseCollections(ctx, "ghost", "app", false)
	if _, ok := errors.AsType[*service.TenantNotFoundError](err); !ok {
		t.Fatalf("count for an unknown tenant = %v (%T), want *service.TenantNotFoundError", err, err)
	}
}

// TestCountTenantCollections_DatabaseOnOtherNodes: a database whose replicas
// are all on other nodes does not refuse the tenant's creates on this one. Its
// collections hold their slots through the tenant's usage record, which the
// nodes that serve it reserved them in. Nor does the unnamed default database,
// which has no placement.
func TestCountTenantCollections_DatabaseOnOtherNodes(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "rt")
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "rt")
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	placements := newPlacementStore(t)
	for shardID, at := range map[uint64]struct{ db, node string }{
		5090: {"app", sharedHostRaftAddr},
		5091: {"orders", "elsewhere:1"},
	} {
		if _, err := mgr.Create(database.DatabaseConfig{Name: at.db, TenantID: "rt", Backend: database.BackendMemory}); err != nil {
			t.Fatalf("create %s: %v", at.db, err)
		}
		if err := placements.Put(ctx, &placement.Placement{
			TenantID: "rt", Database: at.db, ShardID: shardID, RF: 1, LeaderReplicaID: 1,
			Replicas: []placement.Replica{{ReplicaID: 1, NodeID: at.node, RaftAddr: at.node}},
		}); err != nil {
			t.Fatalf("place %s: %v", at.db, err)
		}
	}
	f := newPlacementRaftFactory(t, placements, sharedHostRaftAddr, reg)
	tenants := newFakeTenantStore()
	tenants.add(&tenant.TenantInfo{ID: "rt", IsolationType: tenant.IsolationRaft, Quotas: &quota.Quotas{MaxCollections: 2}})
	store := countingTenantStore{usageTenantStore{tenants}}
	rr := newRESTRegistry(NewDatabaseServiceRegistry("system"), reg, tenantid.System,
		WithTenantServicer(store), withRaftBackendFactory(f), WithRegistryDatabaseManager(mgr))

	// The other node's create in orders.
	if _, err := store.IncrementQuotaUsage(ctx, "rt", quota.ResourceCollections, 1); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	svc, err := rr.CollectionService("rt", "app")
	if err != nil {
		t.Fatalf("CollectionService: %v", err)
	}
	if _, err := svc.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "app", Name: "one"}); err != nil {
		t.Fatalf("create beside a database on another node: %v", err)
	}
	if n, err := rr.countTenantCollections(ctx, "rt"); err != nil || n != 1 {
		t.Fatalf("count = %d, %v; want the 1 collection this node holds", n, err)
	}
	_, err = svc.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "app", Name: "two"})
	if exceeded, ok := errors.AsType[*quota.ExceededError](err); !ok || exceeded.Current != 2 {
		t.Fatalf("create past the limit = %v, want a *quota.ExceededError at 2 collections, the other node's included", err)
	}
}

// dropHookStub is the next hook of a drop: it records that its release ran.
type dropHookStub struct{ released *bool }

func (h dropHookStub) PrepareDrop(context.Context, string, string) service.DropFencedStep {
	return func(context.Context) func(context.Context) {
		return func(context.Context) { *h.released = true }
	}
}

// TestCollectionDropRelease: a drop gives back the slots of the collections in
// the database, once it is done. One that cannot be counted gives none back,
// and the next hook's release runs in every case.
func TestCollectionDropRelease(t *testing.T) {
	two := newMockKVService()
	two.store[collectionMetadataRoot+"app/one"] = []byte("{}")
	two.store[collectionMetadataRoot+"app/two"] = []byte("{}")
	for name, tc := range map[string]struct {
		tenantID string
		noMeter  bool
		kv       service.KVServicer
		kvErr    error
		counted  int64 // usage once the drop is prepared
		after    int64
	}{
		"two collections":     {tenantID: "acme", kv: two, counted: 5, after: 3},
		"no collections":      {tenantID: "acme", kv: newMockKVService(), counted: 5, after: 5},
		"unreadable store":    {tenantID: "acme", kv: unlistableKV{two}, counted: 5, after: 5},
		"unresolved database": {tenantID: "acme", kvErr: errCollectionStore, counted: 0, after: 0},
		"system tenant":       {tenantID: tenantid.System, kv: two, counted: 0, after: 0},
		"no meter":            {tenantID: "acme", noMeter: true, kv: two, counted: 0, after: 0},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := newCountingTenantStore(9)
			store.add(&tenant.TenantInfo{ID: tenantid.System, Quotas: &quota.Quotas{MaxCollections: 9}})
			var released bool
			hook := collectionDropRelease{
				meter:   newCollectionMeter(store, holding(5)),
				records: func(string, string) (collectionRecords, error) { return tc.kv, tc.kvErr },
				next:    dropHookStub{&released},
			}
			if tc.noMeter {
				hook.meter = nil
			}
			step := hook.PrepareDrop(ctx, tc.tenantID, "app")
			wantCollectionUsage(t, store, tc.counted)
			release := step(ctx)
			wantCollectionUsage(t, store, tc.counted)
			release(ctx)
			wantCollectionUsage(t, store, tc.after)
			if used, err := store.GetQuotaUsage(ctx, tenantid.System, quota.ResourceCollections); err != nil || used != 0 {
				t.Fatalf("the system tenant's usage = %d, %v; want 0", used, err)
			}
			if !released {
				t.Fatal("the next hook's release did not run")
			}
		})
	}

	t.Run("no next hook", func(t *testing.T) {
		ctx := context.Background()
		store := newCountingTenantStore(9)
		hook := collectionDropRelease{
			meter:   newCollectionMeter(store, holding(5)),
			records: func(string, string) (collectionRecords, error) { return two, nil },
		}
		hook.PrepareDrop(ctx, "acme", "app")(ctx)(ctx)
		wantCollectionUsage(t, store, 3)
	})
}

var errStoreRead = errors.New("store read failed")

// imageMVCC is a restorePricingMVCC whose keys have a current value and one
// at the restore's target revision. failOn names the reads that fail, as
// "now:<key>#<n>" or "then:<key>#<n>" for the n-th read of that key.
type imageMVCC struct {
	*restorePricingMVCC
	now, then map[string][]byte
	failOn    string
	reads     map[string]int
}

func (m *imageMVCC) read(when, key string, values map[string][]byte) (*service.KeyValue, error) {
	id := when + ":" + key
	m.reads[id]++
	if m.failOn == fmt.Sprintf("%s#%d", id, m.reads[id]) {
		return nil, errStoreRead
	}
	value, ok := values[key]
	if !ok {
		// Absence with no error is what a service without the typed
		// not-found error answers.
		return nil, nil
	}
	return &service.KeyValue{Key: []byte(key), Value: value}, nil
}

func (m *imageMVCC) GetRevision(_ context.Context, key string) (*service.KeyValue, error) {
	return m.read("now", key, m.now)
}

func (m *imageMVCC) GetAtRevision(_ context.Context, key string, _ int64) (*service.KeyValue, error) {
	return m.read("then", key, m.then)
}

const (
	imagePage = 512
	imageRev  = 5
	// imageBase is what the tenant stores before the restore.
	imageBase = 100_000
)

func imageMeta(t *testing.T, pages uint32) []byte {
	t.Helper()
	b, err := sqlitevfs.Meta{FormatVersion: sqlitevfs.FormatVersion, PageSize: imagePage, PageCount: pages}.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func imageMetaKey(t *testing.T, db string) string {
	t.Helper()
	key, err := sqlitevfs.MetaKey(db)
	if err != nil {
		t.Fatalf("MetaKey(%s): %v", db, err)
	}
	return string(key)
}

func imagePageKey(t *testing.T, n uint32) string {
	t.Helper()
	key, err := sqlitevfs.PageKey("app", n)
	if err != nil {
		t.Fatalf("PageKey(%d): %v", n, err)
	}
	return string(key)
}

// restoreUsage restores inner's plan and returns the tenant's usage after it.
func restoreUsage(t *testing.T, inner *imageMVCC) int64 {
	t.Helper()
	acct, _ := newTestAccountant(t, nil)
	acct.SetBase("acme", imageBase)
	svc := newQuotaMVCCService(inner, acct, "acme", 10*imageBase)
	if _, err := svc.RestoreToRevision(t.Context(), &service.RestoreRevisionRequest{Revision: imageRev, Prefix: "sqlite/"}); err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	return acct.Usage("acme") - imageBase
}

// A database whose pages can all be read is billed the net change of its
// restore. When any read of the pricing fails it is billed its whole image and
// credited nothing, so the restore never slips past the limit.
func TestQuotaMVCCService_UnreadableDatabaseIsBilledWhole(t *testing.T) {
	metaKey := imageMetaKey(t, "app")
	page := func(n uint32) string { return imagePageKey(t, n) }
	fill := func(b byte) []byte { return bytes.Repeat([]byte{b}, imagePage) }
	metaLen := int64(len(imageMeta(t, 3)))
	plan := []service.RestoreKeyChange{
		{Key: metaKey, Action: service.RestoreActionRevert, ToRevision: imageRev, ValueBytes: metaLen},
		{Key: page(1), Action: service.RestoreActionRevert, ToRevision: imageRev, ValueBytes: imagePage},
		{Key: page(2), Action: service.RestoreActionRevert, ToRevision: imageRev, ValueBytes: imagePage},
		{Key: page(3), Action: service.RestoreActionRevert, ToRevision: imageRev, ValueBytes: imagePage},
	}
	whole := metaLen + 3*imagePage

	for _, tc := range []struct {
		name, failOn string
		want         int64
	}{
		// Page 2 is rewritten in place, page 3 is absent on both sides and
		// page 4 is truncated.
		{"readable", "", -imagePage},
		{"target meta", "then:" + metaKey + "#1", whole},
		{"current meta", "now:" + metaKey + "#1", whole},
		{"replaced meta", "now:" + metaKey + "#2", whole},
		{"target page", "then:" + page(1) + "#1", whole},
		{"current page", "now:" + page(2) + "#1", whole},
		{"truncated page", "now:" + page(4) + "#1", whole},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := restoreUsage(t, &imageMVCC{
				restorePricingMVCC: newRestorePricingMVCC(plan),
				now:                map[string][]byte{metaKey: imageMeta(t, 4), page(1): fill('a'), page(2): fill('c'), page(4): fill('d')},
				then:               map[string][]byte{metaKey: imageMeta(t, 3), page(1): fill('a'), page(2): fill('b')},
				failOn:             tc.failOn,
				reads:              map[string]int{},
			})
			if got != tc.want {
				t.Fatalf("usage moved by %d, want %d", got, tc.want)
			}
		})
	}
}

// A restore to a revision before the database existed removes it: the bytes it
// held are credited, unless one of them cannot be read.
func TestQuotaMVCCService_RestoreRemovingADatabase(t *testing.T) {
	metaKey, page1 := imageMetaKey(t, "app"), imagePageKey(t, 1)
	metaLen := int64(len(imageMeta(t, 1)))
	remove := []service.RestoreKeyChange{{Key: metaKey, Action: service.RestoreActionDelete}}
	revert := []service.RestoreKeyChange{{Key: metaKey, Action: service.RestoreActionRevert, ToRevision: imageRev, ValueBytes: metaLen}}
	stored := map[string][]byte{metaKey: imageMeta(t, 1), page1: bytes.Repeat([]byte{'a'}, imagePage)}

	for _, tc := range []struct {
		name   string
		plan   []service.RestoreKeyChange
		now    map[string][]byte
		failOn string
		want   int64
	}{
		{"removed", remove, stored, "", -(metaLen + imagePage)},
		{"removed, target unreadable", remove, stored, "then:" + metaKey + "#1", 0},
		{"removed, meta unreadable", remove, stored, "now:" + metaKey + "#2", 0},
		{"removed, page unreadable", remove, stored, "now:" + page1 + "#1", 0},
		{"reverted to nothing", revert, stored, "", -(metaLen + imagePage)},
		{"reverted to nothing, page unreadable", revert, stored, "now:" + page1 + "#1", metaLen},
		{"absent on both sides", revert, nil, "", 0},
		{"current meta corrupt", revert, map[string][]byte{metaKey: []byte("x")}, "", metaLen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := restoreUsage(t, &imageMVCC{
				restorePricingMVCC: newRestorePricingMVCC(tc.plan), now: tc.now, failOn: tc.failOn, reads: map[string]int{},
			})
			if got != tc.want {
				t.Fatalf("usage moved by %d, want %d", got, tc.want)
			}
		})
	}
}

// A database whose restore conflicted removed nothing, so nothing is credited
// for it and its share of the reservation is given back.
func TestQuotaMVCCService_ConflictedDatabaseIsNotCredited(t *testing.T) {
	metaKey, page1 := imageMetaKey(t, "app"), imagePageKey(t, 1)
	inner := newRestorePricingMVCC([]service.RestoreKeyChange{{Key: metaKey, Action: service.RestoreActionDelete}})
	inner.conflicts = inner.plan
	got := restoreUsage(t, &imageMVCC{
		restorePricingMVCC: inner,
		now:                map[string][]byte{metaKey: imageMeta(t, 1), page1: make([]byte, imagePage)},
		reads:              map[string]int{},
	})
	if got != 0 {
		t.Fatalf("usage moved by %d, want 0", got)
	}
}

func TestQuotaMVCCService_LeasedPutWithModeRefusedOverLimit(t *testing.T) {
	acct, _ := newTestAccountant(t, nil)
	inner := newMVCCRec()
	svc := newQuotaMVCCService(inner, acct, "acme", 3)
	_, err := svc.PutWithLeaseAndMode(t.Context(), "k", []byte("four"), 1, writemode.Sync)
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) {
		t.Fatalf("PutWithLeaseAndMode over the limit = %v, want quota.ExceededError", err)
	}
	if inner.lastKey != "" {
		t.Fatalf("the refused put of %q reached the store", inner.lastKey)
	}
}

// scriptedMeta is the KV the SQLite gate reads meta records through. get
// answers the n-th read of a key; a nil get holds no record.
type scriptedMeta struct {
	sqlitevfs.ServiceKV
	revErr error
	get    func(key string, n int) (*service.KeyValue, error)
	reads  map[string]int
}

func (k *scriptedMeta) CurrentRevision(context.Context) (int64, error) { return 5, k.revErr }

func (k *scriptedMeta) GetAtRevision(_ context.Context, key string, _ int64) (*service.KeyValue, error) {
	if k.get == nil {
		return nil, nil
	}
	if k.reads == nil {
		k.reads = map[string]int{}
	}
	k.reads[key]++
	return k.get(key, k.reads[key])
}

// scriptedBackend is the page-store side of the gate.
type scriptedBackend struct {
	sqlitevfs.Backend
	found          bool
	revErr, getErr error
	gets           int
}

func (b *scriptedBackend) Revision(context.Context) (int64, error) { return 5, b.revErr }

func (b *scriptedBackend) GetAt(context.Context, []byte, int64) ([]byte, bool, error) {
	b.gets++
	return nil, b.found, b.getErr
}

// liveMeta answers every read of db's meta record with a live record whose
// create revision createRev gives, and holds no other record.
func liveMeta(t *testing.T, db string, createRev func(n int) int64) *scriptedMeta {
	t.Helper()
	metaKey := imageMetaKey(t, db)
	return &scriptedMeta{get: func(key string, n int) (*service.KeyValue, error) {
		if key != metaKey {
			return nil, nil
		}
		return &service.KeyValue{Key: []byte(key), CreateRevision: createRev(n)}, nil
	}}
}

func metaPut(t *testing.T, db string) service.Op {
	t.Helper()
	return service.Op{Type: service.OpPut, Key: []byte(imageMetaKey(t, db)), Value: []byte("m")}
}

// execScript answers a gate's executions in turn, repeating the last one.
type execScript struct {
	answers []bool // Succeeded of each response
	calls   int
}

func (e *execScript) exec(_ []service.Compare, _, _ []service.Op) (*service.TransactionResponse, error) {
	ok := e.answers[e.calls%len(e.answers)]
	e.calls++
	return &service.TransactionResponse{Succeeded: ok, Revision: 9}, nil
}

func wantSlots(t *testing.T, fakes *admitFakes, want int64) {
	t.Helper()
	if got, _ := fakes.counts(); got != want {
		t.Fatalf("sqlite_databases usage = %d, want %d", got, want)
	}
}

// A write whose database cannot be looked up is refused before it is
// proposed, and holds no slot.
func TestSQLiteAdmitGate_UnreadableMetaRefusesTheWrite(t *testing.T) {
	for name, gate := range map[string]*sqliteAdmitGate{
		"revision": {kv: &scriptedMeta{revErr: errStoreRead}, backend: &scriptedBackend{}},
		"record": {kv: &scriptedMeta{get: func(string, int) (*service.KeyValue, error) { return nil, errStoreRead }},
			backend: &scriptedBackend{}},
		"backend revision": {backend: &scriptedBackend{revErr: errStoreRead, found: true}},
		"backend record":   {backend: &scriptedBackend{getErr: errStoreRead}},
	} {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true}
			gate.adm, gate.tenantID = fakes.admission(), lockTenantA
			script := &execScript{answers: []bool{true}}
			_, err := gate.run(t.Context(), nil, []service.Op{metaPut(t, "app")}, nil, script.exec)
			if !errors.Is(err, errStoreRead) || !errors.Is(err, service.ErrNotStored) {
				t.Fatalf("run = %v, want the read error, marked not stored", err)
			}
			if script.calls != 0 {
				t.Fatal("the refused write was proposed")
			}
			wantSlots(t, fakes, 0)
		})
	}
}

// Two puts of one new meta record in a transaction create one database.
func TestSQLiteAdmitGate_RepeatedPutTakesOneSlot(t *testing.T) {
	for name, kv := range map[string]sqlitevfs.ServiceKV{"kv": &scriptedMeta{}, "backend": nil} {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 1}
			backend := &scriptedBackend{}
			gate := &sqliteAdmitGate{adm: fakes.admission(), tenantID: lockTenantA, backend: backend, kv: kv}
			ops := []service.Op{metaPut(t, "app"), metaPut(t, "app")}
			if _, err := gate.run(t.Context(), nil, ops, nil, (&execScript{answers: []bool{true}}).exec); err != nil {
				t.Fatalf("run: %v", err)
			}
			wantSlots(t, fakes, 1)
			if _, checks := fakes.counts(); checks != 2 {
				t.Fatalf("admission made %d checks, want 2 (entitlement and cap, once)", checks)
			}
		})
	}
}

// A write whose database, or whose compares, keep changing under it ends in a
// conflict after a bounded number of attempts, with no slot held.
func TestSQLiteAdmitGate_EndlessChangeIsAConflict(t *testing.T) {
	plain := []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: []byte("v")}}
	for _, tc := range []struct {
		name      string
		createRev func(n int) int64
		answers   []bool
		failure   []service.Op
		perTry    int
	}{
		{"database re-created", func(n int) int64 { return int64(n) }, []bool{false}, nil, 1},
		{"compares flip", func(int) int64 { return 3 }, []bool{false, true}, plain, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := []service.Op{metaPut(t, "app"), metaPut(t, "other")}
			fakes := &admitFakes{allowed: true}
			gate := &sqliteAdmitGate{adm: fakes.admission(), tenantID: lockTenantA, backend: &scriptedBackend{}, kv: liveMeta(t, "app", tc.createRev)}
			script := &execScript{answers: tc.answers}
			_, err := gate.run(t.Context(), nil, ops, tc.failure, script.exec)
			var conflict *service.CommandConflictError
			if !errors.As(err, &conflict) || !errors.Is(err, service.ErrNotStored) {
				t.Fatalf("run = %v, want a conflict marked not stored", err)
			}
			if want := sqliteAdmitAttempts * tc.perTry; script.calls != want {
				t.Fatalf("proposed %d times, want %d", script.calls, want)
			}
			wantSlots(t, fakes, 0)

			// A slot that cannot be given back stops the retries.
			gate.adm = &sqliteAdmission{ents: fakes, lim: fakes, usage: failingDecrement{fakes}}
			gate.kv = liveMeta(t, "app", tc.createRev)
			script = &execScript{answers: tc.answers}
			if _, err := gate.run(t.Context(), nil, ops, tc.failure, script.exec); !errors.Is(err, errRecordUsage) {
				t.Fatalf("run with a failing release = %v, want %v", err, errRecordUsage)
			}
			if script.calls != tc.perTry {
				t.Fatalf("proposed %d times after a failed release, want %d", script.calls, tc.perTry)
			}
		})
	}
}

// When the caller's compares fail and the fence cannot be read again, the
// write is refused; with the fence held and no failure branch, the answer is
// the failed transaction. Both give the slot of the other database back.
func TestSQLiteAdmitGate_FailedComparesReleaseTheSlot(t *testing.T) {
	ops := []service.Op{metaPut(t, "app"), metaPut(t, "other")}
	metaKey := imageMetaKey(t, "app")
	for name, rereadErr := range map[string]error{"fence held": nil, "fence unreadable": errStoreRead} {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true}
			kv := &scriptedMeta{get: func(key string, n int) (*service.KeyValue, error) {
				switch {
				case key != metaKey:
					return nil, nil
				case n == 2 && rereadErr != nil:
					return nil, rereadErr
				}
				return &service.KeyValue{CreateRevision: 3}, nil
			}}
			gate := &sqliteAdmitGate{adm: fakes.admission(), tenantID: lockTenantA, backend: &scriptedBackend{}, kv: kv}
			script := &execScript{answers: []bool{false}}
			resp, err := gate.run(t.Context(), nil, ops, nil, script.exec)
			if !errors.Is(err, rereadErr) {
				t.Fatalf("run = %v, want %v", err, rereadErr)
			}
			if rereadErr == nil && (resp == nil || resp.Succeeded) {
				t.Fatalf("response = %+v, want the failed transaction", resp)
			}
			if script.calls != 1 {
				t.Fatalf("proposed %d times, want 1", script.calls)
			}
			wantSlots(t, fakes, 0)
		})
	}
}

// A failure branch that puts a live database's meta record needs the
// entitlement, which the system tenant always has. One that deletes it needs
// none.
func TestSQLiteAdmitGate_FailureBranchNeedsTheEntitlement(t *testing.T) {
	success := []service.Op{metaPut(t, "app")}
	drop := service.Op{Type: service.OpDelete, Key: []byte(imageMetaKey(t, "app"))}
	for _, tc := range []struct {
		name, tenantID string
		failure        []service.Op
		want           error
		calls          int
	}{
		{"system tenant", tenantid.System, []service.Op{drop, metaPut(t, "app")}, nil, 2},
		{"no entitlement checker", lockTenantA, []service.Op{drop, metaPut(t, "app")}, sqlitevfs.ErrNilAdmissionChecker, 1},
		{"delete", lockTenantA, []service.Op{drop}, nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakes := &admitFakes{}
			gate := &sqliteAdmitGate{
				adm: &sqliteAdmission{lim: fakes, usage: fakes}, tenantID: tc.tenantID,
				backend: &scriptedBackend{found: true}, kv: liveMeta(t, "app", func(int) int64 { return 3 }),
			}
			script := &execScript{answers: []bool{false}}
			if _, err := gate.run(t.Context(), nil, success, tc.failure, script.exec); !errors.Is(err, tc.want) {
				t.Fatalf("run = %v, want %v", err, tc.want)
			}
			if script.calls != tc.calls {
				t.Fatalf("proposed %d times, want %d", script.calls, tc.calls)
			}
		})
	}
}

// A transaction service that proposed nothing holds no slot.
func TestSQLiteAdmitGate_NothingProposedReleasesTheSlot(t *testing.T) {
	fakes := &admitFakes{allowed: true}
	gate := &sqliteAdmitGate{adm: fakes.admission(), tenantID: lockTenantA, backend: &scriptedBackend{}, kv: &scriptedMeta{}}
	resp, err := gate.run(t.Context(), nil, []service.Op{metaPut(t, "app")}, nil,
		func([]service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
			return nil, nil
		})
	if resp != nil || err != nil {
		t.Fatalf("run = %+v, %v; want nothing", resp, err)
	}
	wantSlots(t, fakes, 0)
}

// A database dropped between admission and apply is created again by the
// write: it is counted from the state the write applied over, or, when that
// state cannot be read, from the one admission saw.
func TestSQLiteAdmitGate_RecreatedDatabaseIsCounted(t *testing.T) {
	ops := []service.Op{metaPut(t, "app"), metaPut(t, "app")}
	run := func(adm *sqliteAdmission, backend *scriptedBackend) error {
		gate := &sqliteAdmitGate{adm: adm, tenantID: lockTenantA, backend: backend, kv: liveMeta(t, "app", func(int) int64 { return 3 })}
		_, err := gate.run(t.Context(), nil, ops, nil, (&execScript{answers: []bool{true}}).exec)
		return err
	}

	fakes := &admitFakes{allowed: true}
	backend := &scriptedBackend{}
	if err := run(fakes.admission(), backend); err != nil {
		t.Fatalf("run: %v", err)
	}
	wantSlots(t, fakes, 1)
	if backend.gets != 1 {
		t.Fatalf("read the state before the write %d times, want 1", backend.gets)
	}

	fakes = &admitFakes{allowed: true}
	if err := run(fakes.admission(), &scriptedBackend{getErr: errStoreRead}); err != nil {
		t.Fatalf("run with an unreadable prior state: %v", err)
	}
	wantSlots(t, fakes, 0)

	err := run(&sqliteAdmission{ents: fakes, lim: fakes, usage: failingUsage{fakes}}, &scriptedBackend{})
	var committed *sqliteCommittedUsageError
	if !errors.As(err, &committed) || !errors.Is(err, errRecordUsage) || committed.Created != 1 {
		t.Fatalf("run with a failing recorder = %v, want a committed-usage error for one database", err)
	}
	if errors.Is(err, service.ErrNotStored) || !strings.Contains(err.Error(), "1 created") {
		t.Fatalf("error %q must say the write was committed", err)
	}
}

// modeTxn records the durability a transaction was forwarded with.
type modeTxn struct {
	service.TransactionServicer
	modes []writemode.Mode
}

func (m *modeTxn) ExecuteWithMode(_ context.Context, _ []service.Compare, _, _ []service.Op, mode writemode.Mode) (*service.TransactionResponse, error) {
	m.modes = append(m.modes, mode)
	return &service.TransactionResponse{Succeeded: true, Revision: 9}, nil
}

func TestSQLiteAdmitTxn_ExecuteWithModeIsGated(t *testing.T) {
	fakes := &admitFakes{allowed: true, max: 1}
	inner := &modeTxn{}
	txn := &sqliteAdmitTxn{TransactionServicer: inner, gate: &sqliteAdmitGate{
		adm: fakes.admission(), tenantID: lockTenantA, backend: &scriptedBackend{}, kv: &scriptedMeta{},
	}}
	mode := writemode.WALDurable
	if _, err := txn.ExecuteWithMode(t.Context(), nil, []service.Op{metaPut(t, "app")}, nil, mode); err != nil {
		t.Fatalf("ExecuteWithMode: %v", err)
	}
	wantSlots(t, fakes, 1)
	_, err := txn.ExecuteWithMode(t.Context(), nil, []service.Op{metaPut(t, "other")}, nil, mode)
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) {
		t.Fatalf("create past the cap = %v, want quota.ExceededError", err)
	}
	if !slices.Equal(inner.modes, []writemode.Mode{mode}) {
		t.Fatalf("forwarded modes = %v, want the admitted write's alone", inner.modes)
	}
}

// The gate is found through the storage-byte wrapper; an ungated store has
// none, and dropping it releases nothing.
func TestSQLiteGateOf(t *testing.T) {
	acct, _ := newTestAccountant(t, nil)
	gate := &sqliteAdmitGate{}
	if got := sqliteGateOf(newQuotaMVCCService(&sqliteRestoreMVCC{gate: gate}, acct, "acme", 1)); got != gate {
		t.Fatalf("gate behind the storage quota = %p, want %p", got, gate)
	}
	ungated := newQuotaMVCCService(newMVCCRec(), acct, "acme", 1)
	if got := sqliteGateOf(ungated); got != nil {
		t.Fatalf("gate of an ungated store = %p, want none", got)
	}
	if got := sqliteGateOf(nil); got != nil {
		t.Fatalf("gate of no store = %p, want none", got)
	}
	hook := sqliteDropRelease{adm: (&admitFakes{}).admission(), mvcc: func(string, string) (service.MVCCKVServicer, error) { return ungated, nil }}
	if step := hook.PrepareDrop(t.Context(), "acme", "db"); step != nil {
		t.Fatal("dropping an ungated database returned a release step")
	}
}

func TestTenantRecordQuotas(t *testing.T) {
	store := newCountingTenantStore(4)
	store.add(&tenant.TenantInfo{ID: "bare"})
	// Only the TenantServicer methods stay visible, as on the seal-disabled
	// tenant service, so the limits come from the tenant's record.
	quotas := tenant.QuotasOf(struct{ tenant.TenantServicer }{store})
	if got, err := quotas.Quotas(t.Context(), "acme"); err != nil || got.MaxCollections != 4 {
		t.Fatalf("Quotas(acme) = %+v, %v; want the record's limits", got, err)
	}
	if got, err := quotas.Quotas(t.Context(), "bare"); err != nil || got == nil || got.MaxCollections != 0 {
		t.Fatalf("Quotas(bare) = %+v, %v; want no limits", got, err)
	}
	if _, err := quotas.Quotas(t.Context(), "ghost"); err == nil {
		t.Fatal("Quotas of an unknown tenant succeeded")
	}
}

// updatingVectors answers UpdateNamespace and records what it was asked.
type updatingVectors struct {
	service.VectorServicer
	asked string
	err   error
}

func (u *updatingVectors) UpdateNamespace(_ context.Context, req *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
	u.asked = req.Namespace
	if u.err != nil {
		return nil, u.err
	}
	return &service.UpdateNamespaceResponse{Namespace: req.Namespace, Success: true}, nil
}

func TestNamespacedVectorService_UpdateNamespaceIsScoped(t *testing.T) {
	inner := &updatingVectors{}
	svc := newNamespacedVectorService(inner, "acme/db/")
	req := &service.UpdateNamespaceRequest{Namespace: "docs"}
	resp, err := svc.UpdateNamespace(t.Context(), req)
	if err != nil || resp.Namespace != "docs" || !resp.Success {
		t.Fatalf("UpdateNamespace = %+v, %v; want docs", resp, err)
	}
	if inner.asked != "acme/db/docs" || req.Namespace != "docs" {
		t.Fatalf("inner asked for %q, caller's request now %q", inner.asked, req.Namespace)
	}
	inner.err = errStoreRead
	if resp, err := svc.UpdateNamespace(t.Context(), req); !errors.Is(err, errStoreRead) || resp != nil {
		t.Fatalf("failed UpdateNamespace = %+v, %v; want %v", resp, err, errStoreRead)
	}
}

// brokenSchedStore is a schedStore whose reads or compactions fail.
type brokenSchedStore struct {
	*schedStore
	statesErr, revisionErr, compactErr error
}

func (b *brokenSchedStore) CompactionStates(ctx context.Context) (map[string]*compaction.State, error) {
	if b.statesErr != nil {
		return nil, b.statesErr
	}
	return b.schedStore.CompactionStates(ctx)
}

func (b *brokenSchedStore) CurrentRevision(ctx context.Context) (int64, error) {
	if b.revisionErr != nil {
		return 0, b.revisionErr
	}
	return b.schedStore.CurrentRevision(ctx)
}

func (b *brokenSchedStore) CompactNodeKeyspace(ctx context.Context, revision int64) error {
	if b.compactErr != nil {
		return b.compactErr
	}
	return b.schedStore.CompactNodeKeyspace(ctx, revision)
}

// A store whose policies cannot be run is logged and skipped; the pass goes on
// to the next store.
func TestCompactionScheduler_AFailingStoreDoesNotStopOthers(t *testing.T) {
	newStore := func() *schedStore {
		store := newSchedStore(100)
		store.bind(compaction.NodeScope, "", "", "", &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 10})
		return store
	}
	for name, tc := range map[string]struct {
		store compactionStore
		log   string
	}{
		"table unreadable":    {&brokenSchedStore{schedStore: newStore(), statesErr: errStoreRead}, "compaction table unreadable"},
		"revision unreadable": {&brokenSchedStore{schedStore: newStore(), revisionErr: errStoreRead}, "current revision unavailable"},
		"compaction fails":    {&brokenSchedStore{schedStore: newStore(), compactErr: errStoreRead}, "compaction failed"},
		// The node keyspace is only compacted by a store that can tell it
		// from a database's.
		"no node compaction": {struct{ compactionStore }{newStore()}, "compaction failed"},
	} {
		t.Run(name, func(t *testing.T) {
			healthy := newStore()
			s := newTestScheduler(time.Now, scheduledStore{name: "broken", store: tc.store}, scheduledStore{name: "healthy", store: healthy})
			var log bytes.Buffer
			s.logger = slog.New(slog.NewTextHandler(&log, nil))
			if n := s.passOnce(t.Context()); n != 1 || len(healthy.calls()) != 1 {
				t.Fatalf("pass compacted %d, healthy store %v; want the healthy store alone", n, healthy.calls())
			}
			if !strings.Contains(log.String(), tc.log) || !strings.Contains(log.String(), "store=broken") {
				t.Fatalf("log %q does not report %q for the broken store", log.String(), tc.log)
			}
		})
	}
}

// brokenTSStore is a fakeTSStore that cannot list its metrics, or cannot read
// the policy of one.
type brokenTSStore struct {
	*fakeTSStore
	listErr   error
	badPolicy string
}

func (b *brokenTSStore) ListMetrics(prefix string, limit int) ([]string, error) {
	if b.listErr != nil {
		return nil, b.listErr
	}
	return b.fakeTSStore.ListMetrics(prefix, limit)
}

func (b *brokenTSStore) GetRetentionPolicy(metric string) (*timeseries.RetentionPolicy, error) {
	if metric == b.badPolicy {
		return nil, errStoreRead
	}
	return b.fakeTSStore.GetRetentionPolicy(metric)
}

// A store that cannot list its metrics is skipped, and so is a metric whose
// policy cannot be read: the default retention must not stand in for it.
func TestRetentionScheduler_UnreadableStoreOrPolicyIsSkipped(t *testing.T) {
	unlisted := &brokenTSStore{fakeTSStore: newFakeTSStore("cpu"), listErr: errStoreRead}
	partial := &brokenTSStore{fakeTSStore: newFakeTSStore("cpu", "mem"), badPolicy: "cpu"}
	s := newTestRetentionScheduler(time.Now, scheduledRetentionStore{name: "a", ts: unlisted}, scheduledRetentionStore{name: "b", ts: partial})
	s.defaultRetention = time.Hour
	var log bytes.Buffer
	s.logger = slog.New(slog.NewTextHandler(&log, nil))
	if n := s.passOnce(t.Context()); n != 1 {
		t.Fatalf("swept %d metrics, want 1", n)
	}
	if got := unlisted.appliedCalls(); len(got) != 0 {
		t.Fatalf("swept %v in a store that cannot list its metrics", got)
	}
	if got := partial.appliedCalls(); len(got) != 1 || got[0].Metric != "mem" {
		t.Fatalf("swept %v, want mem alone", got)
	}
	if !strings.Contains(log.String(), "metric list unreadable") {
		t.Fatalf("log %q does not report the store that cannot list its metrics", log.String())
	}
}

// unlistedTenants is a tenant service whose tenants cannot be listed.
type unlistedTenants struct{ countingTenantStore }

func (unlistedTenants) ListTenants(context.Context) ([]tenant.TenantInfo, error) {
	return nil, errStoreRead
}

// The sweep covers the system tenant once and every registered tenant.
func TestServer_PendingSweepTenants(t *testing.T) {
	store := newCountingTenantStore(1)
	store.add(&tenant.TenantInfo{ID: tenantid.System})
	srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{})
	srv.opts.tenantSvc = store
	got, err := srv.pendingSweepTenants(t.Context())
	if want := []string{tenantid.System, "acme"}; err != nil || !slices.Equal(got, want) {
		t.Fatalf("pendingSweepTenants = %v, %v; want %v", got, err, want)
	}
	srv.opts.tenantSvc = unlistedTenants{store}
	if got, err := srv.pendingSweepTenants(t.Context()); !errors.Is(err, errStoreRead) || !slices.Equal(got, []string{tenantid.System}) {
		t.Fatalf("pendingSweepTenants with an unlistable registry = %v, %v; want the system tenant and %v", got, err, errStoreRead)
	}
}

// Without injected ticks the reaper sweeps on its own interval.
func TestServer_PendingUserReaperSweepsOnItsInterval(t *testing.T) {
	users := newPendingReaperUsers(t)
	u, err := users.CreateUser(t.Context(), &user.CreateUserRequest{
		Username: "pam", Email: "pam@example.com", TenantID: tenantid.System, Pending: true, PendingTTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	later := time.Now().UTC().Add(time.Hour)
	srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
		WithUserService(users),
		WithPendingUserReaper(time.Millisecond, nil),
		withPendingUserTicks(nil, func() time.Time { return later }),
	)
	srv.startPendingUserReaper()
	t.Cleanup(func() {
		srv.stopPendingUserReaper()
		srv.wg.Wait()
	})
	var notFound *user.UserNotFoundError
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(time.Millisecond) {
		if _, err := users.GetUser(t.Context(), u.ID); errors.As(err, &notFound) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the expired pending user was never swept")
		}
	}
}
