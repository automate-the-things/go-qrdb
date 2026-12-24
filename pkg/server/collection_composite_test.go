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
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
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
	if entry.src != src || entry.svc != nil {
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
				meter: newCollectionMeter(store, holding(5)),
				kv:    func(string, string) (service.KVServicer, error) { return tc.kv, tc.kvErr },
				next:  dropHookStub{&released},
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
			meter: newCollectionMeter(store, holding(5)),
			kv:    func(string, string) (service.KVServicer, error) { return two, nil },
		}
		hook.PrepareDrop(ctx, "acme", "app")(ctx)(ctx)
		wantCollectionUsage(t, store, 3)
	})
}
