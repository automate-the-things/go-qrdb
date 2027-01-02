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
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"weak"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// buildCompositeCollectionService builds a CollectionServicer over the
// (tenant, database)-NAMESPACED engines produced by applyComposite, rather
// than copying the one the bundle was constructed with.
//
// The distinction is the whole of go-qrdb#441. A collection document key is
// "__col:{database}:{collection}/{id}" and the database name comes from the
// request, so two tenants naming the same database and collection address the
// same key. Only the namespacing wrapper separates them, and a collection
// service built over the raw engines never meets it.
//
// The sequence servicer is wired whenever the namespaced MVCC and transaction
// servicers are both present, for the same reason lifecycle.BuildServices and
// buildDataPlaneServices wire theirs: without it, IDStrategyIncrement falls
// back to a process-local counter. Here that matters twice over, because the
// counter key "__seq:{database}:__collection:{name}" is namespaced by the same
// wrapper -- so each tenant advances its OWN counter instead of sharing one.
//
// Per-service configuration set on the bundle's own Collection
// (WithDatabaseCodecLookup, WithCollectionQuotaChecker) is NOT inherited,
// because the composite service is built from the bundle's engines rather than
// cloned from its collection service. The tenant's collection limit is set by
// compositeCollectionCache.build from the registry's own meter; no composer
// sets a codec lookup today, and one that starts to must teach this builder
// about it.
//
// journal, when non-nil, is where the service records a collection entering
// a transitional state (service.CollectionWorkJournal): the raw store the
// namespaced engines wrap, outside every database's keyspace, so the
// collection sweeper can find the work without a catalog of databases.
//
// It returns nil when the namespaced bundle has no KV servicer, which the
// registry accessor reports as ServiceNotImplementedError.
func buildCompositeCollectionService(namespaced *DatabaseServices, journal service.CollectionWorkJournal) service.CollectionServicer {
	if namespaced.KV == nil {
		return nil
	}
	var svc *service.CollectionService
	if namespaced.Index != nil {
		svc = service.NewCollectionServiceWithIndex(namespaced.KV, namespaced.Index)
	} else {
		svc = service.NewCollectionService(namespaced.KV)
	}
	if namespaced.MVCC != nil && namespaced.Transaction != nil {
		svc = svc.WithSequenceService(service.NewSequenceService(namespaced.MVCC, namespaced.Transaction))
	}
	if journal != nil {
		svc = svc.WithWorkJournal(journal)
	}
	return svc
}

// collectionJournalFor returns the work journal for tenantID's collections in
// the store src's raw KV holds, or nil when src has no KV.
func collectionJournalFor(src *DatabaseServices, tenantID string) service.CollectionWorkJournal {
	if src == nil || src.KV == nil {
		return nil
	}
	return &collectionWorkJournal{kv: src.KV, tenant: tenantID}
}

// compositeCollectionCache caches the namespaced collection service built for
// each (source bundle, composite prefix) pair.
//
// It exists for the reason Server.buildServiceRegistry declines to memoize the
// registry: a CollectionService owns the per-collection, process-local
// increment ID generators (service.CollectionService.getOrCreateIDGen), so the
// lifetime of the service is observable in ID allocation. applyComposite runs
// on EVERY resolve, so building one per call would reset those generators per
// REQUEST -- every insert on a collection with no sequence servicer would be
// handed ID 1 and overwrite the previous document. Caching gives the composite
// service exactly the lifetime the bundle's own collection service has today.
//
// The source bundle is recorded alongside the entry so that a bundle
// re-registered under the same name -- a database dropped and recreated -- does
// not keep serving a collection service over the previous, closed engines. It
// is the same guard, for the same reason, as dedicatedStoreServiceCache.
//
// The record is a weak pointer, and an entry leaves the cache once its bundle
// is unreachable: a tenant's home that closed is opened again as another
// bundle, and until then nothing here holds the closed one's engines.
//
// It is safe for concurrent use.
type compositeCollectionCache struct {
	mu      sync.RWMutex
	entries map[string]*compositeCollectionEntry

	// meter holds every service built here to its tenant's collection limit.
	// Set once, before the first build; nil enforces none.
	meter *collectionMeter
}

// build builds the collection service of one (tenant, database) and meters it.
func (c *compositeCollectionCache) build(src, namespaced *DatabaseServices, tenantID string) service.CollectionServicer {
	svc := buildCompositeCollectionService(namespaced, collectionJournalFor(src, tenantID))
	c.meter.apply(svc)
	return svc
}

// compositeCollectionEntry pairs a cached collection service with the bundle
// it was built from.
type compositeCollectionEntry struct {
	src weak.Pointer[DatabaseServices]
	svc service.CollectionServicer

	// eviction removes the entry once src is unreachable; an entry that is
	// replaced stops it.
	eviction runtime.Cleanup

	// guard is the write guard of the database incarnation svc was built
	// for. A database dropped and created again under the same name has a
	// new incarnation, and a collection service built over the old one's
	// views would propose every write under the old guard -- refused by the
	// store forever. A different guard is therefore a miss, and rebuilding
	// replaces the old incarnation's entry.
	guard service.WriteGuard
}

// newCompositeCollectionCache creates an empty cache.
func newCompositeCollectionCache() *compositeCollectionCache {
	return &compositeCollectionCache{entries: make(map[string]*compositeCollectionEntry)}
}

// getOrBuild returns the collection service for the given composite prefix,
// building one over the namespaced bundle when absent or when src is a
// different *DatabaseServices than the one currently cached under that prefix.
//
// A nil result (the namespaced bundle has no KV servicer) is cached like any
// other, so a bundle with no collection surface does not re-enter the builder
// on every request.
//
// A nil receiver builds WITHOUT caching rather than panicking: restServiceRegistry
// is a package-local struct that this package's tests construct directly, so
// applyComposite must not depend on NewRESTServiceRegistry having run. The
// uncached path is correct, only slower, and it keeps the composite collection
// service namespaced in every construction shape.
func (c *compositeCollectionCache) getOrBuild(src, namespaced *DatabaseServices, tenantID, db string, guard service.WriteGuard) service.CollectionServicer {
	prefix := tenant.ComposeNamespace(tenantID, db)
	if c == nil {
		return buildCompositeCollectionService(namespaced, collectionJournalFor(src, tenantID))
	}
	from := weak.Make(src)
	c.mu.RLock()
	if e, ok := c.entries[prefix]; ok && e.src == from && e.guard.Equal(guard) {
		c.mu.RUnlock()
		return e.svc
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	old, ok := c.entries[prefix]
	if ok && old.src == from && old.guard.Equal(guard) {
		return old.svc
	}
	if ok {
		old.eviction.Stop()
	}
	e := &compositeCollectionEntry{src: from, svc: c.build(src, namespaced, tenantID), guard: guard}
	if src != nil {
		// Neither the function nor its argument may reach src or the cache:
		// src would never become unreachable, and the cache would live as long
		// as src does.
		e.eviction = runtime.AddCleanup(src, evictCompositeCollection, compositeCollectionKey{cache: weak.Make(c), prefix: prefix, src: from})
	}
	c.entries[prefix] = e
	return e.svc
}

// compositeCollectionKey names the entry of one source bundle in a cache.
type compositeCollectionKey struct {
	cache  weak.Pointer[compositeCollectionCache]
	prefix string
	src    weak.Pointer[DatabaseServices]
}

// evictCompositeCollection removes the entry k names, unless another bundle's
// entry has replaced it.
func evictCompositeCollection(k compositeCollectionKey) {
	c := k.cache.Value()
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[k.prefix]; ok && e.src == k.src {
		delete(c.entries, k.prefix)
	}
}

// collectionMeter holds collection services to their tenant's collection
// limit: checker reads the limit against the recorded usage, usage records the
// reservations, and count finds the collections a tenant holds in every
// database it owns.
type collectionMeter struct {
	checker quota.Checker
	usage   service.QuotaUsageRecorder
	count   func(ctx context.Context, tenantID string) (int64, error)
}

// newCollectionMeter builds the meter over the tenant service, as
// newSQLiteAdmission builds the SQLite gate's. held counts a tenant's
// collections; a tenant without a limit is not counted, and since every
// create counts first, a limit set later still meets what was created before
// it. nil when tenantSvc records no usage.
func newCollectionMeter(tenantSvc tenant.TenantServicer, held func(ctx context.Context, tenantID string) (int64, error)) *collectionMeter {
	if tenantSvc == nil {
		return nil
	}
	usage, ok := tenantSvc.(service.QuotaUsageRecorder)
	if !ok {
		return nil
	}
	provider, ok := tenantSvc.(quota.QuotaProvider)
	if !ok {
		provider = tenantRecordQuotas{svc: tenantSvc}
	}
	checker, err := quota.NewService(provider, nil)
	if err != nil {
		return nil
	}
	checker.RegisterCounter(quota.ResourceCollections, func(ctx context.Context, tenantID string) (int64, error) {
		return tenantSvc.GetQuotaUsage(ctx, tenantID, quota.ResourceCollections)
	})
	return &collectionMeter{checker: checker, usage: usage, count: func(ctx context.Context, tenantID string) (int64, error) {
		quotas, err := provider.Quotas(ctx, tenantID)
		if err != nil {
			return 0, err
		}
		limit, err := quotas.Limit(quota.ResourceCollections)
		if err != nil || limit <= 0 {
			return 0, err
		}
		return held(ctx, tenantID)
	}}
}

// apply meters a collection service that is being built, before it is shared.
func (m *collectionMeter) apply(svc service.CollectionServicer) {
	if m == nil {
		return
	}
	if cs, ok := svc.(*service.CollectionService); ok && cs != nil {
		cs.WithCollectionQuotaChecker(m.checker).WithCollectionQuotaUsage(m.usage, m.count)
	}
}

// raise counts tenantID's collections into its usage record.
func (m *collectionMeter) raise(ctx context.Context, tenantID string) error {
	counter, ok := m.usage.(interface {
		CountQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error
	})
	if !ok {
		return nil
	}
	return counter.CountQuotaUsage(ctx, tenantID, quota.ResourceCollections, func(ctx context.Context) (int64, error) {
		return m.count(ctx, tenantID)
	})
}

// lateCollectionMeter is the meter of the dedicated-raft shards. Their
// factory exists before the tenant service does and may attach a shard before
// the server's first registry binds the meter; until then nothing serves the
// shard, and nothing is metered.
type lateCollectionMeter struct {
	bound atomic.Pointer[collectionMeter]
}

// bind sets the meter once; a nil m binds nothing.
func (l *lateCollectionMeter) bind(m *collectionMeter) {
	if m != nil {
		l.bound.CompareAndSwap(nil, m)
	}
}

// apply meters a shard's collection service through l.
func (l *lateCollectionMeter) apply(svc service.CollectionServicer) {
	(&collectionMeter{checker: l, usage: l, count: l.count}).apply(svc)
}

func (l *lateCollectionMeter) count(ctx context.Context, tenantID string) (int64, error) {
	if m := l.bound.Load(); m != nil {
		return m.count(ctx, tenantID)
	}
	return 0, nil
}

// Check implements quota.Checker.
func (l *lateCollectionMeter) Check(ctx context.Context, tenantID string, resource quota.Resource) error {
	return l.CheckN(ctx, tenantID, resource, 1)
}

// CheckN implements quota.Checker.
func (l *lateCollectionMeter) CheckN(ctx context.Context, tenantID string, resource quota.Resource, n int64) error {
	if m := l.bound.Load(); m != nil {
		return m.checker.CheckN(ctx, tenantID, resource, n)
	}
	return nil
}

// Usage implements quota.Checker.
func (l *lateCollectionMeter) Usage(ctx context.Context, tenantID string, resource quota.Resource) (int64, error) {
	if m := l.bound.Load(); m != nil {
		return m.checker.Usage(ctx, tenantID, resource)
	}
	return 0, nil
}

// IncrementQuotaUsage implements service.QuotaUsageRecorder.
func (l *lateCollectionMeter) IncrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*tenant.TenantInfo, error) {
	if m := l.bound.Load(); m != nil {
		return m.usage.IncrementQuotaUsage(ctx, tenantID, resource, delta)
	}
	return nil, nil
}

// DecrementQuotaUsage implements service.QuotaUsageRecorder.
func (l *lateCollectionMeter) DecrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*tenant.TenantInfo, error) {
	if m := l.bound.Load(); m != nil {
		return m.usage.DecrementQuotaUsage(ctx, tenantID, resource, delta)
	}
	return nil, nil
}

// CountQuotaUsage raises the tenant's usage to what its databases hold; the
// bound meter's own count is the one a shard's service passes here.
func (l *lateCollectionMeter) CountQuotaUsage(ctx context.Context, tenantID string, _ quota.Resource, _ func(context.Context) (int64, error)) error {
	if m := l.bound.Load(); m != nil {
		return m.raise(ctx, tenantID)
	}
	return nil
}

// collectionMetadataRoot is the prefix of every collection's metadata record
// in its database's keyspace.
const collectionMetadataRoot = "__sys:collections/"

// collectionCountError refuses a create because one of the tenant's databases
// could not be counted: a limit that cannot be checked is not taken as met.
type collectionCountError struct {
	TenantID, Database string
	Err                error
}

func (e *collectionCountError) Error() string {
	return fmt.Sprintf("collection quota: counting the collections of tenant %q in database %q: %v", e.TenantID, e.Database, e.Err)
}

func (e *collectionCountError) Unwrap() error { return e.Err }

// countTenantCollections counts the collections tenantID holds: in the
// databases that exist without a catalog record, and in every database the
// replicated catalog records for it.
func (r *restServiceRegistry) countTenantCollections(ctx context.Context, tenantID string) (int64, error) {
	seen := make(map[string]struct{})
	var total int64
	count := func(db string, recorded bool) error {
		ns := tenant.ComposeNamespace(tenantID, db)
		if _, dup := seen[ns]; dup || database.IsTenantHome(db) {
			return nil
		}
		n, err := r.countDatabaseCollections(ctx, tenantID, db, recorded)
		if err != nil {
			return &collectionCountError{TenantID: tenantID, Database: db, Err: err}
		}
		seen[ns] = struct{}{}
		total += n
		return nil
	}
	if r.dbManager != nil {
		metas, err := r.dbManager.TenantRecords(ctx, tenantID)
		if err != nil {
			return 0, err
		}
		for _, meta := range metas {
			if err := count(meta.Name, true); err != nil {
				return 0, err
			}
		}
	}
	for _, db := range append([]string{"", r.sqlDefaultDB}, r.dbReg.List()...) {
		if err := count(db, false); err != nil {
			return 0, err
		}
	}
	return total, nil
}

// countDatabaseCollections counts the collections in one database. One being
// dropped counts none: its drop gives their slots back. recorded says the
// catalog lists the database, so one that does not resolve is counted as
// empty only once its record is gone.
//
// A database held only by other nodes adds none here: this node cannot read
// it, and refusing would refuse every create of the tenant on this node. Its
// collections keep their slots, because the count only ever raises the
// tenant's usage record, and the node that created them reserved them in it.
//
// The unnamed default database adds none for a tenant whose databases each
// have their own shard: it has no placement, so it holds nothing.
func (r *restServiceRegistry) countDatabaseCollections(ctx context.Context, tenantID, db string, recorded bool) (int64, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		if _, dropping := errors.AsType[*database.DroppingError](err); dropping {
			return 0, nil
		}
		if _, elsewhere := errors.AsType[*placement.NotAReplicaError](err); elsewhere || errors.Is(err, placement.ErrEmptyDatabase) {
			return 0, nil
		}
		_, unknown := errors.AsType[*rest.DatabaseNotFoundError](err)
		if !unknown {
			_, unknown = errors.AsType[*database.NotFoundError](err)
		}
		if !unknown {
			return 0, err
		}
		if recorded {
			metas, lerr := r.dbManager.TenantRecords(ctx, tenantID)
			if lerr != nil {
				return 0, lerr
			}
			for _, meta := range metas {
				if meta.Name == db {
					return 0, err
				}
			}
		}
		return 0, nil
	}
	return countCollectionRecords(ctx, svcs.collectionRecords())
}

// collectionRecordsOf returns the store that holds the metadata of the
// collections in (tenantID, db).
func (r *restServiceRegistry) collectionRecordsOf(tenantID, db string) (collectionRecords, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	return svcs.collectionRecords(), nil
}

// countCollectionRecords counts the collection metadata records in records; a
// database without a key-value engine holds none.
func countCollectionRecords(ctx context.Context, records collectionRecords) (int64, error) {
	if records == nil {
		return 0, nil
	}
	keys, err := records.ListAll(ctx, collectionMetadataRoot)
	return int64(len(keys)), err
}

// collectionDropRelease is the service.DatabaseDropHook that gives back the
// slots of a dropped database's collections, which no collection drop
// releases. It runs beside next, the hook of the database's SQLite slots.
type collectionDropRelease struct {
	meter   *collectionMeter
	records func(tenantID, db string) (collectionRecords, error)
	next    service.DatabaseDropHook
}

var _ service.DatabaseDropHook = collectionDropRelease{}

// PrepareDrop resolves name's store while the database still resolves; the
// step it returns counts the collections once the drop has fenced it. A
// database that cannot be resolved or counted releases nothing: the count
// stays an over-count, and the drop is never refused for it.
func (d collectionDropRelease) PrepareDrop(ctx context.Context, tenantID, name string) service.DropFencedStep {
	var next service.DropFencedStep
	if d.next != nil {
		next = d.next.PrepareDrop(ctx, tenantID, name)
	}
	if d.meter == nil || tenantid.IsSystem(tenantID) {
		return next
	}
	records, err := d.records(tenantID, name)
	if err != nil {
		return next
	}
	// A create counting at the same moment must see this drop move the
	// counter, which one that never counted these collections cannot do.
	_ = d.meter.raise(ctx, tenantID)
	return func(ctx context.Context) func(context.Context) {
		var release func(context.Context)
		if next != nil {
			release = next(ctx)
		}
		n, err := countCollectionRecords(ctx, records)
		if err != nil || n == 0 {
			return release
		}
		return func(ctx context.Context) {
			if release != nil {
				release(ctx)
			}
			_, _ = d.meter.usage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceCollections, n)
		}
	}
}
