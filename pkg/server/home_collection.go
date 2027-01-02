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
	"slices"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// localHomeSource is a standalone node's tenant homes, which
// lifecycle.AttachLocalTenantHomes sets on the barrier registry
// (homecoord.SetHomeServices).
type localHomeSource interface {
	// OpenHomeServices returns the raw engines of tenantID's home for one
	// operation, and the release the operation calls once when it ends. The
	// home closes, on a seal, only when every operation has ended.
	OpenHomeServices(ctx context.Context, tenantID string) (*DatabaseServices, func(), error)

	// PeekHomeServices is OpenHomeServices for a periodic look into a home:
	// it does not count as a use of the home, which still closes when idle,
	// and it refuses a home that is not open.
	PeekHomeServices(ctx context.Context, tenantID string) (*DatabaseServices, func(), error)

	// OpenHomes returns the tenants whose homes are open on this node.
	OpenHomes() []string
}

// homeSourceOf returns the standalone homes set on reg, or nil.
func homeSourceOf(reg *seal.BarrierRegistry) localHomeSource {
	if reg == nil {
		return nil
	}
	src, _ := homecoord.HomeServices(reg).(localHomeSource)
	return src
}

// raftHomeSource resolves a tenant's home group. RaftBackendFactory
// implements it.
type raftHomeSource interface {
	homeFenceSource
	IsShardJoining(shardID uint64) bool
}

var _ raftHomeSource = (*RaftBackendFactory)(nil)

// homeOpener opens one tenant's home for one operation; the caller calls the
// release once when the operation ends.
type homeOpener func(ctx context.Context) (*DatabaseServices, func(), error)

// localHomeOpener opens tenantID's standalone home in src.
func localHomeOpener(src localHomeSource, tenantID string) homeOpener {
	return func(ctx context.Context) (*DatabaseServices, func(), error) {
		return src.OpenHomeServices(ctx, tenantID)
	}
}

// localHomePeeker looks into tenantID's standalone home in src while it is
// open, without keeping it open.
func localHomePeeker(src localHomeSource, tenantID string) homeOpener {
	return func(ctx context.Context) (*DatabaseServices, func(), error) {
		return src.PeekHomeServices(ctx, tenantID)
	}
}

// raftHomeOpener opens tenantID's home group in src. A replica that is still
// catching up is refused: it could serve stale records.
func raftHomeOpener(src raftHomeSource, tenantID string) homeOpener {
	return func(ctx context.Context) (*DatabaseServices, func(), error) {
		svcs, err := src.Services(ctx, tenantID, database.TenantHomeName)
		if err != nil {
			return nil, nil, err
		}
		if src.IsShardJoining(svcs.ShardID) {
			return nil, nil, &rest.IsolationBackendUnavailableError{TenantID: tenantID, Isolation: string(tenant.IsolationBarrier)}
		}
		return svcs, func() {}, nil
	}
}

// boundHomeOpener binds open to the incarnation of tenantID that reg holds
// now. Each open is refused with homecoord.ErrHomeStoreStale once reg holds
// another incarnation, or none: an ID a tenant creation gave back and another
// tenant took names another home. A home with no key-value engine is refused
// too, and its lease released, so no caller has to look at the engines again.
func boundHomeOpener(reg *seal.BarrierRegistry, tenantID string, open homeOpener) homeOpener {
	bound := registeredBarrier(reg, tenantID)
	admit := func() error {
		now := registeredBarrier(reg, tenantID)
		if (bound == nil && now == nil) || homecoord.SameIncarnation(bound, now) {
			return nil
		}
		return homecoord.ErrHomeStoreStale
	}
	return func(ctx context.Context) (*DatabaseServices, func(), error) {
		if err := admit(); err != nil {
			return nil, nil, err
		}
		svcs, release, err := open(ctx)
		if err != nil {
			return nil, nil, err
		}
		// The home was opened over the barrier reg held at that moment, which
		// is bound's incarnation only if reg still holds that one.
		err = admit()
		if err == nil && (svcs == nil || svcs.KV == nil) {
			err = &rest.IsolationBackendUnavailableError{TenantID: tenantID, Isolation: string(tenant.IsolationBarrier)}
		}
		if err != nil {
			release()
			return nil, nil, err
		}
		return svcs, release, nil
	}
}

// registeredBarrier returns the barrier reg holds for tenantID, or nil.
func registeredBarrier(reg *seal.BarrierRegistry, tenantID string) *seal.TenantBarrier {
	if reg == nil {
		return nil
	}
	tb, err := reg.GetTenant(tenantID)
	if err != nil {
		return nil
	}
	return tb
}

// inHome runs fn over the home open opens, for one operation.
func inHome[T any](ctx context.Context, open homeOpener, fn func(*DatabaseServices) (T, error)) (T, error) {
	svcs, release, err := open(ctx)
	if err != nil {
		var zero T
		return zero, err
	}
	defer release()
	return fn(svcs)
}

// homeOf returns the opener of the home that holds tenantID's collections,
// bound to the tenant's incarnation, or nil when they stay in the shared
// store: a tenant whose resolved isolation is not barrier, the system tenant,
// or a node with no tenant homes.
func (r *restServiceRegistry) homeOf(tenantID string, isolation tenant.IsolationType) homeOpener {
	if tenantID == r.systemTenant || isolation != tenant.IsolationBarrier {
		return nil
	}
	if src := homeSourceOf(r.barrierReg); src != nil {
		return boundHomeOpener(r.barrierReg, tenantID, localHomeOpener(src, tenantID))
	}
	if r.raftBackend != nil {
		return boundHomeOpener(r.barrierReg, tenantID, raftHomeOpener(r.raftBackend, tenantID))
	}
	return nil
}

// homeCollections replaces view's collection service with the one over
// tenantID's home, when the tenant has one. The documents, their metadata,
// their index catalog and entries, their ID sequences and their work journal
// all move together: an engine indexes only the records of its own store.
// The view's other services stay with the keys they address, and its index
// service covers both catalogs (homeIndex).
func (r *restServiceRegistry) homeCollections(view *DatabaseServices, tenantID, db string, isolation tenant.IsolationType, fence databaseFence) *DatabaseServices {
	open := r.homeOf(tenantID, isolation)
	if open == nil {
		return view
	}
	ns := tenant.ComposeNamespace(tenantID, db)
	view.homeRecords = &homeCollectionRecords{kv: openedHomeKV{open}, ns: ns}
	view.Collection = &homeCollection{
		open: open, cache: r.homeCollectionCache, work: r.homeWork, tenant: tenantID, db: db, fence: fence,
		shared: func() service.IndexServicer {
			if svcs := r.sharedServices(db); svcs != nil {
				return fence.apply(svcs, ns, true).Index
			}
			return nil
		},
	}
	if view.Index != nil {
		view.Index = &homeIndex{shared: view.Index, open: open, ns: ns, fence: fence}
	}
	return view
}

// homeCollection is one database's collection service over the tenant's
// home. The home closes when the tenant's barrier seals, so every operation
// opens it, and the service over it is built once per open home.
type homeCollection struct {
	open  homeOpener
	cache *compositeCollectionCache
	// work is told of each operation that records work in the home's journal,
	// so the sweeper reads the home again even once it has closed.
	work   *homeWork
	tenant string
	db     string
	fence  databaseFence
	// shared returns the database's index service over the shared store,
	// where the explicit index API keeps its indexes, or nil.
	shared func() service.IndexServicer
}

// Compile-time interface checks.
var (
	_ service.CollectionServicer  = (*homeCollection)(nil)
	_ service.CollectionSweeper   = (*homeCollection)(nil)
	_ service.CollectionDropMeter = (*homeCollection)(nil)
)

// inHomeCollection runs fn over the collection service of c's database in
// the tenant's home.
func inHomeCollection[T any](ctx context.Context, c *homeCollection, fn func(service.CollectionServicer) (T, error)) (T, error) {
	return inHome(ctx, c.open, func(home *DatabaseServices) (T, error) {
		view := c.fence.apply(home, tenant.ComposeNamespace(c.tenant, c.db), true)
		if view.Index != nil {
			view.Index = &homeCollectionIndex{IndexServicer: view.Index, shared: c.shared}
		}
		svc := c.cache.getOrBuild(home, view, c.tenant, c.db, c.fence.guard)
		if svc == nil {
			var zero T
			return zero, notImplemented("collection", "")
		}
		return fn(svc)
	})
}

// CreateCollection implements service.CollectionServicer.
func (c *homeCollection) CreateCollection(ctx context.Context, req *service.CreateCollectionRequest) (*service.CollectionInfo, error) {
	defer c.work.changed(c.tenant)
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (*service.CollectionInfo, error) {
		return s.CreateCollection(ctx, req)
	})
}

// DropCollection implements service.CollectionServicer.
func (c *homeCollection) DropCollection(ctx context.Context, req *service.DropCollectionRequest) error {
	defer c.work.changed(c.tenant)
	_, err := inHomeCollection(ctx, c, func(s service.CollectionServicer) (struct{}, error) { return struct{}{}, s.DropCollection(ctx, req) })
	return err
}

// ListCollections implements service.CollectionServicer.
func (c *homeCollection) ListCollections(ctx context.Context, req *service.ListCollectionsRequest) (*service.ListCollectionsResponse, error) {
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (*service.ListCollectionsResponse, error) {
		return s.ListCollections(ctx, req)
	})
}

// GetCollectionInfo implements service.CollectionServicer.
func (c *homeCollection) GetCollectionInfo(ctx context.Context, db, name string) (*service.CollectionInfo, error) {
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (*service.CollectionInfo, error) {
		return s.GetCollectionInfo(ctx, db, name)
	})
}

// InsertDocument implements service.CollectionServicer.
func (c *homeCollection) InsertDocument(ctx context.Context, req *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (*service.InsertDocumentResponse, error) {
		return s.InsertDocument(ctx, req)
	})
}

// GetDocument implements service.CollectionServicer.
func (c *homeCollection) GetDocument(ctx context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (*service.GetDocumentResponse, error) {
		return s.GetDocument(ctx, req)
	})
}

// UpdateDocument implements service.CollectionServicer.
func (c *homeCollection) UpdateDocument(ctx context.Context, req *service.UpdateDocumentRequest) (*service.UpdateDocumentResponse, error) {
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (*service.UpdateDocumentResponse, error) {
		return s.UpdateDocument(ctx, req)
	})
}

// UpsertDocument implements service.CollectionServicer.
func (c *homeCollection) UpsertDocument(ctx context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (*service.UpsertDocumentResponse, error) {
		return s.UpsertDocument(ctx, req)
	})
}

// DeleteDocument implements service.CollectionServicer.
func (c *homeCollection) DeleteDocument(ctx context.Context, req *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (*service.DeleteDocumentResponse, error) {
		return s.DeleteDocument(ctx, req)
	})
}

// ListDocuments implements service.CollectionServicer.
func (c *homeCollection) ListDocuments(ctx context.Context, req *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (*service.ListDocumentsResponse, error) {
		return s.ListDocuments(ctx, req)
	})
}

// SweepStuckCollections implements service.CollectionSweeper.
func (c *homeCollection) SweepStuckCollections(ctx context.Context, db string, staleAfter time.Duration) (service.CollectionSweepResult, error) {
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (service.CollectionSweepResult, error) {
		sweeper, ok := s.(service.CollectionSweeper)
		if !ok {
			return service.CollectionSweepResult{}, notImplemented("collection", "")
		}
		return sweeper.SweepStuckCollections(ctx, db, staleAfter)
	})
}

// DropCollectionMetered implements service.CollectionDropMeter.
func (c *homeCollection) DropCollectionMetered(ctx context.Context, req *service.DropCollectionRequest) (int64, error) {
	defer c.work.changed(c.tenant)
	return inHomeCollection(ctx, c, func(s service.CollectionServicer) (int64, error) {
		meter, ok := s.(service.CollectionDropMeter)
		if !ok {
			return 0, notImplemented("collection", "")
		}
		return meter.DropCollectionMetered(ctx, req)
	})
}

// homeIndex is the index service of a database whose collections are in the
// tenant's home. The explicit index API's indexes are in the shared store with
// the records they cover, the indexes the collections declare are in the home,
// and a name belongs to one of the two catalogs.
type homeIndex struct {
	shared service.IndexServicer
	open   homeOpener
	ns     string
	fence  databaseFence
}

// homeIndexUndoTimeout bounds the removal of an index whose create is refused.
const homeIndexUndoTimeout = 30 * time.Second

// Compile-time interface checks.
var (
	_ service.IndexServicer = (*homeIndex)(nil)
	_ service.IndexServicer = (*homeCollectionIndex)(nil)
)

// inHomeIndex runs fn over the index service of x's database in the tenant's
// home. A home with no index engine answers the zero value and absent.
func inHomeIndex[T any](ctx context.Context, x *homeIndex, absent error, fn func(service.IndexServicer) (T, error)) (T, error) {
	return inHome(ctx, x.open, func(home *DatabaseServices) (T, error) {
		idx := x.fence.apply(home, x.ns, true).Index
		if idx == nil {
			var zero T
			return zero, absent
		}
		return fn(idx)
	})
}

// readIndex runs read over the shared catalog's index, or over the home's when
// the shared catalog has none of that name.
func readIndex[T any](ctx context.Context, x *homeIndex, read func(service.IndexServicer) (T, error)) (T, error) {
	out, err := read(x.shared)
	if _, missing := errors.AsType[*service.IndexNotFoundError](err); !missing {
		return out, err
	}
	return inHomeIndex(ctx, x, err, read)
}

// Query implements service.IndexServicer.
func (x *homeIndex) Query(ctx context.Context, name string, value []byte) ([][]byte, error) {
	return readIndex(ctx, x, func(s service.IndexServicer) ([][]byte, error) { return s.Query(ctx, name, value) })
}

// Scan implements service.IndexServicer.
func (x *homeIndex) Scan(ctx context.Context, name string, start, end []byte) (map[string][][]byte, error) {
	return readIndex(ctx, x, func(s service.IndexServicer) (map[string][][]byte, error) { return s.Scan(ctx, name, start, end) })
}

// Page implements service.IndexServicer.
func (x *homeIndex) Page(ctx context.Context, req index.IndexPageRequest) (*index.Page, error) {
	return readIndex(ctx, x, func(s service.IndexServicer) (*index.Page, error) { return s.Page(ctx, req) })
}

// ListIndexes implements service.IndexServicer: the names of both catalogs, in
// name order.
func (x *homeIndex) ListIndexes(ctx context.Context) ([]string, error) {
	names, err := x.shared.ListIndexes(ctx)
	if err != nil {
		return nil, err
	}
	home, err := inHomeIndex(ctx, x, nil, func(s service.IndexServicer) ([]string, error) { return s.ListIndexes(ctx) })
	if err != nil {
		return nil, err
	}
	names = slices.Concat(names, home)
	slices.Sort(names)
	return slices.Compact(names), nil
}

// CreateIndex implements service.IndexServicer: the index is built in the
// shared store, unless a collection in the home holds the name. A collection
// that takes the name at the same moment looks here once its index exists, as
// this looks in the home, so one of the two sees the other and gives way.
func (x *homeIndex) CreateIndex(ctx context.Context, name, fieldName string, cfg index.IndexConfig) error {
	inHome := func(ctx context.Context) error {
		_, err := inHomeIndex(ctx, x, nil, func(s service.IndexServicer) (struct{}, error) {
			return struct{}{}, refuseHeldName(ctx, s, name, cfg.Owner)
		})
		return err
	}
	if err := inHome(ctx); err != nil {
		return err
	}
	before, err := x.shared.ListIndexes(ctx)
	if err != nil {
		return err
	}
	if err := x.shared.CreateIndex(ctx, name, fieldName, cfg); err != nil {
		return err
	}
	err = inHome(ctx)
	if err == nil || slices.Contains(before, name) {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), homeIndexUndoTimeout)
	defer cancel()
	return errors.Join(err, x.shared.DropOwnedIndex(ctx, name, cfg.Owner))
}

// DropIndex implements service.IndexServicer.
func (x *homeIndex) DropIndex(ctx context.Context, name string) error {
	return x.drop(ctx, func(s service.IndexServicer) error { return s.DropIndex(ctx, name) })
}

// DropOwnedIndex implements service.IndexServicer.
func (x *homeIndex) DropOwnedIndex(ctx context.Context, name, owner string) error {
	return x.drop(ctx, func(s service.IndexServicer) error { return s.DropOwnedIndex(ctx, name, owner) })
}

// drop drops an index from the catalog that holds it: the other one has none
// of that name, and dropping an absent index is a success.
func (x *homeIndex) drop(ctx context.Context, drop func(service.IndexServicer) error) error {
	if _, err := inHomeIndex(ctx, x, nil, func(s service.IndexServicer) (struct{}, error) { return struct{}{}, drop(s) }); err != nil {
		return err
	}
	return drop(x.shared)
}

// homeCollectionIndex is the index service a home's collection service builds
// its indexes with: the home's own, refusing a name the explicit index API
// holds in the shared store.
type homeCollectionIndex struct {
	service.IndexServicer
	shared func() service.IndexServicer
}

// CreateIndex implements service.IndexServicer. The shared catalog is read
// once the index exists (see homeIndex.CreateIndex); a refused collection
// create removes the indexes it built.
func (x *homeCollectionIndex) CreateIndex(ctx context.Context, name, fieldName string, cfg index.IndexConfig) error {
	if err := x.IndexServicer.CreateIndex(ctx, name, fieldName, cfg); err != nil {
		return err
	}
	if shared := x.shared(); shared != nil {
		return refuseHeldName(ctx, shared, name, cfg.Owner)
	}
	return nil
}

// unrecordedOwner is an owner no index is recorded under: the explicit index
// API records the empty owner, and a collection one of index.CollectionOwner.
const unrecordedOwner = "home-index-name-check"

// refuseHeldName returns an *index.OwnershipError when idx holds an index
// named name. An owner-checked drop under an owner no index has removes
// nothing and reports the recorded one, from the apply path, so it also sees
// an index created just before on another node.
func refuseHeldName(ctx context.Context, idx service.IndexServicer, name, requested string) error {
	err := idx.DropOwnedIndex(ctx, name, unrecordedOwner)
	if own, held := errors.AsType[*index.OwnershipError](err); held {
		return &index.OwnershipError{Name: name, Owner: own.Owner, Requested: requested}
	}
	return err
}

// homeCollectionRecords lists the records of one database in a tenant's home,
// whose keys carry the database's namespace ns.
type homeCollectionRecords struct {
	kv openedHomeKV
	ns string
}

// ListAll implements collectionRecords.
func (h *homeCollectionRecords) ListAll(ctx context.Context, prefix string) ([]string, error) {
	keys, err := h.kv.ListAll(ctx, h.ns+prefix)
	for i, key := range keys {
		keys[i] = strings.TrimPrefix(key, h.ns)
	}
	return keys, err
}

// openedHomeKV is the raw key-value store of a tenant's home, opened for each
// call: what the drop fence's marker and the collection work journal are
// read and written through, by callers that hold it longer than one
// operation.
type openedHomeKV struct {
	open homeOpener
}

// Compile-time interface checks.
var (
	_ service.ReclaimKV = (*openedHomeKV)(nil)
	_ collectionWorkKV  = (*openedHomeKV)(nil)
)

// Scan implements collectionWorkKV.
func (h *openedHomeKV) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	return inHome(ctx, h.open, func(s *DatabaseServices) (map[string][]byte, error) { return s.KV.Scan(ctx, prefix) })
}

// ListAll implements service.ReclaimKV.
func (h *openedHomeKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	return inHome(ctx, h.open, func(s *DatabaseServices) ([]string, error) { return s.KV.ListAll(ctx, prefix) })
}

// Get implements service.ReclaimKV.
func (h *openedHomeKV) Get(ctx context.Context, key string) ([]byte, error) {
	return inHome(ctx, h.open, func(s *DatabaseServices) ([]byte, error) { return s.KV.Get(ctx, key) })
}

// Put implements service.ReclaimKV.
func (h *openedHomeKV) Put(ctx context.Context, key string, value []byte) error {
	_, err := inHome(ctx, h.open, func(s *DatabaseServices) (struct{}, error) { return struct{}{}, s.KV.Put(ctx, key, value) })
	return err
}

// Delete implements service.ReclaimKV.
func (h *openedHomeKV) Delete(ctx context.Context, key string) error {
	_, err := inHome(ctx, h.open, func(s *DatabaseServices) (struct{}, error) { return struct{}{}, s.KV.Delete(ctx, key) })
	return err
}

// PutIfAbsent implements service.ReclaimKV.
func (h *openedHomeKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return inHome(ctx, h.open, func(s *DatabaseServices) (bool, error) { return s.KV.PutIfAbsent(ctx, key, value) })
}

// CompareAndSwap implements service.ReclaimKV.
func (h *openedHomeKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return inHome(ctx, h.open, func(s *DatabaseServices) (bool, error) { return s.KV.CompareAndSwap(ctx, key, expected, next) })
}

// CompareAndDelete implements service.ReclaimKV.
func (h *openedHomeKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return inHome(ctx, h.open, func(s *DatabaseServices) (bool, error) { return s.KV.CompareAndDelete(ctx, key, expected) })
}
