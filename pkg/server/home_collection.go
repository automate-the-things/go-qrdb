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
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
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

	// HomeServices returns the engines of tenantID's home for a caller that
	// holds them longer than one operation: each call opens the home and
	// releases it, and is refused while the home cannot be opened. The
	// pointer is the same at every call.
	HomeServices(tenantID string) (*DatabaseServices, error)

	// SweepServices returns the MVCC and time-series engines of tenantID's
	// home for the node's schedulers: their calls do not keep an idle home
	// open, and are refused once it is closed.
	SweepServices(tenantID string) *DatabaseServices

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

// homeOf returns the opener of the home that holds tenantID's databases,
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
func (r *restServiceRegistry) homeCollections(view *DatabaseServices, tenantID, db string, isolation tenant.IsolationType, fence databaseFence) *DatabaseServices {
	open := r.homeOf(tenantID, isolation)
	if open == nil {
		return view
	}
	view.homeRecords = &homeCollectionRecords{kv: openedHomeKV{open}, ns: tenant.ComposeNamespace(tenantID, db)}
	view.Collection = &homeCollection{
		open: open, cache: r.homeCollectionCache, work: r.homeWork,
		tenant: tenantID, db: db, fence: fence,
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
