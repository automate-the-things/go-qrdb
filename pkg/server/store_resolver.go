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

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// storeResolver tells DROP DATABASE (service.KeyspaceReclaimService) which
// store holds a database's data: where its keys are reclaimed from, and where
// its drop fence is written.
//
// For the reclamation only ONE isolation mode moves keys off the system
// store: IsolationVolume, whose databases share a dedicated per-tenant Host.
// The others either share the system store (prefix and barrier isolation,
// and the system tenant) or give the database a store of its own, where the
// composite prefix is never written -- so scanning the system store for it
// finds nothing and costs one read per prefix.
//
// The drop fence adds IsolationRaft: a raft-isolated database's writes are
// proposed to its own shard and carry their guard there, so the fence that
// guard reads has to be written into that shard, not the system store.
//
// That is why the answers are a store and a boolean rather than a full copy
// of restServiceRegistry.resolve's branching: the teardown needs to know
// where the data IS, not which service set may serve a request.
type storeResolver struct {
	hosts   tenantServicesSource
	raft    raftFenceSource
	barrier homeFenceSource
	// homes, when set, is the registry whose standalone tenant homes
	// (homeSourceOf) hold a barrier tenant's collections: it is asked before
	// barrier.
	homes *seal.BarrierRegistry
	// homesOnly reports a node with neither tenant hosts nor a Raft backend,
	// resolved only for its standalone homes: every database's data store is
	// the system store, as on a node with no resolver.
	homesOnly    bool
	tenantSvc    tenant.TenantServicer
	systemTenant string
	// objstore reports whether the catalog records (tenantID, db) as a
	// `backend: objstore` database. Such a database is served from its own
	// object-storage engine under every isolation (resolveObjstoreDatabase),
	// never from the tenant's host, shard or home group, so its drop fence is
	// the system store's: its data lives in the provider and is reclaimed by
	// the namespace release. Nil means no database is objstore.
	objstore func(ctx context.Context, tenantID, db string) (bool, error)
	// ownStore reports whether the catalog records (tenantID, db) as a
	// database served from a store of its own (recordHasOwnStore), which holds
	// its collections too. Nil means no database is.
	ownStore func(ctx context.Context, tenantID, db string) (bool, error)
}

// hasOwnStore reports whether (tenantID, db) is served from a store of its
// own, so none of its collections is in the tenant's home. A lookup error is
// returned, never read as either answer.
func (r *storeResolver) hasOwnStore(ctx context.Context, tenantID, db string) (bool, error) {
	if r.ownStore == nil {
		return false, nil
	}
	return r.ownStore(ctx, tenantID, db)
}

// isObjstore reports whether (tenantID, db) is a `backend: objstore`
// database. A lookup error is returned, never read as "not objstore".
func (r *storeResolver) isObjstore(ctx context.Context, tenantID, db string) (bool, error) {
	if r.objstore == nil {
		return false, nil
	}
	return r.objstore(ctx, tenantID, db)
}

// raftFenceSource is the one method the resolver needs from
// RaftBackendFactory: a dedicated shard's engines, resolved even while its
// replicated placement entry is marked dropping (see FenceServices).
type raftFenceSource interface {
	FenceServices(ctx context.Context, tenantID, db, incarnation string) (*DatabaseServices, error)
}

// homeFenceSource is the one method the resolver needs from
// RaftBackendFactory for a barrier tenant: the engines of the tenant's home
// group (database.TenantHomeName), the group the tenant's logs are proposed
// to (service.LogGroupSource.TenantHomeGroup) and so the group whose state
// machine evaluates their drop fence (OpGuarded).
type homeFenceSource interface {
	Services(ctx context.Context, tenantID, db string) (*DatabaseServices, error)
}

// Compile-time check: the production source is the factory.
var _ raftFenceSource = (*RaftBackendFactory)(nil)

// tenantServicesSource is the one method the resolver needs from
// TenantHostRegistry: resolve a tenant's per-tenant Host to its un-namespaced
// data-plane engines. Taking the narrow interface rather than the concrete
// registry is what lets the routing decision be tested without standing up a
// per-tenant barrier, a Raft Host and an on-disk volume.
type tenantServicesSource interface {
	Services(ctx context.Context, tenantID string) (*DatabaseServices, error)
}

// Compile-time check: the production source is the registry.
var _ tenantServicesSource = (*TenantHostRegistry)(nil)

// Compile-time interface check.
var _ service.StoreResolver = (*storeResolver)(nil)

// ReclaimTarget returns the per-tenant Host's engines for a volume-isolated
// tenant, and reports dedicated=false for every other tenant so the caller
// uses the system store.
//
// An unknown tenant (tenant.ErrTenantNotFound) is NOT an error. A database
// outlives the tenant record in exactly the case that matters -- a teardown
// -- and refusing to reclaim because the record has already gone would leak
// the keyspace permanently. The system store is the right answer there,
// because a tenant that was never provisioned was never given a Host. Any
// other lookup failure is returned.
func (r *storeResolver) ReclaimTarget(ctx context.Context, tenantID string) (service.ReclaimTarget, bool, error) {
	if isNilTenantServices(r.hosts) || r.tenantSvc == nil || tenantID == "" || tenantID == r.systemTenant {
		return service.ReclaimTarget{}, false, nil
	}
	info, err := r.tenantSvc.GetTenant(ctx, tenantID)
	if errors.Is(err, tenant.ErrTenantNotFound) {
		return service.ReclaimTarget{}, false, nil
	}
	if err != nil {
		// A lookup that FAILED is not a tenant that does not exist: the
		// tenant may well be volume-isolated, and scanning the system store
		// for its keys would report a drop over data still on its Host.
		return service.ReclaimTarget{}, true, err
	}
	if info == nil || info.EffectiveIsolationType() != tenant.IsolationVolume {
		return service.ReclaimTarget{}, false, nil
	}
	svcs, err := r.hosts.Services(ctx, tenantID)
	if err != nil {
		// The tenant IS volume-isolated and its Host is unreachable, so the
		// system store is the wrong place to look and reporting success would
		// report a drop over data that is still there. Surface it: the drop
		// fails, the database and its data are untouched, and re-issuing the
		// drop once the Host is available completes it.
		return service.ReclaimTarget{}, true, err
	}
	hostCompaction, _ := svcs.MVCC.(service.CompactionStateStore)
	return service.ReclaimTarget{
		KV:         svcs.KV,
		Index:      svcs.Index,
		Vector:     svcs.Vector,
		Compaction: hostCompaction,
	}, true, nil
}

// FenceTarget returns the store holding the (tenantID, db) database's data,
// for its drop fence: the per-tenant Host for a volume-isolated tenant, the
// database's own shard for a raft-isolated one, the tenant's home group for
// a barrier-isolated one on a node that has it (its logs are proposed and
// fenced there; go-qrdb#1655), and dedicated=false -- the system store --
// for everything else.
//
// Only a tenant that does not exist (tenant.ErrTenantNotFound) falls back
// to the system store, for the reason ReclaimTarget gives: a database
// outlives its tenant record exactly during a teardown, and a tenant never
// provisioned was never given a store of its own. Any OTHER lookup failure
// is returned: answering it with the system store would fence, or mark
// live, a store the database's writes are not guarded in. So is an
// isolation mode whose store this composition cannot reach.
//
// A raft-isolated database whose shard is unknown to this node reports a
// dedicated store that does not exist. That is the state a database is in
// while it is being created, before its shard is placed, and there is no
// marker to set in a shard that does not exist yet; a drop refuses it (see
// KeyspaceReclaimService.FenceDatabaseKeyspace) rather than fencing a store
// the database's writes are not guarded in. A shard the name resolves to
// while the catalog records another incarnation, or none, is not
// incarnation's: it is refused with *database.DropSupersededError (see
// RaftBackendFactory.FenceServices).
func (r *storeResolver) FenceTarget(ctx context.Context, tenantID, db, incarnation string) (service.FenceStore, bool, error) {
	if r.homesOnly || r.tenantSvc == nil || tenantID == "" || tenantID == r.systemTenant {
		return service.FenceStore{}, false, nil
	}
	info, err := r.tenantSvc.GetTenant(ctx, tenantID)
	if errors.Is(err, tenant.ErrTenantNotFound) {
		return service.FenceStore{}, false, nil
	}
	if err != nil {
		return service.FenceStore{}, true, err
	}
	if info == nil {
		return service.FenceStore{}, false, nil
	}
	isolation := info.EffectiveIsolationType()
	if isolation == tenant.IsolationVolume || isolation == tenant.IsolationRaft {
		// A `backend: objstore` database holds none of its data in the
		// tenant's host or in a shard of its own: it is fenced in the
		// system store, as every other isolation's databases are.
		objstore, err := r.isObjstore(ctx, tenantID, db)
		if err != nil {
			return service.FenceStore{}, true, err
		}
		if objstore {
			return service.FenceStore{}, false, nil
		}
	}
	switch isolation {
	case tenant.IsolationVolume:
		if isNilTenantServices(r.hosts) {
			return service.FenceStore{}, true, &rest.IsolationBackendUnavailableError{TenantID: tenantID, Isolation: string(isolation)}
		}
		svcs, err := r.hosts.Services(ctx, tenantID)
		if err != nil {
			return service.FenceStore{}, true, err
		}
		return service.FenceStore{KV: svcs.KV}, true, nil
	case tenant.IsolationRaft:
		if r.raft == nil {
			return service.FenceStore{}, true, &rest.IsolationBackendUnavailableError{TenantID: tenantID, Isolation: string(isolation)}
		}
		svcs, err := r.raft.FenceServices(ctx, tenantID, db, incarnation)
		if errors.Is(err, ErrRaftDatabaseUnknown) {
			return service.FenceStore{PerDatabase: true}, true, nil
		}
		if err != nil {
			return service.FenceStore{}, true, err
		}
		return service.FenceStore{KV: svcs.KV, PerDatabase: true}, true, nil
	default:
		// Prefix and barrier isolation: the system-store marker decides
		// which drop owns the name, and guards the vectors, which are local
		// to the node in a barrier tenant's home too. A barrier tenant's
		// data and logs are fenced in its home, by LogFenceTarget.
		return service.FenceStore{}, false, nil
	}
}

// LogFenceTarget returns the store holding the drop-fence marker the
// (tenantID, db) database's home writes are guarded by, when that is not the
// store FenceTarget answers. A barrier tenant's databases are in its home,
// and its verifiable logs are proposed to its home group: the home's state
// machine evaluates their drop fence, so their marker goes there; the home
// holds every one of the tenant's databases, so it is not per-database. That
// includes a `backend: objstore` database: its KV and collections are served
// from its own object-storage store, but the verifiable-log service still
// routes its logs to the home group, so its log marker goes there too
// (FenceTarget's system-store marker does not guard those writes). A
// standalone node's logs are in the tenant barrier's own store, which checks
// the incarnation is live rather than reading a marker; its databases'
// marker is in the standalone home, and a database with a store of its own,
// which holds its collections, has none there. A node with no tenant homes
// answers false like every other isolation: no second marker. On a node with
// homes, a home group that is not there is an error for a database whose
// data belongs in it: its create would leave it unguarded.
func (r *storeResolver) LogFenceTarget(ctx context.Context, tenantID, db, incarnation string) (service.FenceStore, bool, error) {
	open, err := r.homeOf(ctx, tenantID)
	if err != nil {
		return service.FenceStore{}, true, err
	}
	if open == nil {
		return service.FenceStore{}, false, nil
	}
	if homeSourceOf(r.homes) != nil {
		if own, err := r.hasOwnStore(ctx, tenantID, db); err != nil || own {
			return service.FenceStore{}, err != nil, err
		}
		return service.FenceStore{KV: &openedHomeKV{open: open}}, true, nil
	}
	svcs, release, err := open(ctx)
	if errors.Is(err, ErrRaftDatabaseUnknown) {
		own, lookupErr := r.hasOwnStore(ctx, tenantID, db)
		if own && lookupErr == nil {
			return service.FenceStore{}, false, nil
		}
		return service.FenceStore{}, true, errors.Join(err, lookupErr)
	}
	if err != nil {
		return service.FenceStore{}, true, err
	}
	defer release()
	return service.FenceStore{KV: svcs.KV}, true, nil
}

// HomeReclaimTarget is the reclaim service's optional home capability: the
// engines of tenantID's home, held open until release is called, for the
// reclamation of a dropped database. ok is false for a tenant that has no
// home here; a home that cannot be opened is an error.
func (r *storeResolver) HomeReclaimTarget(ctx context.Context, tenantID string) (service.ReclaimTarget, func(), bool, error) {
	open, err := r.homeOf(ctx, tenantID)
	if err != nil || open == nil {
		return service.ReclaimTarget{}, nil, false, err
	}
	svcs, release, err := open(ctx)
	if err != nil {
		return service.ReclaimTarget{}, nil, false, err
	}
	// A standalone home's vectors are reclaimed through the service its
	// databases write them through: the two exclude each other by its locks.
	vectors := svcs.Vector
	if local := homeSourceOf(r.homes); local != nil {
		each, err := local.HomeServices(tenantID)
		if err != nil {
			release()
			return service.ReclaimTarget{}, nil, false, err
		}
		vectors = each.Vector
	}
	homeCompaction, _ := svcs.MVCC.(service.CompactionStateStore)
	return service.ReclaimTarget{KV: svcs.KV, Index: svcs.Index, Vector: vectors, Compaction: homeCompaction}, release, true, nil
}

// homeOf returns the opener of tenantID's home, bound to the tenant's
// incarnation, or nil for a tenant that is not barrier isolated and on a node
// with no tenant homes. With no tenant service every tenant but the system
// tenant is barrier isolated, as restServiceRegistry.resolveTenant decides. A home group is
// opened with no check that this replica has caught up: a marker is read and
// written, and keys are deleted, through the group.
func (r *storeResolver) homeOf(ctx context.Context, tenantID string) (homeOpener, error) {
	local := homeSourceOf(r.homes)
	if (r.barrier == nil && local == nil) || tenantID == "" || tenantID == r.systemTenant {
		return nil, nil
	}
	if r.tenantSvc != nil {
		info, err := r.tenantSvc.GetTenant(ctx, tenantID)
		if errors.Is(err, tenant.ErrTenantNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if info == nil || info.EffectiveIsolationType() != tenant.IsolationBarrier {
			return nil, nil
		}
	}
	if local != nil {
		return boundHomeOpener(r.homes, tenantID, localHomeOpener(local, tenantID)), nil
	}
	return boundHomeOpener(r.homes, tenantID, func(ctx context.Context) (*DatabaseServices, func(), error) {
		svcs, err := r.barrier.Services(ctx, tenantID, database.TenantHomeName)
		return svcs, func() {}, err
	}), nil
}

// isNilTenantServices reports whether the source is absent, including the
// typed-nil case a *TenantHostRegistry stored in the interface produces when
// the server was configured without one.
func isNilTenantServices(s tenantServicesSource) bool {
	if s == nil {
		return true
	}
	reg, ok := s.(*TenantHostRegistry)
	return ok && reg == nil
}
