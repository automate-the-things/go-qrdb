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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// errNotDedicatedDatabaseBarrier is a sentinel returned by
// resolveDedicatedDatabaseBarrier when the (tenant, db) pair is not a
// database with its own dedicated-store encryption barrier, so resolve falls
// through to the shared-store resolution path unchanged.
var errNotDedicatedDatabaseBarrier = errors.New("server: database has no dedicated barrier store")

// restServiceRegistry is the concrete implementation of rest.ServiceRegistry.
// It bridges the per-database DatabaseServiceRegistry with the per-tenant
// TenantServicer and BarrierRegistry to enforce (tenant, db) request scoping
// with per-tenant keyspace isolation.
//
// Tenant resolution order:
//  1. Look up the tenant via tenantSvc.GetTenant. Unknown tenant →
//     TenantNotFoundError (404). When no tenantSvc is configured, the lookup
//     is skipped and any tenant name is accepted (backward-compatible).
//  2. When a BarrierRegistry is configured and the tenant uses IsolationBarrier,
//     validate that the tenant's barrier is not sealed.
//  3. The database is resolved from the DatabaseServiceRegistry. When the
//     database is not found, DatabaseNotFoundError is returned.
//  4. Every (tenant, db) pair — including the bootstrap (system, "system")
//     pair — receives a namespace-prefixed service set so that each database's
//     keys are physically separated under the shared Raft state machine.
//
// Both IsolationBarrier and IsolationPrefix modes use namespace prefixing for
// keyspace separation. The difference is that IsolationBarrier additionally
// validates the per-tenant cryptographic barrier (when the seal subsystem is
// configured). The IsolationType name reflects what the admin is configuring
// from their perspective.
//
// restServiceRegistry is safe for concurrent use.
type restServiceRegistry struct {
	dbReg        *DatabaseServiceRegistry
	barrierReg   *seal.BarrierRegistry
	tenantSvc    tenant.TenantServicer
	catalog      DatabaseCatalog
	tenantHosts  *TenantHostRegistry
	raftBackend  *RaftBackendFactory
	accountant   *quota.Accountant
	systemTenant string

	// sqlDefaultDB is the configured default SQL database name (the dbname
	// every MySQL/PostgreSQL wire client connects with unless it names
	// another). Like the registry's own DefaultName, it EXISTS for every
	// provisioned tenant without a per-tenant create: the composite
	// "<tenant>/<db>/" namespace applied by resolve keeps each tenant's view
	// of it fully disjoint, so treating it as universal grants no
	// cross-tenant access -- it only spares every tenant an explicit
	// CREATE DATABASE for the name the wire protocols already advertise.
	// Empty when the server has no SQL surface configured.
	sqlDefaultDB string

	// dbManager resolves a database's own configuration (barrier, dedicated
	// store, backend type) so resolve can route a database that carries its
	// OWN encryption barrier -- independent of the owning tenant's isolation
	// mode -- to its dedicated encrypting store. nil when the server was not
	// configured with a database manager, in which case no database can have
	// a dedicated barrier store and resolve behaves exactly as before.
	dbManager *database.Manager

	// dedicatedStore caches the per-database service bundles built by
	// resolveDedicatedDatabaseBarrier for the non-raft (direct encrypting
	// Backend()) case. Always non-nil; unused when dbManager is nil.
	dedicatedStore *dedicatedStoreServiceCache

	// reclaimOrigin identifies this node on the reclaim-job index entries
	// its TableServices publish (service.ReclaimIndexEntry.Origin), so a job
	// in a store local to this node is swept here. See withReclaimOrigin.
	reclaimOrigin string

	// collections caches the (tenant, db)-namespaced collection services
	// applyComposite builds over the wrapped engines. Always non-nil. Like
	// dedicatedStore, its entries carry process-local increment ID
	// generators, so its lifetime is observable -- see
	// compositeCollectionCache and Server.buildServiceRegistry.
	collections *compositeCollectionCache

	// clusterSeal refuses a tenant or database whose cluster seal record is
	// sealed, and ends a watch when its barrier is sealed or this node is cut
	// off. nil when the server enforces no cluster seals.
	clusterSeal ClusterSeal
	// nodeRefusal reports why this node refuses every request (its
	// sealed-window probe sealed: a sealed node or a quarantined one), or
	// nil. nil when the server has no sealed-window probe.
	nodeRefusal func() error
	// streamAdmitter re-admits a watch's identity before each event, so a
	// stream opened before its tenant was suspended ends on its next
	// event. nil when the server runs no auth middleware.
	streamAdmitter service.StreamAdmitter

	// sqliteAdm gates the write that creates a SQLite VFS database and
	// counts it in the tenant's sqlite_databases usage (row #926, o1; see
	// withSQLiteAdmission). nil when the tenant service checks no
	// entitlements, provides no quotas or records no usage.
	sqliteAdm *sqliteAdmission

	// collectionMeter holds the collection services this registry builds to
	// their tenant's collection limit. nil when the tenant service records
	// no usage.
	collectionMeter *collectionMeter
}

// withClusterSealRegistry makes the registry enforce cluster seals; see
// WithClusterSeal.
func withClusterSealRegistry(cs ClusterSeal) RESTRegistryOption {
	return func(r *restServiceRegistry) { r.clusterSeal = cs }
}

// withNodeRefusal makes StreamRefusal ask the server's node refusal (the
// sealed-window probe, which a quarantined node reports sealed), so a stream
// that subscribes after a quarantine ended every open stream is refused.
func withNodeRefusal(refusal func() error) RESTRegistryOption {
	return func(r *restServiceRegistry) { r.nodeRefusal = refusal }
}

// withStreamAdmitter installs the admission check every watch the
// registry resolves re-runs before each event it forwards.
func withStreamAdmitter(a service.StreamAdmitter) RESTRegistryOption {
	return func(r *restServiceRegistry) { r.streamAdmitter = a }
}

// NewRESTServiceRegistry creates a rest.ServiceRegistry that resolves
// per-(tenant, db) services from the given database registry, using the
// optional barrier registry for sealed-state enforcement and the optional
// tenant service for IsolationType lookup and unknown-tenant rejection.
//
// When barrierReg is nil, barrier checks are skipped.
// When tenantSvc is nil, tenant lookup and unknown-tenant rejection are skipped
// (backward-compatible with deployments that do not use the tenant service).
// systemTenant is the canonical system tenant name (typically
// tenantid.System), used as the tenant-segment fallback for unscoped
// requests. It is prefixed like any other tenant — it does NOT bypass
// namespace prefixing.
func NewRESTServiceRegistry(
	dbReg *DatabaseServiceRegistry,
	barrierReg *seal.BarrierRegistry,
	systemTenant string,
	opts ...RESTRegistryOption,
) rest.ServiceRegistry {
	return newRESTRegistry(dbReg, barrierReg, systemTenant, opts...)
}

// newRESTRegistry is NewRESTServiceRegistry returning the concrete type, for
// in-package callers that need more than the rest.ServiceRegistry surface
// (the reclaim-store resolver).
func newRESTRegistry(
	dbReg *DatabaseServiceRegistry,
	barrierReg *seal.BarrierRegistry,
	systemTenant string,
	opts ...RESTRegistryOption,
) *restServiceRegistry {
	r := &restServiceRegistry{
		dbReg:          dbReg,
		barrierReg:     barrierReg,
		systemTenant:   systemTenant,
		dedicatedStore: newDedicatedStoreServiceCache(),
		collections:    newCompositeCollectionCache(),
	}
	for _, opt := range opts {
		opt(r)
	}
	r.sqliteAdm = newSQLiteAdmission(r.tenantSvc)
	r.collectionMeter = newCollectionMeter(r.tenantSvc, r.countTenantCollections)
	r.collections.meter = r.collectionMeter
	r.dedicatedStore.meter = r.collectionMeter
	if r.raftBackend != nil {
		r.raftBackend.collectionMeter.bind(r.collectionMeter)
	}
	return r
}

// RESTRegistryOption configures optional restServiceRegistry dependencies.
type RESTRegistryOption func(*restServiceRegistry)

// WithTenantServicer sets the tenant service used to look up tenant metadata
// (including IsolationType) and reject requests for unknown tenants.
func WithTenantServicer(svc tenant.TenantServicer) RESTRegistryOption {
	return func(r *restServiceRegistry) {
		r.tenantSvc = svc
	}
}

// WithSharedSQLDefaultDatabase marks the configured default SQL database
// name as existing for every tenant; see restServiceRegistry.sqlDefaultDB.
func WithSharedSQLDefaultDatabase(name string) RESTRegistryOption {
	return func(r *restServiceRegistry) {
		r.sqlDefaultDB = name
	}
}

// withTenantHostRegistry sets the per-tenant volume Host registry. When
// configured, IsolationVolume tenants are routed to their dedicated per-tenant
// Raft Host (full engines on the tenant's own DataRoot) instead of the shared
// system service set. Prefix/barrier/system tenants are unaffected. It is the
// REST-registry-level counterpart of the server-level WithTenantHostRegistry.
func withTenantHostRegistry(reg *TenantHostRegistry) RESTRegistryOption {
	return func(r *restServiceRegistry) {
		r.tenantHosts = reg
	}
}

// withRaftBackendFactory sets the dedicated per-database raft shard factory.
// When configured, IsolationRaft tenants are routed to their database's
// dedicated Raft shard on the shared system Host (full engines on the tenant's
// own DataRoot) instead of the shared system service set. Other isolation modes
// are unaffected.
func withRaftBackendFactory(f *RaftBackendFactory) RESTRegistryOption {
	return func(r *restServiceRegistry) {
		r.raftBackend = f
	}
}

// withQuotaAccountant sets the storage-byte quota accountant. When configured,
// the resolved KV and MVCC servicers for any non-system tenant with a positive
// MaxStorageBytes limit are wrapped so writes are enforced and accounted before
// commit. Tenants with no limit (or the system tenant) are left unwrapped, so
// the hot path is unaffected for unlimited workloads.
func withQuotaAccountant(acct *quota.Accountant) RESTRegistryOption {
	return func(r *restServiceRegistry) {
		r.accountant = acct
	}
}

// WithRegistryDatabaseManager backs the registry with a database.Manager: the
// manager is both the registry's DatabaseCatalog and the source of each
// database's managed record (lifecycle state, drop incarnation, sealed state
// and own barrier/dedicated-store configuration). When configured, a database that
// carries its own encryption barrier over its own dedicated store (an
// explicit --data-dir, or Backend == database.BackendRaft) is routed to that
// dedicated encrypting store by resolve, independent of the owning tenant's
// isolation mode. See resolveDedicatedDatabaseBarrier.
//
// One record lookup decides a resolution, and the record's drop fence guards
// every write a resolved handle makes, so a write held across DROP DATABASE
// is refused rather than landing after reclamation or in a same-named
// replacement. A nil manager leaves the registry unchanged. An option listed
// after this one may still replace the catalog (tests do).
func WithRegistryDatabaseManager(mgr *database.Manager) RESTRegistryOption {
	return func(r *restServiceRegistry) {
		if mgr == nil {
			return
		}
		r.dbManager = mgr
		r.catalog = newManagerCatalog(mgr)
	}
}

// withReclaimOrigin sets this node's identity as recorded on the reclaim-job
// index entries its TableServices publish (go-qrdb#547). It must equal the
// origin the node's reclaim-store resolver compares against, which is why
// both are derived from the same Server (see Server.reclaimOrigin).
func withReclaimOrigin(origin string) RESTRegistryOption {
	return func(r *restServiceRegistry) {
		r.reclaimOrigin = origin
	}
}

// WithDatabaseCatalog sets the catalog used to check whether a database exists
// for a tenant. When configured, any database that exists resolves to a
// namespaced view of the shared service set, even when it is not pre-registered
// in the DatabaseServiceRegistry. When nil, only databases pre-registered in
// the DatabaseServiceRegistry (plus the default database) are resolvable.
func WithDatabaseCatalog(catalog DatabaseCatalog) RESTRegistryOption {
	return func(r *restServiceRegistry) {
		r.catalog = catalog
	}
}

// resolve validates the (tenant, db) pair and returns the DatabaseServices
// wrapped with composite (tenant, db) namespace isolation. Every engine is
// wrapped with a uniform "<tenant>/<db>/" prefix so that each database's keys
// are logically separated under the shared Raft state machine.
func (r *restServiceRegistry) resolve(tenantID, db string) (*DatabaseServices, error) {
	isolation, info, err := r.resolveTenant(tenantID)
	if err != nil {
		return nil, err
	}
	// The tenant's home group is a placement, so the raft branch below would
	// resolve it like any dedicated-raft database and hand a caller with KV
	// permissions the tenant's identity records, past the user and role
	// services. It is reached only through the home store; here it is a
	// database that does not exist.
	if database.IsTenantHome(db) {
		return nil, &rest.DatabaseNotFoundError{TenantID: tenantID, Database: db}
	}
	// The database's catalog record, resolved ONCE: the same lookup refuses
	// a database being dropped and supplies the incarnation its views are
	// guarded by, so no drop can start between the two (see
	// managedDatabase).
	managed, err := r.managedDatabase(tenantID, db)
	if err != nil {
		return nil, err
	}

	// A sealed database fails closed on every engine, whichever store serves
	// it. This is checked here, ahead of the isolation branches, because most
	// of those stores are shared and nothing on the store itself refuses a
	// request for one sealed database among many.
	// The check reads managed.db, the record above: a second lookup that
	// failed would skip the refusal.
	if err := r.refuseSealedRecord(managed.db, tenantID, db); err != nil {
		return nil, err
	}
	// A record this node does not serve was registered without its store
	// (database.Database.OpenRefusal): refused here, ahead of every store
	// below, so no request reaches its provider.
	if err := refuseUnservedDatabase(managed.db); err != nil {
		return nil, err
	}

	// OD-7: a `backend: objstore` database names its data outside the tenant
	// root, so a volume- or raft-isolated tenant cannot serve it. Refused
	// before any provider I/O; the record stays in the catalog, listed and
	// droppable (drop does not resolve through here).
	if managed.db != nil {
		if err := database.RefuseIsolationConflict(db, managed.db.Config().Backend, isolation); err != nil {
			return nil, err
		}
	}

	// A `backend: objstore` database under shared or dedicated isolation is
	// served from its own store: its data is the provider's. Resolving it
	// first keeps the branches below from serving it from a shared or
	// per-tenant store, where its writes would land while the database
	// reports objstore.
	if svcs, ok := r.resolveObjstoreDatabase(managed.db, tenantID, info); ok {
		return svcs, nil
	}

	// IsolationVolume tenants are backed by a dedicated per-tenant Raft Host on
	// their own DataRoot (full engines, encrypted under the tenant DEK). The
	// per-tenant Host exposes one shard shared by all the tenant's databases;
	// the composite (tenant, db) namespace prefix below keeps each database's
	// keyspace disjoint, exactly as on the shared system shard.
	if isolation == tenant.IsolationVolume {
		// Fail closed: a volume-isolated tenant MUST be served from its dedicated
		// per-tenant Host. When the Host registry is not wired into this server,
		// falling through to the shared-store path below would silently downgrade
		// isolation and strand the tenant's data on the wrong backend.
		if r.tenantHosts == nil {
			return nil, &rest.IsolationBackendUnavailableError{TenantID: tenantID, Isolation: string(tenant.IsolationVolume)}
		}
		exists, err := r.databaseExists(tenantID, db)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, &rest.DatabaseNotFoundError{TenantID: tenantID, Database: db}
		}
		base, err := r.tenantHosts.Services(context.Background(), tenantID)
		if err != nil {
			return nil, err
		}
		fence, err := r.sharedStoreFence(tenantID, db, managed)
		if err != nil {
			return nil, err
		}
		svcs := r.applyQuota(r.applyComposite(base, tenantID, db, fence), tenantID, info)
		svcs.Placement = service.StorePlacementNode
		return svcs, nil
	}

	// IsolationRaft tenants back each database with its OWN dedicated Raft group
	// (shard) on the shared system Host, rooted under the tenant's DataRoot and
	// encrypted under the tenant DEK. Because every database has a dedicated
	// shard, its keyspace is already physically isolated — no composite
	// namespace prefix is applied (unlike the single-shard volume/system case).
	if isolation == tenant.IsolationRaft {
		// Fail closed: a raft-isolated tenant's databases MUST be served from
		// their dedicated Raft shards. When the raft backend factory is not wired
		// into this server, falling through to the shared-store path below would
		// silently downgrade isolation and strand the tenant's data.
		if r.raftBackend == nil {
			return nil, &rest.IsolationBackendUnavailableError{TenantID: tenantID, Isolation: string(tenant.IsolationRaft)}
		}
		// A dedicated-raft database's existence and ownership are authoritative in
		// the REPLICATED placement table, not this node's database manager. The
		// reconciler attaches the shard on every assigned node from the placement
		// entry, but the manager may not have the database open: a raft-isolated
		// tenant's catalog records live in its home store and its databases are
		// opened on first access. Gating on the manager (databaseExists) here
		// would 404 the database on a node that has not opened it even though
		// its shard is attached and holds the data. The RaftBackendFactory
		// resolves (and lazily attaches) the shard from the placement entry keyed
		// by (tenantID, db) — which preserves tenant ownership — so it is the
		// correct existence authority. A genuinely unknown database surfaces as
		// ErrRaftDatabaseUnknown, mapped to a 404 below.
		base, err := r.raftBackend.Services(context.Background(), tenantID, db)
		if err != nil {
			if errors.Is(err, ErrRaftDatabaseUnknown) {
				return nil, &rest.DatabaseNotFoundError{TenantID: tenantID, Database: db}
			}
			return nil, err
		}
		// Every write to the dedicated shard carries the database's drop
		// fence guard, and DROP DATABASE writes the fence into this same
		// shard before tearing it down (KeyspaceReclaimService.
		// FenceDatabaseKeyspace), so a write resolved before the drop and
		// applied after the fence is refused by the shard's own state
		// machine. The replicated placement marker RaftBackendFactory checks
		// at resolution refuses new handles; the guard is what refuses the
		// ones already in hand.
		//
		// The views are wrapped without a namespace (the shard IS the
		// database's keyspace), and Watch and Lease are left exactly as
		// RaftBackendFactory built them. Collection keeps the instance the
		// factory built -- routing it through the composite cache keyed by
		// the empty prefix every raft database shares would thrash that
		// cache -- and carries the guard on the context of its writes.
		// The shard is the incarnation: a database created again under
		// this name gets a new shard, so the guard carries no incarnation
		// and the marker is absent while the database is live.
		fence, err := newDatabaseFence(tenantID, db, "", func() error { return r.raftBackend.RefuseIfDropping(tenantID, db) })
		if err != nil {
			return nil, err
		}
		fenced := fence.apply(base, "", false)
		nameView(fenced, db)
		if base.Collection != nil {
			fenced.Collection = &guardedCollectionService{dbGuard: dbGuard{guard: fence.guard}, inner: base.Collection}
		}
		svcs := r.applyQuota(fenced, tenantID, info)
		svcs.Placement = service.StorePlacementShard
		return svcs, nil
	}

	// A specific database may carry its OWN encryption barrier over its OWN
	// dedicated store (an explicit --data-dir, or Backend == BackendRaft --
	// see database.DatabaseConfig.HasDedicatedStore / DatabaseBarrierManager),
	// independent of the owning tenant's isolation mode. When that applies,
	// the database's own encrypting store is the data-plane authority: its
	// keys physically live in its own encrypted store, never the shared
	// engine, and a sealed database barrier must fail closed rather than
	// falling through to dbReg.Default() below (which would silently serve a
	// different, unencrypted keyspace under the same database name).
	if svcs, err := r.resolveDedicatedDatabaseBarrier(managed.db, tenantID, info); !errors.Is(err, errNotDedicatedDatabaseBarrier) {
		if svcs != nil {
			// svcs can be the cached dedicated-store bundle itself (see
			// resolveObjstoreDatabase): copy before setting the placement.
			placed := *svcs
			placed.Placement = service.StorePlacementNode
			svcs = &placed
		}
		return svcs, err
	}

	// A database is a key-namespace layered over the shared service set, so
	// there is only one underlying *DatabaseServices. A pre-registered set for
	// the named database is used when present (e.g. the default database);
	// otherwise any database that exists for the tenant resolves to a
	// namespaced view of the default service set.
	//
	// That shared set's WAL is under the node key, so a strict tenant is
	// refused here, its implicit default database ("" or the default name)
	// included: only a database with its own dedicated WAL, resolved above,
	// serves its data (G1).
	if err := r.refuseStrictSharedStore(tenantID, db, isolation, info); err != nil {
		return nil, err
	}
	//
	// With a database manager the record read above decides: a name the
	// manager held no record for is not a database here, whatever a later
	// catalog lookup says, so a database created after that read is never
	// served through a view its drop fence does not guard.
	if managed.notFound != nil && !r.implicitDatabase(db) {
		return nil, &rest.DatabaseNotFoundError{TenantID: tenantID, Database: db}
	}
	if r.dbReg.GetOrDefault(db) == nil {
		exists, err := r.databaseExists(tenantID, db)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, &rest.DatabaseNotFoundError{TenantID: tenantID, Database: db}
		}
	}
	return r.resolveShared(tenantID, db, info, managed)
}

// refuseStrictSharedStore refuses (*rest.StrictTenantSharedStoreError) a
// request by a tenant whose effective isolation policy is strict -- its own
// policy, or the cluster floor it inherits -- that would be served from the
// shared node-keyed store. A prefix tenant shares the store by design and the
// system tenant is the node's own, so neither is refused. A floor that cannot
// be read fails closed.
func (r *restServiceRegistry) refuseStrictSharedStore(tenantID, db string, isolation tenant.IsolationType, info *tenant.TenantInfo) error {
	if info == nil || isolation == tenant.IsolationPrefix || tenantID == r.systemTenant {
		return nil
	}
	var floor tenant.ClusterIsolationPolicy
	if reader, ok := r.tenantSvc.(tenant.ClusterIsolationPolicyReader); ok {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		read, err := reader.ClusterIsolationPolicy(ctx)
		cancel()
		if err != nil {
			return err
		}
		floor = read
	}
	if tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy) != tenant.ClusterIsolationPolicyStrict {
		return nil
	}
	return &rest.StrictTenantSharedStoreError{TenantID: tenantID, Database: db}
}

// strictWriteCheck returns the write-time recheck a shared-store view runs
// before each write it proposes: it reads the tenant's record and the
// cluster floor again and refuses (*rest.StrictTenantSharedStoreError, as
// resolve does) once the effective policy is strict, so a handle resolved
// before a tightening cannot keep writing to the node-keyed log. A record or
// floor that cannot be read fails the write closed. It is nil -- no recheck
// -- where resolve never refuses: no tenant record (no tenant service, the
// system-tenant fallback) or the system tenant. A tenant that was prefix at
// resolution still gets the recheck: the exemption is decided on the
// record read at write time, because UpdateTenant can move the tenant to
// barrier and a tightening can then make it strict while this handle is
// in hand.
//
// The recheck is decided at propose time. A write already past it when the
// tightening commits is refused at apply time by the isolation epoch guard
// the same view attaches (strictWriteGuard), on every replica, once guarded
// writes are on. Two residuals remain: a group with guarded writes off (a
// mixed-version group) has only this recheck, and vector writes, which are
// node-local and not proposals, carry no guard.
func (r *restServiceRegistry) strictWriteCheck(tenantID, db string, info *tenant.TenantInfo) func(context.Context) error {
	if r.tenantSvc == nil || info == nil || tenantID == r.systemTenant {
		return nil
	}
	return func(context.Context) error {
		lookupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		current, err := r.tenantSvc.GetTenant(lookupCtx, tenantID)
		cancel()
		if err != nil {
			return err
		}
		if current == nil {
			return &rest.TenantNotFoundError{TenantID: tenantID}
		}
		return r.refuseStrictSharedStore(tenantID, db, current.EffectiveIsolationType(), current)
	}
}

// errIsolationEpochUnreadable fails a shared-store write closed when the
// tenant service cannot read the isolation epochs its guard compares.
var errIsolationEpochUnreadable = errors.New("server: the tenant service cannot read the isolation epochs; the shared-store write is refused")

// strictWriteGuard returns, for a view whose writes recheck carries
// (strictWriteCheck), the guarded write check that closes the in-flight
// residual, and the mapper naming its refusal. The check reads tenantID's
// isolation epochs (tenant.IsolationEpochKeys) and returns a guard
// comparing each to the value read -- an absent key to absence. A
// tightening to strict writes its scope's epoch before its node-key log
// probe, so the write either applied before that, and the probe counts its
// data, or applies after it and the guard refuses it on every replica. A
// refusal on an epoch key is reported as recheck reports it
// (*rest.StrictTenantSharedStoreError) when the tenant is now strict; else
// the guard refusal stands (a benign race with another policy change: the
// client retries). A tenant service that cannot read epochs fails closed.
func (r *restServiceRegistry) strictWriteGuard(tenantID string, recheck func(context.Context) error) (func(context.Context) (service.WriteGuard, error), func(context.Context, *service.WriteGuardRefusedError) error) {
	if recheck == nil {
		return nil, nil
	}
	keys := tenant.IsolationEpochKeys(tenantID)
	guard := func(ctx context.Context) (service.WriteGuard, error) {
		reader, ok := r.tenantSvc.(tenant.IsolationEpochReader)
		if !ok {
			return service.WriteGuard{}, errIsolationEpochUnreadable
		}
		markers, ok := r.tenantSvc.(tenant.IsolationTighteningReader)
		if !ok {
			return service.WriteGuard{}, errIsolationEpochUnreadable
		}
		lookupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		epochs, err := reader.IsolationEpochs(lookupCtx, tenantID)
		if err != nil {
			return service.WriteGuard{}, err
		}
		// The marker is read AFTER the epoch: a tightening writes its
		// marker before its epoch and removes it only after its strict
		// commit, so a writer that read the new epoch sees the marker here
		// or the strict policy in the recheck below.
		tightening, err := markers.IsolationTightening(lookupCtx, tenantID)
		if err != nil {
			return service.WriteGuard{}, err
		}
		if tightening {
			return service.WriteGuard{}, tenant.ErrIsolationTighteningInFlight
		}
		// A tightening committed before this epoch read is refused here; one after it fails the guard.
		if err := recheck(ctx); err != nil {
			return service.WriteGuard{}, err
		}
		compares := make([]service.Compare, 0, len(keys))
		for _, key := range keys {
			compares = append(compares, service.Compare{
				Key:    []byte(key),
				Target: service.CompareValue,
				Result: service.CompareEqual,
				Value:  epochs[key],
			})
		}
		return service.NewWriteGuard(compares...)
	}
	refused := func(ctx context.Context, e *service.WriteGuardRefusedError) error {
		if !slices.Contains(keys, e.Key) {
			return nil
		}
		var strict *rest.StrictTenantSharedStoreError
		if err := recheck(ctx); errors.As(err, &strict) {
			return err
		}
		return nil
	}
	return guard, refused
}

// vectorFenceCheck is the vector view's check-then-write fence: the drop
// fence check, then the write-time isolation recheck.
func (f databaseFence) vectorFenceCheck() func() error {
	if f.writeCheck == nil {
		return f.vectorCheck
	}
	drop, isolation := f.vectorCheck, f.writeCheck
	return func() error {
		if drop != nil {
			if err := drop(); err != nil {
				return err
			}
		}
		return isolation(context.Background())
	}
}

// resolveShared returns (tenant, db)'s composite-namespaced, quota-wrapped
// view of the shared service set: resolve's final branch, without the
// existence check that precedes it there. The reclaim-store resolver uses it
// directly for a job published under service.StorePlacementShared, because
// the existence check reads this NODE's catalog, which a node other than the
// one that created the database does not hold -- while the shared store
// itself is replicated and reachable from every node.
func (r *restServiceRegistry) resolveShared(tenantID, db string, info *tenant.TenantInfo, managed managedRecord) (*DatabaseServices, error) {
	svcs := r.dbReg.GetOrDefault(db)
	if svcs == nil {
		svcs = r.dbReg.Default()
		if svcs == nil {
			return nil, &rest.DatabaseNotFoundError{TenantID: tenantID, Database: db}
		}
	}

	// The composite prefix is uniform and non-empty for every (tenant, db)
	// pair — including the bootstrap (system tenant, "system" database) pair,
	// which yields "system/system/". Every engine is wrapped so that keys are
	// transparently scoped, which keeps each database's keyspace disjoint from
	// every other database and every other tenant.
	fence, err := r.sharedStoreFence(tenantID, db, managed)
	if err != nil {
		return nil, err
	}
	// Resolve refused a strict tenant, but the handle outlives the check: a
	// tightening committed after it (the probe sees an empty implicit
	// database) must still keep this view's writes off the node-keyed log.
	fence.writeCheck = r.strictWriteCheck(tenantID, db, info)
	fence.strictWriteGuard, fence.strictRefusal = r.strictWriteGuard(tenantID, fence.writeCheck)
	out := r.applyQuota(r.applyComposite(svcs, tenantID, db, fence), tenantID, info)
	out.Placement = service.StorePlacementShared
	return out, nil
}

// resolveDedicatedDatabaseBarrier resolves a database that carries its OWN
// encryption barrier over its OWN dedicated (non-raft) store, independent of
// the owning tenant's isolation mode (see database.DatabaseConfig.HasDedicatedStore
// and database.DatabaseBarrierManager). It returns errNotDedicatedDatabaseBarrier
// -- checked with errors.Is -- when the (tenant, db) pair is not such a
// database (no manager configured, no such database, not owned by tenantID,
// no barrier-enabled dedicated store, or a raft-backed database -- raft-backed
// isolation is served exclusively through an IsolationRaft tenant's dedicated
// shard, never through a per-database barrier bolted onto a shared/prefix
// tenant), in which case the caller falls through to the normal
// not-found/shared-store resolution path unchanged. Any other returned error
// is a real, final resolution outcome (including a fail-closed sealed
// backend error) that the caller returns as-is.
//
// Only the non-raft dedicated-store shape (an explicit --data-dir) is served
// here, directly over the database's own encrypting Backend()
// (buildDedicatedStoreServices); it fails closed when the database's barrier
// is sealed rather than falling back to the shared (unencrypted) store.
//
// dbase is resolve's one catalog lookup (managedDatabase), not a second read,
// so a second read that failed or met a drop fence set in between can never
// route the database onto the shared store. A nil record is not dedicated.
func (r *restServiceRegistry) resolveDedicatedDatabaseBarrier(dbase *database.Database, tenantID string, info *tenant.TenantInfo) (*DatabaseServices, error) {
	if dbase == nil {
		return nil, errNotDedicatedDatabaseBarrier
	}

	// Raft-backed isolation is never resolved here: it comes exclusively from
	// an IsolationRaft tenant's dedicated shard (handled above by the
	// tenant.IsolationRaft branch in resolve), never from a per-database
	// barrier layered onto a shared/prefix tenant's database.
	// BarrierOnDataPath excludes it.
	cfg := dbase.Config()
	if !servesFromNodeLocalStore(&cfg) {
		return nil, errNotDedicatedDatabaseBarrier
	}

	return r.applyQuota(r.dedicatedStore.getOrBuild(dbase), tenantID, info), nil
}

// resolveObjstoreDatabase serves a tenant's own `backend: objstore` database
// from its own store, and reports false for every other database. It runs
// ahead of the isolation branches in resolve, so no isolation mode routes an
// objstore database onto a shared or per-tenant store.
//
// dbase is resolve's one catalog lookup (managedDatabase), not a second read:
// a second read that failed, or met a drop fence set in between, would report
// "no such database" and route an objstore database onto the shared store
// with no write guard. A nil record is not an objstore database.
func (r *restServiceRegistry) resolveObjstoreDatabase(dbase *database.Database, tenantID string, info *tenant.TenantInfo) (*DatabaseServices, bool) {
	if dbase == nil || dbase.Config().Backend != database.BackendObjstore {
		return nil, false
	}
	// applyQuota can hand back the cached bundle unchanged (system or
	// unlimited tenant, no accountant), and that bundle is shared by every
	// request: set the placement on a copy, never through the cached pointer.
	out := *r.applyQuota(r.dedicatedStore.getOrBuild(dbase), tenantID, info)
	out.Placement = service.StorePlacementNode
	return &out, true
}

// servesFromNodeLocalStore reports whether a catalogued database is served
// from its own encrypting store on this node (resolveDedicatedDatabaseBarrier)
// rather than from the shared replicated store: a barrier-enabled database
// with a dedicated store that is not raft-backed. Raft-backed isolation is
// never served that way: it comes exclusively from an IsolationRaft tenant's
// dedicated shard, never from a per-database barrier layered onto a
// shared/prefix tenant's database.
//
// A `backend: objstore` database is always served from its own store, the
// object-storage engine over its provider: its data is the provider's,
// never the shared engine's, with or without a barrier. Serving it from the
// shared store would report objstore while its writes landed in the node's
// default engine.
func servesFromNodeLocalStore(cfg *database.DatabaseConfig) bool {
	if cfg.Backend == database.BackendObjstore {
		return true
	}
	return cfg.Barrier != nil && cfg.Barrier.Enabled && cfg.BarrierOnDataPath()
}

// ownedDatabase returns the catalog record for db when tenantID owns it
// (database.Manager.GetOwned, the one ownership rule), and false when there is
// no database manager, no such database, or the database belongs to another
// tenant. A mismatch is "not this database", so a caller never learns
// anything about another tenant's database.
func (r *restServiceRegistry) ownedDatabase(tenantID, db string) (*database.Database, bool) {
	if r.dbManager == nil {
		return nil, false
	}
	dbase, err := r.dbManager.GetOwned(db, tenantID)
	if err != nil {
		return nil, false
	}
	return dbase, true
}

// StreamRefusal implements service.StreamRefuser: why a stream on
// (tenantID, db) may not open, or nil
// while it may: the node is held, cut off or not yet confirmed, or its node
// barrier is sealed; the tenant's barrier is sealed here or by its record; the
// database is sealed here or by its record. It is re-asked once the stream has
// subscribed to the seal stream registry (clusterseal.Streams.SubscribeServing),
// so a seal that lands between the request's resolution and the subscription
// refuses the stream rather than leaving it open.
var _ service.StreamRefuser = (*restServiceRegistry)(nil)

func (r *restServiceRegistry) StreamRefusal(tenantID, db string) error {
	if r.nodeRefusal != nil {
		if err := r.nodeRefusal(); err != nil {
			return err
		}
	}
	if err := clusterSealNodeRefusal(r.clusterSeal); err != nil {
		return err
	}
	if r.barrierReg != nil {
		if sb := r.barrierReg.SystemBarrier(); sb != nil && sb.IsSealed() {
			return &clusterseal.SealedError{Barrier: clusterseal.NodeBarrier()}
		}
	}
	if t := clusterSealTenant(tenantID); t != r.systemTenant {
		if r.clusterSeal != nil && r.clusterSeal.Refuses(clusterseal.TenantBarrier(t)) {
			return &rest.BarrierSealedError{TenantID: tenantID}
		}
		if r.barrierReg != nil {
			if tb, err := r.barrierReg.GetTenant(t); err == nil && tb.IsSealed() {
				return &rest.BarrierSealedError{TenantID: tenantID}
			}
		}
	}
	dbase, ok := r.ownedDatabase(tenantID, db)
	if !ok {
		return nil
	}
	if err := refuseUnservedDatabase(dbase); err != nil {
		return err
	}
	return r.refuseSealedRecord(dbase, tenantID, db)
}

// refuseUnservedDatabase returns the refusal a database was registered with
// instead of an open store (database.Database.OpenRefusal): a catalog record
// whose backend this node does not serve. resolve checks it ahead of every
// store, and StreamRefusal ahead of every stream, so a request or a stream to
// such a database is refused before any store is resolved or opened. A nil
// record (no manager, no such database) is not refused here.
func refuseUnservedDatabase(dbase *database.Database) error {
	if dbase == nil {
		return nil
	}
	return dbase.OpenRefusal()
}

// refuseSealedDatabase returns a *service.BarrierSealedError naming db when
// the caller's database is sealed, and nil otherwise. It is the data-plane
// half of database seal: DatabaseService.SealDatabase marks the database
// sealed, and this refusal is what makes the mark mean anything on the stores
// that do not refuse by themselves -- the shared system shard, a volume
// tenant's host and a raft group. A database opened from disk with a barrier
// starts sealed, so the refusal also holds across a restart until the owner
// unseals it.
//
// It looks the record up itself (ownedDatabase), for callers that hold none
// (StreamRefusal); resolve checks the record it already holds through
// refuseSealedRecord.
func (r *restServiceRegistry) refuseSealedDatabase(tenantID, db string) error {
	dbase, ok := r.ownedDatabase(tenantID, db)
	if !ok {
		return nil
	}
	return r.refuseSealedRecord(dbase, tenantID, db)
}

// refuseSealedRecord is refuseSealedDatabase over a record the caller already
// holds: resolve passes the one record managedDatabase looked up, so a second
// catalog read that fails, or meets a drop fence set in between, can never
// skip the refusal. A nil record (no manager, no such database) is not sealed.
func (r *restServiceRegistry) refuseSealedRecord(dbase *database.Database, tenantID, db string) error {
	if dbase == nil {
		return nil
	}
	if dbase.Status() == database.StatusSealed ||
		(r.clusterSeal != nil && r.clusterSeal.Refuses(clusterseal.DatabaseBarrier(clusterSealTenant(tenantID), db))) {
		return &rest.BarrierSealedError{TenantID: tenantID, Database: db}
	}
	return nil
}

// applyQuota wraps the resolved KV and MVCC servicers with storage-byte quota
// enforcement when an accountant is configured, the tenant is known, it is not
// the system tenant, and it has a positive MaxStorageBytes limit. Otherwise it
// returns svcs unchanged so unlimited and system-tenant workloads keep a plain
// passthrough on the data-plane hot path.
func (r *restServiceRegistry) applyQuota(svcs *DatabaseServices, tenantID string, info *tenant.TenantInfo) *DatabaseServices {
	// svcs is the view of one database, named after it (nameView; a
	// dedicated store's set carries its database's name), so the writer
	// lock a SQLite restore takes is the one that database's writers take.
	var db string
	if svcs != nil {
		db = svcs.Name
	}
	locks := func() (sqlitevfs.LockServiceLocker, error) {
		svc, err := r.LockService(tenantID, db)
		if err != nil {
			return nil, err
		}
		return svc, nil
	}
	svcs = withSQLiteAdmission(withSQLiteRestoreHook(svcs, locks), tenantID, r.sqliteAdm)
	if r.accountant == nil || info == nil || info.Quotas == nil || tenantID == r.systemTenant {
		return svcs
	}
	limit := info.Quotas.MaxStorageBytes
	if limit <= 0 {
		return svcs
	}
	out := *svcs
	if out.KV != nil {
		out.KV = newQuotaKVService(out.KV, r.accountant, tenantID, limit)
	}
	if out.MVCC != nil {
		out.MVCC = newQuotaMVCCService(out.MVCC, r.accountant, tenantID, limit)
	}
	// Batch and Transaction engines commit KV/MVCC Puts directly to the host,
	// bypassing the wrapped KV/MVCC servicers above, so they are wrapped here
	// too — otherwise a tenant could exceed MaxStorageBytes through batched or
	// transactional writes.
	if out.Batch != nil {
		out.Batch = newQuotaBatchService(out.Batch, r.accountant, tenantID, limit)
	}
	if out.Transaction != nil {
		tx := newQuotaTransactionService(out.Transaction, r.accountant, tenantID, limit)
		// A transactional delete credits the bytes it removed, read in
		// the same transaction.
		tx.credit = true
		out.Transaction = tx
	}
	// TimeSeries and Vector engines write independent tenant payload (data
	// points, embeddings + metadata) outside the KV/MVCC servicers, so they are
	// wrapped here too. See the package note in quota_batch.go for the byte-size
	// measures and the rationale for leaving the Index engine unwrapped (N/A).
	if out.TimeSeries != nil {
		out.TimeSeries = newQuotaTimeSeriesService(out.TimeSeries, r.accountant, tenantID, limit)
	}
	if out.Vector != nil {
		out.Vector = newQuotaVectorService(out.Vector, r.accountant, tenantID, limit)
	}
	// Collection documents are tenant payload too, and the collection service
	// writes them through the KV servicer it was BUILT over -- which, for the
	// cached composite service, is the pre-quota one -- so the KV wrapper above
	// never sees them. Wrapping the collection surface here, per resolve, is
	// what counts them against the CURRENT limit (go-qrdb#456).
	if out.Collection != nil {
		out.Collection = newQuotaCollectionService(out.Collection, r.accountant, tenantID, limit)
	}
	return &out
}

// databaseExists reports whether the (tenant, db) database is resolvable. The
// default database always exists. Named databases are resolved through the
// catalog when configured (which enforces per-tenant ownership); without a
// catalog, only databases pre-registered in the DatabaseServiceRegistry exist.
// implicitDatabase reports whether db resolves without a catalog record:
// the default database, the configured default SQL database, or a database
// pre-registered in the DatabaseServiceRegistry.
func (r *restServiceRegistry) implicitDatabase(db string) bool {
	if db == "" || db == r.dbReg.DefaultName() {
		return true
	}
	if r.sqlDefaultDB != "" && db == r.sqlDefaultDB {
		return true
	}
	return r.dbReg.Get(db) != nil
}

func (r *restServiceRegistry) databaseExists(tenantID, db string) (bool, error) {
	if db == "" || db == r.dbReg.DefaultName() {
		return true, nil
	}
	// The configured default SQL database exists for every tenant; the
	// composite namespace keeps each tenant's view disjoint. See
	// sqlDefaultDB.
	if r.sqlDefaultDB != "" && db == r.sqlDefaultDB {
		return true, nil
	}
	if r.catalog != nil {
		return r.catalog.DatabaseExists(tenantID, db)
	}
	return r.dbReg.Get(db) != nil, nil
}

// refuseIfDropping is the vector view's check-before-write fence: vector
// writes are not Raft proposals (see dropFence's doc comment), so they carry
// no write guard and are refused here instead, re-invoked on every write
// through the one closure sharedStoreFence builds around it.
//
// pinned reports whether the caller resolved a specific catalog record to
// build its handle against. sharedStoreFence sets it whenever managed.db was
// non-nil, regardless of whether that record's incarnation happens to be
// empty -- a legacy or provisioned database with no reclaimer always has an
// empty incarnation (see Manager.Create), and it needs this check exactly as
// much as one that carries a real incarnation. For an UNPINNED caller --
// there is no caller like that today, but the zero value must still mean
// "nothing to check" -- a database.Manager.Get error is not surfaced: there
// is no specific record to have gone stale.
//
// For a PINNED caller, by contrast, ANY lookup failure is a refusal, not
// only DroppingError. A completed drop removes the catalog entry entirely
// (database.Manager.Drop), so Get returns NotFoundError once reclamation
// finishes -- not DroppingError, which only covers the WINDOW while the
// fence is still set. Treating that NotFoundError as "allow" let a handle
// resolved before the drop keep writing into the vector store after the
// drop completed; those orphaned vectors were then silently inherited by
// the name's next incarnation. incarnation is compared only when the pinned
// record found one still live: an empty incarnation has nothing to compare,
// but a pinned caller whose database is simply gone is refused regardless.
func (r *restServiceRegistry) refuseIfDropping(tenantID, db string, pinned bool, incarnation string) error {
	if db == "" || r.dbManager == nil {
		return nil
	}
	current, err := r.dbManager.GetOwned(db, tenantID)
	if err != nil {
		var dropping *database.DroppingError
		if errors.As(err, &dropping) {
			return dropping
		}
		if pinned {
			return &database.DroppingError{Name: db}
		}
		return nil
	}
	if pinned && incarnation != "" && current.Incarnation() != incarnation {
		return &database.DroppingError{Name: db}
	}
	return nil
}

// resolveTenant looks up the tenant metadata (when a tenant service is
// configured) and validates the barrier state. It returns the effective
// IsolationType for the tenant and, when available, the tenant's metadata
// record (used to derive storage-quota enforcement). The info is nil on the
// fallback paths (no tenant service, or system-tenant lookup miss), in which
// case no quota wrapper is installed.
func (r *restServiceRegistry) resolveTenant(tenantID string) (tenant.IsolationType, *tenant.TenantInfo, error) {
	if r.tenantSvc == nil {
		// No tenant service: skip lookup, behave as before. There is no
		// creation-time validator (pkg/tenant.CreateTenant) standing between
		// an untrusted request header and tenant.ComposeNamespace on this
		// path, so the charset check that normally runs at tenant creation
		// must run here instead — otherwise a header tenant like "a/b"
		// builds the prefix "a/b/<db>/", colliding with tenant "a" + key
		// "b/...".
		if err := validateTenantScopeCharset(tenantID); err != nil {
			return "", nil, err
		}
		return tenant.IsolationBarrier, nil, r.checkTenantBarrier(tenantID)
	}

	// Bound the lookup so a stalled Raft ReadIndex during restart cannot
	// hang every REST request indefinitely. The system-tenant fallback
	// below still lets requests proceed against the barrier check when
	// the lookup fails (including timeouts).
	lookupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	info, err := r.tenantSvc.GetTenant(lookupCtx, tenantID)
	cancel()
	if err != nil {
		// System tenant is auto-provisioned; treat a lookup miss or a sealed
		// cluster barrier as "not yet materialized" rather than a hard 404 so
		// fresh deployments keep working before the operator initializes the
		// barrier via /v1/barrier/initialize. System tenant always uses
		// barrier isolation per server defaults.
		if tenantID == r.systemTenant {
			return tenant.IsolationBarrier, nil, r.checkTenantBarrier(tenantID)
		}
		if errors.Is(err, tenant.ErrTenantNotFound) {
			return "", nil, &rest.TenantNotFoundError{TenantID: tenantID}
		}
		// Any other failure means the lookup could not run -- the system
		// shard between leaders, the bound above expiring -- not that the
		// tenant is absent. Returned as itself it classifies by its cause
		// (Unavailable, DeadlineExceeded: answers a client retries) instead
		// of a 404 that tells it the tenant does not exist.
		return "", nil, err
	}

	isolation := info.EffectiveIsolationType()

	// For barrier, volume, and raft modes, also validate the per-tenant barrier
	// state. A sealed barrier blocks data-plane access (volume and raft tenants
	// store their data encrypted under that barrier's DEK).
	if isolation == tenant.IsolationBarrier || isolation == tenant.IsolationVolume || isolation == tenant.IsolationRaft {
		if err := r.checkTenantBarrier(tenantID); err != nil {
			return "", nil, err
		}
	}

	return isolation, info, nil
}

// validateTenantScopeCharset rejects a request-time tenant scope containing a
// byte that would corrupt the composite "<tenant>/<db>/" namespace prefix
// built by tenant.ComposeNamespace: a control character, or a path separator
// ('/' or '\'). It mirrors — and returns the same *tenant.InvalidTenantIDCharError
// as — the charset check pkg/tenant.validateReservedTenantID applies at tenant
// CREATION time, which a request whose tenant scope is validated only via the
// no-tenant-service fallback (resolveTenant, when r.tenantSvc is nil) never
// passes through. Without this, a header tenant "a/b" builds the prefix
// "a/b/<db>/", colliding with tenant "a" + key "b/...".
func validateTenantScopeCharset(tenantID string) error {
	for i := 0; i < len(tenantID); i++ {
		b := tenantID[i]
		if b < 0x20 || b == '/' || b == '\\' {
			return &tenant.InvalidTenantIDCharError{TenantID: tenantID, Byte: b}
		}
	}
	return nil
}

// checkTenantBarrier validates the tenant against the barrier registry when
// applicable. It is a no-op for the system tenant or when no registry is
// configured.
func (r *restServiceRegistry) checkTenantBarrier(tenantID string) error {
	if r.barrierReg == nil || tenantID == r.systemTenant {
		return nil
	}
	tb, err := r.barrierReg.GetTenant(tenantID)
	if err != nil {
		// GetTenant fails only with seal.ErrTenantNotFound or
		// seal.ErrEmptyTenantID; both mean no such tenant barrier.
		return &rest.TenantNotFoundError{TenantID: tenantID}
	}
	if tb.IsSealed() || (r.clusterSeal != nil && r.clusterSeal.Refuses(clusterseal.TenantBarrier(tenantID))) {
		return &rest.BarrierSealedError{TenantID: tenantID}
	}
	return nil
}

// applyComposite returns a copy of svcs with every non-nil engine wrapped so
// that keys are transparently prefixed with the composite (tenant, db)
// namespace and stripped on the way out. The prefix is guaranteed non-empty by
// tenant.ComposeNamespace, so every (tenant, db) pair — including the
// bootstrap (system, "system") pair — is wrapped and isolated.
//
// Every write-capable view also carries fence.guard, the database's drop
// fence guard (see dbGuard): each write it proposes is refused by the state
// machine once DROP DATABASE has fenced the database -- or the name has been
// created again -- in the same Raft command as the write. The vector view, whose writes are not Raft
// proposals, is given fence.vectorCheck instead (see dropFence).
//
// Collection is REBUILT over the wrapped engines rather than copied. This
// comment previously claimed the opposite — that Collection "is intentionally
// not wrapped: it composes the namespaced KV and MVCC engines below it rather
// than keying into the shared store directly, so it inherits their isolation"
// — and that claim is what hid go-qrdb#441 from review. A struct copy carries
// the collection service the BUNDLE was built with, and every bundle is built
// over the raw, pre-wrap engines (buildDataPlaneServices,
// lifecycle.BuildServices), so the copy keyed straight into the shared store:
// under prefix isolation two tenants naming the same database and collection
// wrote the same "__col:{database}:{collection}/{id}" keys. A service inherits
// isolation from the engines it HOLDS, never from the engines its neighbours
// in the struct hold. See buildCompositeCollectionService. Because it is
// built over the guarded views, every collection write carries the fence
// guard too.
func (r *restServiceRegistry) applyComposite(svcs *DatabaseServices, tenantID, db string, fence databaseFence) *DatabaseServices {
	prefix := tenant.ComposeNamespace(tenantID, db)
	out := fence.apply(svcs, prefix, true)
	nameView(out, db)
	if svcs.Watch != nil {
		out.Watch = newNamespacedWatchService(svcs.Watch, prefix)
	}
	out.Collection = r.collections.getOrBuild(svcs, out, tenantID, db, fence.guard)
	return out
}

// nameView names a database's view after the database it serves. The view
// is built over a service set registered under another name (the default
// set a shared or volume store serves every database from), and the name it
// would otherwise inherit is that set's: applyQuota resolves the writer lock
// a SQLite restore takes from it, so a restore of one database would lock in
// another and exclude none of its own writers. An empty db is the default
// database, which is the set the view was built over, so its name is kept.
func nameView(view *DatabaseServices, db string) {
	if db != "" {
		view.Name = db
	}
}

// databaseFence is what a database's views need to refuse writes once DROP
// DATABASE has fenced it: the write guard every Raft write carries, and the
// check the vector view -- whose writes are not Raft proposals -- runs
// before it writes.
type databaseFence struct {
	guard       service.WriteGuard
	vectorCheck func() error

	// writeCheck, when set, is run before every write through the views,
	// the vector view's included: the shared-store recheck of the tenant's
	// isolation policy (strictWriteCheck).
	writeCheck func(context.Context) error

	// strictWriteGuard, when set, is run before every write the views
	// propose and returns the guard the write carries in its own Raft
	// command: the tenant's isolation epochs as read at propose time
	// (restServiceRegistry.strictWriteGuard). strictRefusal names a refusal
	// of that guard.
	strictWriteGuard func(context.Context) (service.WriteGuard, error)
	strictRefusal    func(context.Context, *service.WriteGuardRefusedError) error

	// binding identifies the database the fence was built for -- owner,
	// name, incarnation -- for the views' compaction policy.
	binding compaction.Binding
}

// newDatabaseFence builds the fence for incarnation of (tenantID, db). The
// default database cannot be dropped (database.CheckDroppable), so its views
// carry no guard and its writes pay no extra read.
func newDatabaseFence(tenantID, db, incarnation string, vectorCheck func() error) (databaseFence, error) {
	binding := compaction.Binding{Tenant: tenantID, Database: db, Incarnation: incarnation}
	if db == "" || db == tenant.DefaultDatabase {
		return databaseFence{binding: binding}, nil
	}
	guard, err := service.DropFenceGuard(tenantID, db, incarnation)
	if err != nil {
		return databaseFence{}, err
	}
	return databaseFence{guard: guard, vectorCheck: vectorCheck, binding: binding}, nil
}

// sharedStoreFence builds the fence for a database whose data is in a store
// it shares with other databases (the system store, or a volume tenant's
// Host): the guard names the incarnation of managed, the catalog record
// resolve looked up once (managedDatabase). A name the manager has never
// held -- a pre-registered service bundle an embedding manages itself --
// cannot be dropped through it and gets no guard; a name this node dropped
// is refused.
func (r *restServiceRegistry) sharedStoreFence(tenantID, db string, managed managedRecord) (databaseFence, error) {
	if managed.db == nil {
		if managed.droppedHere {
			// The store this catalog governs holds the name's tombstone: a
			// view of it would be unguarded over a reclaimed keyspace.
			return databaseFence{}, managed.notFound
		}
		return databaseFence{binding: compaction.Binding{Tenant: tenantID, Database: db}}, nil
	}
	incarnation := managed.db.Incarnation()
	return newDatabaseFence(tenantID, db, incarnation, func() error { return r.refuseIfDropping(tenantID, db, true, incarnation) })
}

// managedDatabase returns db's catalog record when tenantID owns it, or the
// zero managedRecord for a name the database.Manager has never held, one it
// holds for a DIFFERENT tenant, or the unscoped name, or when no manager is
// wired in.
//
// It is resolve's ONE catalog lookup, and that is the point: the refusal of
// a database being dropped and the incarnation its views are guarded by come
// from the same record. Two lookups -- a refusal check, then a separate
// incarnation read -- let a drop that started between them produce a view
// with no guard at all, writing into a keyspace the drop reclaims.
//
// The lookup is GetIgnoringFence, NOT Get: Get's drop-fence refusal
// (DroppingError) fires before ownership is ever checked, so a lookup of
// ANOTHER tenant's DROPPING database returned DroppingError (409/ABORTED)
// while the same tenant's lookup of a merely-absent name returned
// NotFoundError (404/NOT_FOUND) -- the oracle SEC-8(b) exists to close.
// Ownership is checked here instead, by the one rule (database.OwnedBy: every
// tenant, the system tenant included, sees only its own record, an unowned
// one being the system tenant's), and a record that fails it is treated as no record at
// all: resolve's own existence check (databaseExists) answers NotFoundError
// for it exactly as it would for a name nobody has ever held. DroppingError
// is therefore only ever returned for the CALLER's own database.
func (r *restServiceRegistry) managedDatabase(tenantID, db string) (managedRecord, error) {
	if db == "" || r.dbManager == nil {
		return managedRecord{}, nil
	}
	dbase, err := r.dbManager.GetOwnedIgnoringFence(db, tenantID)
	if err == nil {
		if dbase.Dropping() {
			return managedRecord{}, &database.DroppingError{Name: db, TenantID: tenantID}
		}
		return managedRecord{db: dbase}, nil
	}
	var notFound *database.NotFoundError
	if !errors.As(err, &notFound) {
		return managedRecord{}, err
	}
	dropped, derr := r.dbManager.WasDropped(tenantID, db)
	if derr != nil {
		return managedRecord{}, derr
	}
	return managedRecord{droppedHere: dropped, notFound: notFound}, nil
}

// managedRecord is what managedDatabase found for a name.
type managedRecord struct {
	// db is the catalog record; nil when the manager holds none.
	db *database.Database

	// droppedHere reports that the manager holds no record because this
	// node dropped the name, and notFound is the lookup's refusal.
	droppedHere bool
	notFound    *database.NotFoundError
}

// apply returns a copy of svcs whose write-capable engines are namespaced
// views under prefix carrying f. An empty prefix is a pass-through view: a
// dedicated-raft database's keyspace is its own shard, so it needs the
// guard and not the namespace. wrapLease selects whether Lease is wrapped in
// a namespaced view carrying the ownership check the namespaced MVCC view
// consults -- see the doc comment above the lease-view construction below.
func (f databaseFence) apply(svcs *DatabaseServices, prefix string, wrapLease bool) *DatabaseServices {
	out := *svcs
	g := dbGuard{guard: f.guard, check: f.writeCheck, guardCheck: f.strictWriteGuard, refusal: f.strictRefusal}
	if svcs.KV != nil {
		// prefix is already the full "<tenant>/<db>/" namespace (or
		// empty), so it is used as given.
		out.KV = &namespacedKVService{dbGuard: g, inner: svcs.KV, prefix: prefix}
	}
	// The lease view is built first, over the RAW (unwrapped) lease and MVCC
	// services, and carries the same guard as every other view, so a grant,
	// revoke, keep-alive and the ownership record it writes are fenced and
	// rechecked against the isolation policy like any KV write -- so the
	// namespaced MVCC view can attach it as the ownership check that confines
	// lease attachment to leases this namespace owns.
	//
	// wrapLease is false only for a dedicated-raft database's empty-prefix
	// call (resolve's IsolationRaft branch): the shard IS the database's
	// keyspace, so Watch and Lease are left exactly as RaftBackendFactory
	// built them, and every lease the shard's lessor holds is the
	// database's own (dedicatedShardLeases). The shard's apply path still
	// refuses a lease it does not hold (statemachine.LeaseRefusal).
	var leases *namespacedLeaseService
	if wrapLease && svcs.Lease != nil {
		leases = newNamespacedLeaseService(svcs.Lease, svcs.MVCC, prefix)
		leases.dbGuard = g
		out.Lease = leases
	}
	// The MVCC and transaction views share one lease ownership check, so a
	// transaction's put attaches only a lease PutWithLease would.
	var owned leaseOwnership
	switch {
	case leases != nil:
		owned = leases
	case !wrapLease && svcs.Lease != nil:
		owned = dedicatedShardLeases{}
	}
	if svcs.MVCC != nil {
		mvcc := newNamespacedMVCCService(svcs.MVCC, prefix, owned)
		mvcc.dbGuard = g
		mvcc.namespacedKVService.dbGuard = g
		mvcc.binding = f.binding
		out.MVCC = mvcc
	}
	if svcs.Batch != nil {
		batch := newNamespacedBatchService(svcs.Batch, prefix)
		batch.dbGuard = g
		out.Batch = batch
	}
	if svcs.Transaction != nil {
		txn := newNamespacedTransactionService(svcs.Transaction, prefix)
		txn.dbGuard = g
		txn.leases = owned
		out.Transaction = txn
	}
	if svcs.TimeSeries != nil {
		ts := newNamespacedTimeSeriesService(svcs.TimeSeries, prefix)
		ts.dbGuard = g
		out.TimeSeries = ts
	}
	if svcs.Index != nil {
		idx := newNamespacedIndexService(svcs.Index, prefix)
		idx.dbGuard = g
		if prefix == "" {
			idx.positionScope = dedicatedPositionScope(f.binding.Tenant, f.binding.Database, svcs.ShardID)
		}
		out.Index = idx
	}
	if svcs.Vector != nil {
		vec := newNamespacedVectorService(svcs.Vector, prefix)
		vec.dropFence = dropFence{check: f.vectorFenceCheck()}
		out.Vector = vec
	}
	return &out
}

// KVService returns the KVServicer for the given (tenant, db) scope.
func (r *restServiceRegistry) KVService(tenantID, db string) (service.KVServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.KV == nil {
		return nil, notImplemented("kv", "")
	}
	return svcs.KV, nil
}

// MVCCService returns the MVCCKVServicer for the given (tenant, db) scope.
func (r *restServiceRegistry) MVCCService(tenantID, db string) (service.MVCCKVServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.MVCC == nil {
		return nil, notImplemented("mvcc", "")
	}
	return svcs.MVCC, nil
}

// WatchService returns the WatchServicer for the given (tenant, db) scope.
func (r *restServiceRegistry) WatchService(tenantID, db string) (service.WatchServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.Watch == nil {
		return nil, notImplemented("watch", "")
	}
	// A watch is a stream that outlives this resolution: one on a
	// catalogued database ends when the database is sealed or dropped,
	// rather than delivering its events after the refusal every new request
	// gets.
	watchSvc := svcs.Watch
	if dbase, ok := r.ownedDatabase(tenantID, db); ok {
		watchSvc = newServedWatchService(watchSvc, dbase, func() error {
			return databaseUnservedError(dbase, tenantID, db)
		})
	}
	if r.clusterSeal != nil {
		watchSvc = newSealedWatchService(watchSvc, r.clusterSeal.Streams(), tenantID, db, func() error {
			return r.StreamRefusal(tenantID, db)
		})
	}
	// A client's watch holds a watch.max_watchers slot; the node's own
	// watchers never resolve through here, so the cap cannot starve them.
	return service.NewAdmittedWatch(service.NewCountedWatch(watchSvc), r.streamAdmitter), nil
}

// databaseUnservedError is the refusal a stream on dbase ends with once the
// database stops serving: the sealed refusal for a sealed database, and the
// not-found a dropped one answers every request with.
func databaseUnservedError(dbase *database.Database, tenantID, db string) error {
	if dbase.Status() == database.StatusSealed {
		return &rest.BarrierSealedError{TenantID: tenantID, Database: db}
	}
	return &rest.DatabaseNotFoundError{TenantID: tenantID, Database: db}
}

// LeaseService returns the LeaseServicer for the given (tenant, db) scope.
func (r *restServiceRegistry) LeaseService(tenantID, db string) (service.LeaseServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.Lease == nil {
		return nil, notImplemented("lease", "")
	}
	return svcs.Lease, nil
}

// IndexService returns the IndexServicer for the given (tenant, db) scope.
func (r *restServiceRegistry) IndexService(tenantID, db string) (service.IndexServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.Index == nil {
		return nil, notImplemented("index", "")
	}
	return svcs.Index, nil
}

// TimeSeriesService returns the TimeSeriesServicer for the given (tenant, db) scope.
func (r *restServiceRegistry) TimeSeriesService(tenantID, db string) (service.TimeSeriesServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.TimeSeries == nil {
		return nil, notImplemented("timeseries", "")
	}
	return svcs.TimeSeries, nil
}

// VectorService returns the VectorServicer for the given (tenant, db) scope.
// VectorService returns the VectorServicer for the given (tenant, db) scope.
// Returns ServiceNotImplementedError when the resolved database has no
// Vector service attached (vector support typically requires the
// qrdb_vector build tag to register a servicer during startup).
func (r *restServiceRegistry) VectorService(tenantID, db string) (service.VectorServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.Vector == nil {
		return nil, notImplemented("vector", "")
	}
	return svcs.Vector, nil
}

// TransactionService returns the TransactionServicer for the given (tenant, db) scope.
func (r *restServiceRegistry) TransactionService(tenantID, db string) (service.TransactionServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.Transaction == nil {
		return nil, notImplemented("transaction", "")
	}
	return svcs.Transaction, nil
}

// BatchService returns the BatchServicer for the given (tenant, db) scope.
func (r *restServiceRegistry) BatchService(tenantID, db string) (service.BatchServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.Batch == nil {
		return nil, notImplemented("batch", "")
	}
	return svcs.Batch, nil
}

// TableService returns the TableServicer for the given (tenant, db) scope.
// It is built fresh on every call from the resolved (tenant, db)-scoped
// KV/MVCC/Transaction servicers -- mirroring how TransactionService and
// MVCCService are resolved -- rather than cached, since resolve already
// applies the per-tenant barrier/quota/isolation wrapping every other
// data-plane path relies on; TableService itself holds no additional state
// beyond those three servicers plus a SequenceServicer, so constructing it
// per call costs nothing that isn't already paid by resolve.
func (r *restServiceRegistry) TableService(tenantID, db string) (service.TableServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.KV == nil || svcs.MVCC == nil || svcs.Transaction == nil {
		return nil, notImplemented("table", "")
	}
	seq := service.NewSequenceService(svcs.MVCC, svcs.Transaction)

	// Reclaim-publishing DDL (TRUNCATE TABLE, DROP INDEX, DROP TABLE) writes its index
	// entry through the SYSTEM store's own, un-namespaced transaction -- the
	// one place the sweeper lists -- never svcs.Transaction, which is
	// namespaced or a different store altogether (go-qrdb#547). Without a
	// system store no option is passed, and those operations refuse rather
	// than publish a job nothing could find.
	var opts []service.TableServiceOption
	if sys := r.dbReg.Default(); sys != nil {
		opts = append(opts, service.WithTableLayoutGate(sys.SQLDateMicroseconds))
		if sys.Transaction != nil {
			opts = append(opts, service.WithReclaimIndex(sys.Transaction, svcs.Placement, r.reclaimOrigin))
		}
	}
	return service.NewTableService(svcs.KV, svcs.MVCC, svcs.Transaction, seq, opts...), nil
}

// SequenceService returns the SequenceServicer for the given (tenant, db)
// scope, built the same way TableService builds its own internal one.
func (r *restServiceRegistry) SequenceService(tenantID, db string) (service.SequenceServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.MVCC == nil || svcs.Transaction == nil {
		return nil, notImplemented("sequence", "")
	}
	return service.NewSequenceService(svcs.MVCC, svcs.Transaction), nil
}

// PrivilegeService returns the PrivilegeServicer for the given (tenant, db)
// scope -- the SQL table-privilege catalog. It is built fresh on every call
// from the resolved (tenant, db)-scoped KV/MVCC/Transaction servicers, for
// the same reason TableService is: resolve already applies the per-tenant
// barrier/quota/isolation wrapping, and PrivilegeService holds no state
// beyond those three servicers.
func (r *restServiceRegistry) PrivilegeService(tenantID, db string) (service.PrivilegeServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.KV == nil || svcs.MVCC == nil || svcs.Transaction == nil {
		return nil, notImplemented("privilege", "")
	}
	return service.NewPrivilegeService(svcs.KV, svcs.MVCC, svcs.Transaction), nil
}

// LockService returns the LockServicer for the given (tenant, db) scope --
// the distributed-lock surface. It is built fresh on every call from the
// resolved (tenant, db)-scoped Transaction/Lease/Watch/MVCC servicers, the
// same way TableService, SequenceService and PrivilegeService are built from
// theirs, because resolve has already applied the per-tenant
// barrier/quota/isolation wrapping those four carry.
//
// That wrapping is the whole of go-qrdb#455. A lock record is keyed
// "__sys:lock/{key}" with the key supplied by the caller and no tenant
// segment, and before this accessor existed every transport held ONE
// process-wide servicer built by lifecycle.BuildServices over the raw,
// pre-namespace engines. Under prefix isolation two tenants locking the same
// name therefore took the same lock -- denial of the name for the second
// tenant, and disclosure of the first tenant's lock names and HolderIDs
// through List, Status and LockHeldError. Confinement is by construction
// here: a lock lands wherever the engines the servicer HOLDS put it, which
// is the caller's own "<tenant>/<database>/" namespace. Key-namespacing
// inside the singleton was the rejected alternative -- an exemption keyed on
// a string prefix is a SECOND tenancy mechanism beside the namespace, and
// docs/multi-tenancy/architecture.md rejects that by name.
//
// It is NOT a field on DatabaseServices, for the reason
// sdk/go/driver/node.databaseServices gives for leaving Table and Sequence
// off that bundle: every bundle is built over raw, pre-wrap engines, so a
// composer filling a Lock field would produce a second, unscoped servicer
// that a struct copy then carries straight through the namespacing wrapper
// -- which is exactly how go-qrdb#441 happened to Collection.
//
// Per-call construction holds no resource: lock.NewLocker stores the four
// servicers and a logger and subscribes to nothing. A blocking Lock opens
// its watcher inside the call and closes it on return, and a lease is
// granted per acquisition, so nothing here outlives the operation that
// created it.
//
// ServiceNotImplementedError is returned when any of the four is absent --
// a database on a dedicated non-raft store has no lease, watch or MVCC
// engine, so it cannot serve a lock and must refuse rather than serve a
// lock that nothing can expire.
func (r *restServiceRegistry) LockService(tenantID, db string) (service.LockServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.Transaction == nil || svcs.Lease == nil || svcs.Watch == nil || svcs.MVCC == nil {
		return nil, notImplemented("lock", "")
	}
	return service.NewLockService(svcs.Transaction, svcs.Lease, svcs.Watch, svcs.MVCC, nil)
}

// CollectionService returns the CollectionServicer for the given (tenant, db)
// scope. It resolves exactly like KVService and MVCCService -- the resolved
// bundle's Collection is the one applyComposite built over that scope's
// namespaced engines, so a document written through it lands under the
// caller's "<tenant>/<database>/" prefix rather than at the bare
// "__col:{database}:{collection}/{id}" key every tenant would otherwise share
// (go-qrdb#441).
//
// The dedicated-store and dedicated-raft resolution paths return their own
// bundle's Collection unchanged, because those bundles are already built over
// a store that belongs to exactly one (tenant, database) pair.
func (r *restServiceRegistry) CollectionService(tenantID, db string) (service.CollectionServicer, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return nil, err
	}
	if svcs.Collection == nil {
		return nil, notImplemented("collection", "")
	}
	return svcs.Collection, nil
}
