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

package service

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ---------------------------------------------------------------------------
// Reclaiming a dropped database's keyspace (go-qrdb#412)
//
// Until this existed, DROP DATABASE reclaimed the database's directory and
// nothing else. That is the whole teardown for a database with a store of its
// own, and none of it for a database on the shared state machine -- the
// default, and the only shape docs/databases/architecture.md allows without a
// barrier. Its data lives in the shared store under the prefixes
// database_keys.go names, and the directory does not hold it. Dropping such a
// database orphaned every key it owned, permanently: the catalog record went
// first, so nothing in the system ever named that keyspace again, and a
// database recreated under the same name inherited all of it.
//
// This lives in the service layer rather than in pkg/server because it must
// exist in EVERY composition that can drop a database -- the daemon, the SDK's
// in-process node, an embedding -- and those do not all build a server. It is
// wired where the database manager and the data-plane services first meet
// (pkg/server/lifecycle.BuildServices), which is the one place common to all
// of them.
// ---------------------------------------------------------------------------

// The four verbs a reclamation needs. They are declared here, narrow, rather
// than taken as KVServicer/BatchServicer/IndexServicer/VectorServicer,
// because a teardown that accepted those interfaces would be asking for
// read-your-writes consistency, leases, entity encoding and vector search in
// order to delete some keys. Every production servicer satisfies these
// structurally at the wiring site, and a test double is four methods rather
// than forty.

// ReclaimKV enumerates and deletes keys.
//
// The enumeration is ListAll, NOT List, and the distinction is the whole
// reason this interface names a method rather than reusing the user-facing
// one. `List` applies the internal-key discovery guard, which returns an
// EMPTY list for the time-series prefixes a database owns -- their keys are
// internal and their prefixes are not inside a namespace the guard waives.
// A reclamation built on List therefore deleted nothing under them and
// reported success, which is the orphaning go-qrdb#412 exists to fix. A
// filtered implementation can no longer satisfy this interface by accident,
// because it does not have the method.
type ReclaimKV interface {
	// ListAll returns every key under prefix, including keys in the internal
	// namespace. See KVServicer.ListAll.
	ListAll(ctx context.Context, prefix string) ([]string, error)

	// Delete removes one key. Deleting an absent key is success.
	Delete(ctx context.Context, key string) error

	// Put writes one key. The teardown writes exactly one: the drop fence
	// (DropFenceKey), before it deletes anything.
	Put(ctx context.Context, key string, value []byte) error

	// Get reads one key; an absent key is *KeyNotFoundError.
	Get(ctx context.Context, key string) ([]byte, error)

	// PutIfAbsent, CompareAndSwap and CompareAndDelete are the guarded verbs
	// a create uses to claim the fence marker: from absent or from the
	// dropped tombstone, and never over another live incarnation.
	PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error)
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error)
	CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error)
}

// Compile-time check: the production KV engines are what the teardown is
// wired from, and a drift in either direction must fail here rather than at a
// wiring site in another package.
var (
	_ ReclaimKV = (*KVService)(nil)
	_ ReclaimKV = (*MVCCKVService)(nil)
	_ ReclaimKV = (*BackendKVService)(nil)
)

// RangeDeleteKV is the optional range-delete capability of a ReclaimKV. When
// the KV service has it, reclaimKeys removes each prefix in chunked range
// proposals rather than one proposal per key.
type RangeDeleteKV interface {
	// DeleteRange removes every key in [start, end); an empty end removes
	// through the end of the keyspace.
	DeleteRange(ctx context.Context, start, end []byte) error
}

// ReclaimIndex enumerates and drops secondary index catalog entries.
type ReclaimIndex interface {
	// ListIndexes returns every index name in the catalog.
	ListIndexes(ctx context.Context) ([]string, error)

	// DropIndex removes one index by name.
	DropIndex(ctx context.Context, name string) error
}

// ReclaimVector enumerates and deletes vector namespaces.
type ReclaimVector interface {
	// ListNamespaces returns every vector namespace.
	ListNamespaces(ctx context.Context, req *ListNamespacesRequest) (*ListNamespacesResponse, error)

	// DeleteNamespace removes one namespace and its vectors.
	DeleteNamespace(ctx context.Context, req *DeleteNamespaceRequest) (*DeleteNamespaceResponse, error)
}

// ReclaimTarget is the set of engines a reclamation touches in one store.
//
// It is a struct rather than one interface because the three are independent
// surfaces of one store and a reclamation needs all of them: keys live in KV,
// secondary indexes live in the state machine's own index catalog, and
// vectors live in a per-node store of their own. A nil member is skipped, so
// a composition that does not serve vectors does not have to fake one.
type ReclaimTarget struct {
	// KV enumerates and deletes the store's keys.
	KV ReclaimKV

	// Index drops entries from the secondary index catalog, which is a
	// namespace of its own and is NOT reached by deleting keys.
	Index ReclaimIndex

	// Vector deletes vector namespaces, which live in their own per-node
	// store and are likewise not reached by deleting keys.
	Vector ReclaimVector

	// Compaction is the store's replicated compaction table, which holds a
	// database's scheduled-compaction policy and samples as a reserved
	// record and is likewise not reached by deleting keys. nil when the
	// store has none.
	Compaction CompactionStateStore
}

// StoreResolver answers which store holds a tenant's composite-namespaced
// keys, for the one isolation mode where that is not the system store: a
// volume-isolated tenant's databases share a dedicated per-tenant Host.
//
// It is a seam because the answer is a pkg/server concern (TenantHostRegistry,
// tenant isolation records) that does not exist yet when
// lifecycle.BuildServices wires the reclaim service. A composition that
// serves no volume-isolated tenants never sets one.
type StoreResolver interface {
	// ReclaimTarget returns the store holding tenantID's namespaced keys.
	// Returning false means "the system store", which is the answer for
	// prefix and barrier isolation, for the system tenant, and for a
	// database with a store of its own (whose composite prefix is unused
	// wherever it is scanned, making the scan a no-op).
	ReclaimTarget(ctx context.Context, tenantID string) (target ReclaimTarget, dedicated bool, err error)

	// FenceTarget returns the store holding the (tenantID, db) database's
	// data, for its drop fence. It is database-scoped where ReclaimTarget is
	// tenant-scoped because one more isolation mode matters here: a
	// dedicated-raft database's data is in its OWN shard, so that is where
	// the fence its writes are guarded by must be written.
	//
	// dedicated=false means "the system store". dedicated=true with a nil
	// store.KV means the database's own store does not exist (yet, or any
	// more): there is nothing in it to fence, and nothing to unfence. An
	// error is never answered with the system store: a fence written where
	// the database's writes are not guarded against it fences nothing.
	//
	// incarnation is the incarnation being fenced or unfenced. A store of
	// the database's own is resolved by name, so one that is not
	// incarnation's -- the store of a database created again under the
	// name -- is refused with *database.DropSupersededError.
	FenceTarget(ctx context.Context, tenantID, db, incarnation string) (store FenceStore, dedicated bool, err error)

	// LogFenceTarget returns the store holding the marker the (tenantID,
	// db) database's verifiable-log writes are guarded by, when it is not
	// FenceTarget's store: a barrier tenant's home group, whose state
	// machine evaluates its logs' drop fence while its data is guarded in
	// the system store. ok=false means the logs share FenceTarget's marker
	// (or are checked live), so there is no second marker. An error is
	// never answered with ok=false.
	LogFenceTarget(ctx context.Context, tenantID, db, incarnation string) (store FenceStore, ok bool, err error)
}

// FenceStore is the store a database's drop fence lives in.
type FenceStore struct {
	// KV is the store. nil when the database's own store does not exist.
	KV ReclaimKV

	// PerDatabase reports that the store belongs to this database alone --
	// a dedicated-raft database's shard. A database created again under the
	// same name gets a new store, so the store itself is the incarnation and
	// the fence marker carries none: it is absent while the database is live
	// (see DropFenceGuard).
	PerDatabase bool
}

// KeyspaceReclaimService reclaims the data a dropped database owns in a store
// it shares with other databases. It is the KeyspaceReclaimer
// database.Manager.Drop calls before it removes the database's catalog
// record.
type KeyspaceReclaimService struct {
	system   ReclaimTarget
	resolver StoreResolver
}

// Compile-time interface checks: the two teardown seams are the only
// consumers, and a drift in either signature must fail here rather than at a
// wiring site in another package.
//
// ONE type satisfies both on purpose. A database's keyspace and a tenant's
// keyspace are the same SHAPES of key -- namespaced ranges, time-series
// ranges, index-catalog names, vector namespaces -- over different scopes, so
// a second implementation of that walk would be a duplicate of this one that
// drifts the first time a fifth shape is added.
var (
	_ database.KeyspaceReclaimer = (*KeyspaceReclaimService)(nil)
	_ tenant.KeyspaceReclaimer   = (*KeyspaceReclaimService)(nil)
)

// NewKeyspaceReclaimService returns a reclaimer over the system store --
// the store that holds every shared-store database's namespaced keys and, for
// EVERY database regardless of isolation, its collection catalog and
// documents.
func NewKeyspaceReclaimService(system ReclaimTarget) *KeyspaceReclaimService {
	return &KeyspaceReclaimService{system: system}
}

// SetStoreResolver installs the resolver that routes a volume-isolated
// tenant's namespaced keys to its dedicated per-tenant Host.
//
// It is set after construction for the same ordering reason
// database.Manager.SetBarrierManager exists: the reclaim service is wired
// where the manager and the data plane meet, which is before the server that
// owns the tenant Host registry exists. Without one, a volume-isolated
// tenant's databases are scanned in the system store, where they have no
// keys, and their data is left behind.
//
// Thread-safety: call it before serving drop requests.
func (s *KeyspaceReclaimService) SetStoreResolver(r StoreResolver) {
	s.resolver = r
}

// ReclaimDatabaseKeyspace deletes everything the (tenantID, database) pair
// owns in the store serving it, and the scheduled-compaction record that
// incarnation of the database set there.
//
// The order within a single reclamation does not matter -- every step removes
// data nothing else names -- but the order RELATIVE to the catalog record
// does, and that is database.Manager.Drop's business: this runs first, and
// the record that makes the database resolvable is removed last.
//
// # Everything it deletes is scoped to ONE tenant
//
// Every prefix and every index name below is rooted at the composite
// "<tenant>/<db>/" namespace, so a drop cannot reach across tenants. That is a
// property to keep rather than an accident: this call is reachable by any
// tenant that owns a database, and the store it runs against is shared.
//
// The PRE-tenant-namespace collection layout is therefore NOT reclaimed here.
// Those keys are "__col:{db}:…" and "__sys:collections/{db}/…" -- database in
// the key, tenant nowhere -- so a reclamation of them scoped by database alone
// deletes every tenant's residue for a database of that name, and there is no
// scoping available that would not. go-qrdb#441 settled what happens to them:
// the server cannot attribute data it cannot attribute, so they are left in
// place, inert, and an operator upgrading a deployment that has them exports
// them with the previous binary and re-imports them per tenant. Deleting them
// here destroyed the only migration path the project documents, for tenants
// that had not asked for anything (go-qrdb#481). See
// LegacyCollectionKeyPrefixes and docs/collections/engineering.md.
//
// Collections created since that change are namespaced like everything else
// and ARE reclaimed, by the very first prefix below.
//
// The database's leases are revoked first, and it returns nil only once none
// of them is left, so no lease outlives the catalog record of its database.
//
// It is idempotent. A keyspace that is already empty is the success case, not
// a not-found error, which is what lets a re-issued drop finish an
// interrupted one.
func (s *KeyspaceReclaimService) ReclaimDatabaseKeyspace(ctx context.Context, tenantID, db, incarnation, claim string) error {
	if db == "" {
		return &ReclaimScopeError{TenantID: tenantID, Database: db}
	}

	// The database's own composite keyspace, in the store that serves it.
	// The namespace is ALWAYS a non-empty "<tenant>/<db>/"
	// (tenant.ComposeNamespace), so a bug that lost the scope deletes nothing
	// rather than everything.
	target, err := s.namespacedTarget(ctx, tenantID)
	if err != nil {
		return err
	}
	// Every delete below carries the guard that the database is still
	// fenced, so a drop resumed after another drop finished it and the name
	// was created again deletes none of the successor's data: the state
	// machine refuses the delete in the same command as the delete
	// (go-qrdb#893). The guard reads the marker in the store being
	// reclaimed: the database's fence marker where it shares the data's
	// Raft group, and for a dedicated store -- whose own marker is in the
	// database's shard -- the marker FenceDatabaseKeyspace tombstoned in
	// this store, which every database created again under the name claims
	// with its incarnation, a dedicated one included (claimReclaimStore).
	// The tombstone guarded on is this drop's own, stamped with its claim,
	// so a reclamation of a drop another drop took over deletes nothing
	// either: the takeover re-stamped the marker with its own claim.
	fence, err := s.fenceTarget(ctx, tenantID, db, incarnation)
	if err != nil {
		return err
	}
	markerKV := fence.KV
	if fence.PerDatabase {
		markerKV = target.KV
	}
	// The log marker is read under no write guard: it is a read.
	unguarded := ctx
	var held reclaimFence
	if markerKV != nil {
		guard, err := dropFencedGuard(tenantID, db, claim)
		if err != nil {
			return err
		}
		ctx = WithWriteGuard(ctx, guard)
		held = &heldDropFence{kv: markerKV, tenantID: tenantID, db: db, tombstone: dropFenceTombstoneFor(claim)}
	}
	ns := tenant.ComposeNamespace(tenantID, db)
	// The leases go before the keys: a lease that outlived its database
	// would delete, when it expires, whatever is stored by then under the
	// keys it holds.
	if err := revokeDatabaseLeases(ctx, fence, tenantID, db); err != nil {
		return supersededDrop(err, tenantID, db)
	}
	if err := s.reclaim(ctx, target, NamespacedKeyPrefixes(ns), DatabaseIndexNamePrefixes(ns), ns, held); err != nil {
		return supersededDrop(err, tenantID, db)
	}
	// The database's compaction record goes with it, so a database created
	// again under the name starts with no policy and no samples. Only the
	// record this incarnation set: a record bound to another incarnation was
	// written by a database created again under the name, and a re-issued
	// drop of the old one must not take it.
	if err := supersededDrop(clearCompactionRecords(ctx, target.Compaction, func(scope string, st *compaction.State) bool {
		return scope == ns && st.Incarnation == incarnation
	}), tenantID, db); err != nil {
		return err
	}
	// A barrier tenant's log marker, in its home group, stays this drop's
	// tombstone, as the data's does: a write admitted under an empty
	// incarnation (a database created before incarnations) is satisfied by
	// an absent marker, so removing it would readmit such a write paused
	// across the drop. The next database created under the name claims it
	// (UnfenceDatabaseKeyspace). It is still read: a reclamation of a drop
	// whose name a successor claimed, or another drop took over, reports
	// the drop superseded even when no data was left to refuse it.
	logKV, err := s.logFenceKV(unguarded, tenantID, db, incarnation)
	if err != nil {
		return err
	}
	if logKV != nil {
		if err := ownLogTombstone(unguarded, logKV, tenantID, db, claim); err != nil {
			return err
		}
		home := &heldDropFence{kv: logKV, tenantID: tenantID, db: db, tombstone: dropFenceTombstoneFor(claim)}
		if err := supersededDrop(s.reclaimHomeCollections(ctx, tenantID, ns, home), tenantID, db); err != nil {
			return err
		}
	}
	// A drop under its caller's claim has its logs reclaimed here, where the
	// guard of the drop's tombstone rides on every proposal.
	if logs, ok := ctx.Value((*database.DatabaseLogReclaimer)(nil)).(func(context.Context) error); ok {
		return supersededDrop(logs(ctx), tenantID, db)
	}
	return nil
}

// reclaimFence is the record in the store being reclaimed that says the
// reclamation is still its caller's to run.
type reclaimFence interface {
	// check returns the caller's superseded error unless the record still
	// holds what the caller wrote. It is for what no guarded write reaches.
	check(ctx context.Context) error

	// deleteLocal deletes the keys listed under prefix from local, each batch
	// comparing the record.
	deleteLocal(ctx context.Context, local *BackendKVService, prefix string, keys []string) error
}

// heldDropFence is a database's fence marker holding the tombstone of the
// drop that reclaims it.
type heldDropFence struct {
	kv           ReclaimKV
	tenantID, db string
	tombstone    []byte
}

// check returns *database.DropSupersededError unless the marker still holds
// the drop's tombstone. It is for what no guarded write reaches.
func (f *heldDropFence) check(ctx context.Context) error {
	current, _, err := readMarker(ctx, f.kv, DropFenceKey(f.tenantID, f.db))
	if err != nil {
		return &DropFenceError{TenantID: f.tenantID, Database: f.db, Op: "read", Err: err}
	}
	if !bytes.Equal(current, f.tombstone) {
		return &database.DropSupersededError{Name: f.db, TenantID: f.tenantID}
	}
	return nil
}

// fencedEngine is what a drop asks of the engine behind a ReclaimKV.
type fencedEngine interface {
	// comparesInWrite reports whether the engine compares the drop's fence
	// marker inside every write the drop makes there.
	comparesInWrite() bool

	// leases returns the leases of the store, or nil when it has none.
	leases() LeaseServicer
}

func (s *KVService) comparesInWrite() bool { return s.GuardsEnforced() }

func (s *KVService) leases() LeaseServicer { return NewLeaseService(s.host, s.shardID) }

func (s *MVCCKVService) comparesInWrite() bool {
	return (&KVService{host: s.host, shardID: s.shardID}).GuardsEnforced()
}

func (s *MVCCKVService) leases() LeaseServicer { return NewLeaseService(s.host, s.shardID) }

func (s *BackendKVService) comparesInWrite() bool { return kvstore.HasGuardedBatch(s.backend) }

func (s *BackendKVService) leases() LeaseServicer { return nil }

// deleteGuarded deletes keys in one batch that applies only while guard
// holds, and reports whether it applied.
func (s *BackendKVService) deleteGuarded(ctx context.Context, guard kvstore.Guard, keys []string) (bool, error) {
	batch, ok := s.backend.(database.GuardedBatchBackend)
	if !ok {
		return false, markNotStored(kvstore.ErrAtomicWriteUnsupported)
	}
	if err := s.refuseIfDropping(); err != nil {
		return false, err
	}
	deletes := make([]kvstore.KV, len(keys))
	for i, key := range keys {
		if err := refuseReserved([]byte(key)); err != nil {
			return false, err
		}
		deletes[i] = kvstore.KV{Key: key, Delete: true}
	}
	applied, err := batch.PutAllIfAllUnchanged(ctx, []kvstore.Guard{guard}, deletes)
	return applied, s.translateSealed(err)
}

// revokeDatabaseLeases revokes every lease of the (tenantID, db) database in
// the store holding its data, with the keys each of them holds, and returns
// nil only once a list of the store's leases shows none of the database's.
// The revocations carry ctx's guard. A lease is the database's when it holds
// the owner key the database's lease view binds to every lease it grants; in
// a store of the database's own every lease is.
func revokeDatabaseLeases(ctx context.Context, fence FenceStore, tenantID, db string) error {
	engine, ok := fence.KV.(fencedEngine)
	if !ok {
		return nil
	}
	leases := engine.leases()
	if leases == nil {
		return nil
	}
	for {
		ids, err := databaseLeases(ctx, leases, fence.PerDatabase, tenantID, db)
		if err != nil || len(ids) == 0 {
			return err
		}
		for _, id := range ids {
			err := leases.Revoke(ctx, id)
			if _, gone := errors.AsType[*LeaseNotFoundError](err); err != nil && !gone {
				return &DropFenceError{TenantID: tenantID, Database: db, Op: "revoke a lease", Err: err}
			}
		}
		if err := ctx.Err(); err != nil {
			return &DropFenceError{TenantID: tenantID, Database: db, Op: "revoke a lease", Err: err}
		}
	}
}

// databaseLeases returns the ids of the (tenantID, db) database's leases, or
// of every lease when the store is the database's own (all).
// lessorNotConfiguredErr is the refusal of a state machine built without a
// lessor. The InvalidQueryError of pkg/engine and of pkg/store satisfy it.
type lessorNotConfiguredErr interface {
	error
	LessorNotConfigured() bool
}

// keepsNoLeases reports whether err, the answer to a list of the leases, says
// that the state machine keeps none: it has no lessor, or no lease case at all
// (the opt-in "kv" engine). It refuses every lease grant then.
func keepsNoLeases(err error) bool {
	if _, ok := errors.AsType[*statemachine.ServiceNotConfiguredError](err); ok {
		return true
	}
	if e, ok := errors.AsType[lessorNotConfiguredErr](err); ok && e.LessorNotConfigured() {
		return true
	}
	e, ok := errors.AsType[unsupportedQueryTypeErr](err)
	return ok && e.UnsupportedQueryType()
}

func databaseLeases(ctx context.Context, leases LeaseServicer, all bool, tenantID, db string) ([]int64, error) {
	stored, err := leases.Leases(ctx)
	if keepsNoLeases(err) {
		return nil, nil
	}
	if err != nil {
		return nil, &DropFenceError{TenantID: tenantID, Database: db, Op: "list the leases", Err: err}
	}
	ownerPrefix := leaseOwnerPrefix + tenant.ComposeNamespace(tenantID, db)
	var ids []int64
	for _, l := range stored {
		owner := ownerPrefix + strconv.FormatInt(l.ID, 10)
		if all || slices.ContainsFunc(l.Keys, func(key []byte) bool { return string(key) == owner }) {
			ids = append(ids, l.ID)
		}
	}
	return ids, nil
}

// homeReclaimer is the optional StoreResolver capability of a node that keeps
// a barrier tenant's collections in the tenant's home store.
type homeReclaimer interface {
	// HomeReclaimTarget returns the home's engines, held open until release
	// is called; ok=false means the tenant has no home on this node, whose
	// collections are then in the store ReclaimTarget answers.
	HomeReclaimTarget(ctx context.Context, tenantID string) (target ReclaimTarget, release func(), ok bool, err error)
}

// reclaimHomeCollections deletes the collections of the database whose
// namespace is ns from the tenant's home: documents, metadata, ID sequences,
// indexes and their ledger, and the entries of the collection work journal,
// which the home keeps beside the namespaces. ctx carries the drop's guard,
// which the home evaluates against its own marker; held is that marker, for a
// home whose engine evaluates no guard. Only the collection ranges are
// deleted, not all of ns: the home also holds the tenant's identity records,
// directly under "<tenant>/", where a database's name can equal one of their
// segments.
func (s *KeyspaceReclaimService) reclaimHomeCollections(ctx context.Context, tenantID, ns string, held reclaimFence) error {
	homes, ok := s.resolver.(homeReclaimer)
	if !ok {
		return nil
	}
	target, release, ok, err := homes.HomeReclaimTarget(ctx, tenantID)
	if err != nil {
		return &ReclaimStoreUnavailableError{TenantID: tenantID, Err: err}
	}
	if !ok {
		return nil
	}
	defer release()
	return s.reclaim(ctx, target, []string{
		ns + collectionDataPrefix, ns + collectionMetadataPrefix, ns + tableSequencePrefix,
		ns + collectionIndexLedgerPrefix, CollectionWorkPrefix + ns,
	}, DatabaseIndexNamePrefixes(ns), "", held)
}

// logStoreCompares reports whether the store of the log-only marker compares
// inside a write. A marker store that is opened for each call is not an
// engine itself: the engine of the tenant's home it opens is asked.
func (s *KeyspaceReclaimService) logStoreCompares(ctx context.Context, logKV ReclaimKV, tenantID string) (bool, error) {
	if engine, ok := logKV.(fencedEngine); ok {
		return engine.comparesInWrite(), nil
	}
	homes, ok := s.resolver.(homeReclaimer)
	if !ok {
		return false, nil
	}
	target, release, ok, err := homes.HomeReclaimTarget(ctx, tenantID)
	if err != nil {
		return false, &ReclaimStoreUnavailableError{TenantID: tenantID, Err: err}
	}
	if !ok {
		return false, nil
	}
	defer release()
	engine, ok := target.KV.(fencedEngine)
	return ok && engine.comparesInWrite(), nil
}

// ownLogTombstone reports whether the (tenantID, db) log-only marker in kv
// is still the tombstone of the drop claim, without removing it: an absent
// marker or this drop's tombstone is nil, a live marker (a successor) or
// another drop's tombstone is a *database.DropSupersededError.
func ownLogTombstone(ctx context.Context, kv ReclaimKV, tenantID, db, claim string) error {
	current, present, err := readMarker(ctx, kv, DropFenceKey(tenantID, db))
	if err != nil {
		return &DropFenceError{TenantID: tenantID, Database: db, Op: "read", Err: err}
	}
	if !present {
		return nil
	}
	if !isDropFenceTombstone(current) {
		return &database.DropSupersededError{Name: db, TenantID: tenantID}
	}
	return ownTombstone(current, claim, tenantID, db)
}

// FenceDatabaseKeyspace fences incarnation of the (tenantID, db) database in
// the store holding its data: its fence marker (DropFenceKey) is swapped from
// incarnation to the tombstone of the drop's claim, which no incarnation's
// guard accepts (fenceMarker). See the drop-fence section of drop_fence.go: once it
// returns, every write to the database that had not applied is refused by
// the state machine, in the same command as the write. A marker holding
// another incarnation refuses the fence with *database.DropSupersededError.
//
// A store that cannot be resolved FAILS the fence rather than falling back
// to the system store: a fence written where the database's writes are not
// guarded against it fences nothing.
//
// Under a claim of the caller (database.Manager.DropClaimed) every store the
// drop writes to is asked first whether it compares inside a write, and one
// that does not refuses the fence with *tenant.ProvisionFenceUnavailableError
// before anything is written. The claim is then taken on the catalog record,
// and asked for again before a marker is taken over from another drop.
func (s *KeyspaceReclaimService) FenceDatabaseKeyspace(ctx context.Context, tenantID, db, incarnation, claim string) error {
	if db == "" {
		return &ReclaimScopeError{TenantID: tenantID, Database: db}
	}
	store, err := s.fenceTarget(ctx, tenantID, db, incarnation)
	if err != nil {
		return err
	}
	if store.KV == nil {
		return &DropFenceError{TenantID: tenantID, Database: db, Op: "write", Err: &FenceStoreMissingError{TenantID: tenantID, Database: db}}
	}
	// A barrier tenant's logs are guarded by a marker of their own, in its
	// home group: it is tombstoned first, so no log write of the dropped
	// incarnation lands once its data is fenced.
	logKV, err := s.logFenceKV(ctx, tenantID, db, incarnation)
	if err != nil {
		return err
	}
	held, claimed := ctx.Value((*database.KeyspaceReclaimer)(nil)).(func(context.Context) error)
	if claimed {
		target, err := s.namespacedTarget(ctx, tenantID)
		if err != nil {
			return err
		}
		for _, kv := range []ReclaimKV{store.KV, target.KV} {
			if engine, ok := kv.(fencedEngine); !ok || !engine.comparesInWrite() {
				return &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
			}
		}
		if logKV != nil {
			compares, err := s.logStoreCompares(ctx, logKV, tenantID)
			if err != nil {
				return err
			}
			if !compares {
				return &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
			}
		}
		if err := held(ctx); err != nil {
			return err
		}
	}
	if logKV != nil {
		if err := fenceLogMarker(ctx, logKV, tenantID, db, DropFenceKey(tenantID, db), incarnation, claim, held); err != nil {
			return err
		}
	}
	if store.PerDatabase {
		if err := s.fenceReclaimStore(ctx, tenantID, db, incarnation, claim, held); err != nil {
			return err
		}
		incarnation = "" // the store is the incarnation: live while absent
	}
	return fenceMarker(ctx, store.KV, tenantID, db, DropFenceKey(tenantID, db), incarnation, claim, held)
}

// fenceReclaimStore fences a dedicated-raft (tenantID, db) database in the
// store its namespaced keyspace is reclaimed from (namespacedTarget), which
// is not the shard holding its data. UnfenceDatabaseKeyspace claimed the
// marker there with the database's incarnation when it was created, so the
// fence swaps exactly that incarnation to the tombstone -- or a marker still
// absent, left by a database created before the claim existed -- and
// ReclaimDatabaseKeyspace guards its deletes in that store on it. A marker
// holding another incarnation is a database created again under the name
// since this drop began, whether in its own shard or in that store: the
// fence is refused with *database.DropSupersededError before the drop
// touches the shard (go-qrdb#893).
func (s *KeyspaceReclaimService) fenceReclaimStore(ctx context.Context, tenantID, db, incarnation, claim string, held func(context.Context) error) error {
	target, err := s.namespacedTarget(ctx, tenantID)
	if err != nil {
		return err
	}
	if target.KV == nil {
		return nil
	}
	key := DropFenceKey(tenantID, db)
	if incarnation != "" {
		fenced, err := target.KV.CompareAndSwap(ctx, key, []byte(incarnation), dropFenceTombstoneFor(claim))
		if err != nil {
			return &DropFenceError{TenantID: tenantID, Database: db, Op: "write", Err: err}
		}
		if fenced {
			return nil
		}
	}
	return fenceMarker(ctx, target.KV, tenantID, db, key, "", claim, held)
}

// UnfenceDatabaseKeyspace makes incarnation the live incarnation of the
// (tenantID, db) database in the store holding its data: the one whose
// writes the store accepts. Create calls it with a new incarnation, before
// the new database is resolvable -- which is what refuses every handle of
// an earlier incarnation of the name -- and a failed drop calls it with the
// database's own incarnation to roll the fence back.
//
// An empty incarnation -- a database created before incarnations existed,
// or with no store to mark -- and a store that belongs to the database alone
// both mean "live is marker-absent", so the marker is removed. A database
// whose own store does not exist has nothing to mark there, which is the
// case a brand-new dedicated-raft database is in when it is created. A
// dedicated-raft database's incarnation is still claimed in the store its
// namespaced keyspace is reclaimed from (claimReclaimStore), shard or no
// shard: that marker is what refuses a predecessor's resumed reclamation
// there. A database whose name resolves to another incarnation's store -- a
// dropped predecessor's shard not yet retired, or a successor's -- marks
// nothing anywhere.
//
// The marker is only ever claimed from ABSENT or from the dropped
// TOMBSTONE, with compare-and-swap, never overwritten. A marker holding
// another live incarnation is a database of this name created on another
// node -- the catalog is node-local, the marker is replicated -- and taking
// it over would refuse every write to that database. That is refused with
// *database.AlreadyExistsError (Elsewhere set). Marking the incarnation the
// marker already holds is success, so a retried create or rollback is
// idempotent.
//
// claim is empty for a create, which claims the marker out of any drop's
// tombstone. A failed drop rolls back with its own claim, and the marker is
// taken out of that claim's tombstone only: a drop that took this one over
// re-stamped it with its own, and its reclamation relies on the fence, so
// the rollback is refused with *database.DropSupersededError by the
// compare-and-swap that would have cleared it, applied through Raft
// (go-qrdb#893).
func (s *KeyspaceReclaimService) UnfenceDatabaseKeyspace(ctx context.Context, tenantID, db, incarnation, claim string) error {
	if db == "" {
		return &ReclaimScopeError{TenantID: tenantID, Database: db}
	}
	store, err := s.fenceTarget(ctx, tenantID, db, incarnation)
	var superseded *database.DropSupersededError
	if errors.As(err, &superseded) {
		// The store the name resolves to is another incarnation's: this
		// one's has nothing left to mark, and the successor's is not this
		// call's to touch.
		return nil
	}
	if err != nil {
		return err
	}
	key := DropFenceKey(tenantID, db)
	// A barrier tenant's log marker, in its home group, is marked live with
	// the data's: its logs' writes are guarded there.
	logKV, err := s.logFenceKV(ctx, tenantID, db, incarnation)
	if errors.As(err, &superseded) {
		return nil
	}
	if err != nil {
		return err
	}
	var logPrior []byte
	logPresent, logClaimed := false, false
	if logKV != nil {
		if incarnation != "" {
			logPrior, logPresent, err = readMarker(ctx, logKV, key)
			if err != nil {
				return &DropFenceError{TenantID: tenantID, Database: db, Op: "mark live", Err: err}
			}
		}
		if err := markLive(ctx, logKV, tenantID, db, key, incarnation, claim); err != nil {
			return err
		}
		// A marker that already held this incarnation was not this call's
		// claim: a later failure leaves it as it was.
		logClaimed = incarnation != "" && (!logPresent || !bytes.Equal(logPrior, []byte(incarnation)))
	}
	err = s.unfenceDataMarker(ctx, store, tenantID, db, key, incarnation, claim)
	if err != nil && logClaimed {
		return releaseLogClaim(ctx, logKV, key, []byte(incarnation), logPrior, logPresent, err)
	}
	return err
}

// unfenceDataMarker marks the data store's side of a create live: the
// per-database store's claim, or the shared store's marker.
func (s *KeyspaceReclaimService) unfenceDataMarker(ctx context.Context, store FenceStore, tenantID, db, key, incarnation, claim string) error {
	if store.PerDatabase {
		if err := s.claimReclaimStore(ctx, tenantID, db, incarnation, claim); err != nil {
			return err
		}
		if store.KV == nil {
			return nil
		}
		return clearMarker(ctx, store.KV, tenantID, db, key, claim)
	}
	if store.KV == nil {
		return nil
	}
	return markLive(ctx, store.KV, tenantID, db, key, incarnation, claim)
}

// releaseLogClaim puts a home-group log marker this create marked live
// back to what it held before (absent, or the tombstone it claimed from)
// once a later claim of the same create fails, so the undone create leaves
// no live marker under an incarnation no catalog holds. The release runs
// under a rollback context: the create's own deadline may be what failed.
func releaseLogClaim(ctx context.Context, kv ReclaimKV, key string, live, prior []byte, present bool, err error) error {
	rbCtx, cancel := database.DropRollbackContext(ctx)
	defer cancel()
	var releaseErr error
	if present {
		_, releaseErr = kv.CompareAndSwap(rbCtx, key, live, prior)
	} else {
		_, releaseErr = kv.CompareAndDelete(rbCtx, key, live)
	}
	if releaseErr != nil {
		return &MarkerReleaseError{Key: key, Err: err, ReleaseErr: releaseErr}
	}
	return err
}

// claimReclaimStore marks incarnation live for a dedicated-raft (tenantID,
// db) database in the store its namespaced keyspace is reclaimed from
// (namespacedTarget): the marker ReclaimDatabaseKeyspace guards that store's
// deletes on. The database's own marker is in its shard, and a shard is
// created per incarnation, so without this claim the tombstone a drop wrote
// here would outlive the drop: a reclamation of the dropped incarnation
// resumed after the name was created again would find it still fenced and
// delete the successor's keys, indexes and vectors in this store
// (go-qrdb#893).
func (s *KeyspaceReclaimService) claimReclaimStore(ctx context.Context, tenantID, db, incarnation, claim string) error {
	target, err := s.namespacedTarget(ctx, tenantID)
	if err != nil {
		return err
	}
	if target.KV == nil {
		return nil
	}
	return markLive(ctx, target.KV, tenantID, db, DropFenceKey(tenantID, db), incarnation, claim)
}

// markLive makes incarnation the live one in the marker at key: an empty
// incarnation is live while the marker is absent (clearMarker), any other
// is claimed from absence or the tombstone (claimMarker).
func markLive(ctx context.Context, kv ReclaimKV, tenantID, db, key, incarnation, claim string) error {
	if incarnation == "" {
		return clearMarker(ctx, kv, tenantID, db, key, claim)
	}
	return claimMarker(ctx, kv, tenantID, db, key, []byte(incarnation), claim)
}

// markerClaimAttempts bounds the claim loop. Each attempt either decides or
// observes a marker that changed between two of its reads; a marker cannot
// keep changing without another create or drop of the same name racing it.
const markerClaimAttempts = 3

const reclaimRangeDeleteChunkSize = 1024

// claimMarker sets key to live, from absent or from a tombstone claim may
// take out of (ownTombstone) only.
func claimMarker(ctx context.Context, kv ReclaimKV, tenantID, db, key string, live []byte, claim string) error {
	expected := dropFenceTombstoneFor(claim)
	for attempt := 0; attempt < markerClaimAttempts; attempt++ {
		stored, err := kv.PutIfAbsent(ctx, key, live)
		if err != nil {
			return releaseClaim(ctx, kv, tenantID, db, key, live, expected, err)
		}
		if stored {
			return nil
		}
		swapped, err := kv.CompareAndSwap(ctx, key, expected, live)
		if err != nil {
			return releaseClaim(ctx, kv, tenantID, db, key, live, expected, err)
		}
		if swapped {
			return nil
		}
		current, present, err := readMarker(ctx, kv, key)
		if err != nil {
			return &DropFenceError{TenantID: tenantID, Database: db, Op: "mark live", Err: err}
		}
		if !present {
			continue // removed between our reads: claim it again
		}
		if bytes.Equal(current, live) {
			return nil
		}
		if !isDropFenceTombstone(current) {
			return &database.AlreadyExistsError{Name: db, Elsewhere: true}
		}
		if err := ownTombstone(current, claim, tenantID, db); err != nil {
			return err
		}
		expected = current
	}
	return &DropFenceError{TenantID: tenantID, Database: db, Op: "mark live", Err: &MarkerContendedError{Key: key}}
}

// ownTombstone reports whether the caller holding claim may take the marker
// out of the tombstone current. A create holds no claim and takes it out of
// any drop's tombstone: the catalog record of a drop in flight refuses the
// create before it reaches the store. A failed drop's rollback holds its
// claim, and a tombstone stamped with another claim is a drop that took
// this one over: clearing it would readmit writes to the keyspace that drop
// is reclaiming, so the rollback is refused with
// *database.DropSupersededError, in the same Raft command as the swap.
func ownTombstone(current []byte, claim, tenantID, db string) error {
	if claim == "" || bytes.Equal(current, dropFenceTombstoneFor(claim)) {
		return nil
	}
	return &database.DropSupersededError{Name: db, TenantID: tenantID}
}

// releaseClaim reports a guarded write of live to key that failed with an
// unknown outcome. A propose that timed out may still be applied, and a
// marker left holding live after the caller has rolled its create back
// names an incarnation no catalog entry holds: every later create of the
// name would be refused as existing elsewhere. So the claim is released
// first, back to the tombstone and only from live, under a context detached
// from the caller's (which has typically just expired). Log order makes the
// release safe: it is proposed after the claim, so a claim that lands lands
// first and is swapped out, and a claim that never lands leaves the release
// a no-op. The tombstone -- the rolling-back drop's own, or the bare one for
// a create -- is the fenced state a later create or retry claims from.
func releaseClaim(ctx context.Context, kv ReclaimKV, tenantID, db, key string, live, tombstone []byte, err error) error {
	rbCtx, cancel := database.DropRollbackContext(ctx)
	defer cancel()
	if _, releaseErr := kv.CompareAndSwap(rbCtx, key, live, tombstone); releaseErr != nil {
		err = &MarkerReleaseError{Key: key, Err: err, ReleaseErr: releaseErr}
	}
	return &DropFenceError{TenantID: tenantID, Database: db, Op: "mark live", Err: err}
}

// clearMarker removes key when it holds a tombstone claim may take out of
// (ownTombstone); an absent marker is already clear. A marker holding a live
// incarnation is another database of this name and is left alone.
func clearMarker(ctx context.Context, kv ReclaimKV, tenantID, db, key, claim string) error {
	expected := dropFenceTombstoneFor(claim)
	for attempt := 0; attempt < markerClaimAttempts; attempt++ {
		deleted, err := kv.CompareAndDelete(ctx, key, expected)
		if err != nil {
			return &DropFenceError{TenantID: tenantID, Database: db, Op: "remove", Err: err}
		}
		if deleted {
			return nil
		}
		current, present, err := readMarker(ctx, kv, key)
		if err != nil {
			return &DropFenceError{TenantID: tenantID, Database: db, Op: "remove", Err: err}
		}
		if !present {
			return nil
		}
		if !isDropFenceTombstone(current) {
			return &database.AlreadyExistsError{Name: db, Elsewhere: true}
		}
		if err := ownTombstone(current, claim, tenantID, db); err != nil {
			return err
		}
		expected = current
	}
	return &DropFenceError{TenantID: tenantID, Database: db, Op: "remove", Err: &MarkerContendedError{Key: key}}
}

// fenceMarker replaces the live marker of incarnation (absent, for the empty
// incarnation) with the tombstone of claim, in one compare-and-swap. A marker
// that already holds this claim's tombstone is a retried drop, and is
// success; one holding another claim's is a drop this one takes over, and is
// re-stamped with this claim, again by compare-and-swap, so the drop taken
// over can no longer clear the fence or delete under it. A marker holding
// anything else is a
// database created again under the name since this drop began: the fence is
// refused, and nothing is written (go-qrdb#893).
//
// held, when set, says whether claim is still the claim on the catalog record.
// It is asked between the read of another drop's tombstone and the swap from
// the bytes read, so a drop that was itself taken over never takes the marker
// back from its successor.
func fenceMarker(ctx context.Context, kv ReclaimKV, tenantID, db, key, incarnation, claim string, held func(context.Context) error) error {
	tombstone := dropFenceTombstoneFor(claim)
	var fenced bool
	var err error
	if incarnation == "" {
		fenced, err = kv.PutIfAbsent(ctx, key, tombstone)
	} else {
		fenced, err = kv.CompareAndSwap(ctx, key, []byte(incarnation), tombstone)
	}
	for attempt := 0; ; attempt++ {
		if err != nil {
			return &DropFenceError{TenantID: tenantID, Database: db, Op: "write", Err: err}
		}
		if fenced {
			return nil
		}
		if attempt == markerClaimAttempts {
			return &DropFenceError{TenantID: tenantID, Database: db, Op: "write", Err: &MarkerContendedError{Key: key}}
		}
		current, _, readErr := readMarker(ctx, kv, key)
		if readErr != nil {
			return &DropFenceError{TenantID: tenantID, Database: db, Op: "write", Err: readErr}
		}
		if bytes.Equal(current, tombstone) {
			return nil
		}
		if !isDropFenceTombstone(current) {
			return &database.DropSupersededError{Name: db, TenantID: tenantID}
		}
		// Another drop's tombstone: this drop takes it over, and its claim
		// is the one the marker answers to from here on.
		if held != nil {
			if err := held(ctx); err != nil {
				return err
			}
		}
		fenced, err = kv.CompareAndSwap(ctx, key, current, tombstone)
	}
}

// fenceLogMarker fences incarnation's log-only marker (StoreResolver.
// LogFenceTarget) as fenceMarker does, and tombstones it as well when it is
// absent: a database created before its logs had a marker of their own
// never had one written unless a log write initialized it
// (LogFenceInitializer), and its drop must still leave the tombstone that
// refuses every later write of the dropped incarnation. An absent marker is
// never a successor's: every create marks it live, and a drop's tombstone
// stays until a create claims it.
func fenceLogMarker(ctx context.Context, kv ReclaimKV, tenantID, db, key, incarnation, claim string, held func(context.Context) error) error {
	if incarnation != "" {
		fenced, err := kv.PutIfAbsent(ctx, key, dropFenceTombstoneFor(claim))
		if err != nil {
			return &DropFenceError{TenantID: tenantID, Database: db, Op: "write", Err: err}
		}
		if fenced {
			return nil
		}
	}
	return fenceMarker(ctx, kv, tenantID, db, key, incarnation, claim, held)
}

// InitDatabaseLogFence writes incarnation as the (tenantID, db) database's
// log-only drop-fence marker when that marker is absent (see
// LogFenceInitializer). A database whose logs share its data's marker has
// no log marker to write.
func (s *KeyspaceReclaimService) InitDatabaseLogFence(ctx context.Context, tenantID, db, incarnation string) error {
	if db == "" || incarnation == "" {
		return nil
	}
	logKV, err := s.logFenceKV(ctx, tenantID, db, incarnation)
	if err != nil {
		return err
	}
	if logKV == nil {
		return nil
	}
	if _, err := logKV.PutIfAbsent(ctx, DropFenceKey(tenantID, db), []byte(incarnation)); err != nil {
		return &DropFenceError{TenantID: tenantID, Database: db, Op: "initialize", Err: err}
	}
	return nil
}

// dropFencedGuard returns the guard every delete of a database's reclamation
// carries: the database's fence marker holds the tombstone of the drop's
// claim. A name created again holds its own incarnation there, and a drop
// that took this one over its own claim's tombstone, so the guard refuses
// the delete in the same Raft command that would have applied it.
func dropFencedGuard(tenantID, db, claim string) (WriteGuard, error) {
	return DropFenceGuard(tenantID, db, string(dropFenceTombstoneFor(claim)))
}

// supersededDrop reports err as *database.DropSupersededError when it is the
// refusal of the dropFencedGuard of (tenantID, db), and returns it unchanged
// otherwise.
func supersededDrop(err error, tenantID, db string) error {
	var dropping *database.DroppingError
	if errors.As(err, &dropping) && dropping.TenantID == tenantID && dropping.Name == db {
		return &database.DropSupersededError{Name: db, TenantID: tenantID}
	}
	return err
}

// readMarker reads key, reporting an absent key as present=false.
func readMarker(ctx context.Context, kv ReclaimKV, key string) (value []byte, present bool, err error) {
	v, err := kv.Get(ctx, key)
	if err != nil {
		var notFound *KeyNotFoundError
		if errors.As(err, &notFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return v, true, nil
}

// fenceTarget returns the store holding (tenantID, db)'s data: the system
// store unless the resolver names a dedicated one.
func (s *KeyspaceReclaimService) fenceTarget(ctx context.Context, tenantID, db, incarnation string) (FenceStore, error) {
	if s.resolver == nil {
		return FenceStore{KV: s.system.KV}, nil
	}
	store, dedicated, err := s.resolver.FenceTarget(ctx, tenantID, db, incarnation)
	var superseded *database.DropSupersededError
	if errors.As(err, &superseded) {
		return FenceStore{}, superseded
	}
	if err != nil {
		return FenceStore{}, &ReclaimStoreUnavailableError{TenantID: tenantID, Err: err}
	}
	if !dedicated {
		return FenceStore{KV: s.system.KV}, nil
	}
	return store, nil
}

// logFenceKV returns the store of the (tenantID, db) database's second,
// log-only drop-fence marker (StoreResolver.LogFenceTarget), or nil when its
// logs share the data's marker.
func (s *KeyspaceReclaimService) logFenceKV(ctx context.Context, tenantID, db, incarnation string) (ReclaimKV, error) {
	if s.resolver == nil {
		return nil, nil
	}
	store, ok, err := s.resolver.LogFenceTarget(ctx, tenantID, db, incarnation)
	var superseded *database.DropSupersededError
	if errors.As(err, &superseded) {
		return nil, superseded
	}
	if err != nil {
		return nil, &ReclaimStoreUnavailableError{TenantID: tenantID, Err: err}
	}
	if !ok || store.KV == nil {
		return nil, nil
	}
	return store.KV, nil
}

// ReclaimTenantKeyspace deletes everything tenantID owns in the system store:
// every key under its "<tenant>/" namespace, the three time-series ranges
// that carry the namespace inside the series prefix, its placement range,
// every secondary-index catalog entry named under it, and every vector
// namespace beneath it.
//
// The scope is the TENANT segment, which is the parent of every
// "<tenant>/<db>/" namespace its databases use and also the root of its
// identity records, so one range covers both planes. In practice a tenant
// reaching here has no databases left -- DeleteTenant refuses while it does
// -- so what this removes is the identity residue. The wider scope is kept
// anyway because the database catalog is node-local while the keyspace is
// replicated: a node whose catalog under-reports would otherwise leave a
// tenant's data behind with nothing left to name it.
//
// It runs against the SYSTEM store, with no StoreResolver hop, which is the
// one place this differs from ReclaimDatabaseKeyspace. A shared tenant keeps
// everything there. An isolated tenant keeps only what the system store
// publishes about it -- its placement, its public CA certificate, its
// collection work journal -- while its records are in its home store and its
// data-plane keys on a dedicated store, both of which DeleteTenant has already
// destroyed wholesale, key material and directory together. Routing there
// would be asking a store that no longer exists to delete keys that are
// already gone.
//
// The SYSTEM tenant is refused. Its namespace is "system/", which holds the
// bootstrap database and every system identity record, so a reclamation that
// accepted it would empty the store.
//
// It is idempotent. A keyspace that is already empty is the success case, not
// a not-found error, which is what lets a re-issued delete finish an
// interrupted one.
//
// A ctx whose write guard compares the tenant's provision stamp
// (ProvisionStampGuard) is that of the undo of a fenced create: every delete
// is then compared with the stamp where it is applied, and once another
// cleanup has stamped the store the call returns
// *tenant.ProvisionSupersededError. A store that cannot compare is refused
// with *tenant.ProvisionFenceUnavailableError before anything is deleted.
func (s *KeyspaceReclaimService) ReclaimTenantKeyspace(ctx context.Context, tenantID string) error {
	prefixes := TenantKeyPrefixes(tenantID)
	if len(prefixes) == 0 {
		return &ReclaimScopeError{TenantID: tenantID}
	}
	var held reclaimFence
	if claim := stampedClaim(ctx, tenantID); claim != nil {
		if engine, ok := s.system.KV.(fencedEngine); !ok || !engine.comparesInWrite() {
			return &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
		}
		held = &heldProvisionStamp{kv: s.system.KV, tenantID: tenantID, claim: claim}
	}
	if err := s.reclaim(ctx, s.system, prefixes,
		TenantIndexNamePrefixes(tenantID), tenant.IdentityNamespace(tenantID), held); err != nil {
		return supersededProvision(err, tenantID)
	}
	return supersededProvision(clearCompactionRecords(ctx, s.system.Compaction,
		func(_ string, st *compaction.State) bool { return st.Tenant == tenantID }), tenantID)
}

// stampedClaim returns the provision fence ctx's write guard compares
// tenantID's provision stamp with, nil when it compares none.
func stampedClaim(ctx context.Context, tenantID string) []byte {
	key := []byte(ProvisionStampKey(tenantID))
	for _, frame := range WriteGuardFrom(ctx).compares {
		c, _, err := protocol.DecodeCompare(frame)
		if err == nil && bytes.Equal(c.Key, key) && c.Target == byte(CompareValue) && c.Result == byte(CompareEqual) {
			return c.Value
		}
	}
	return nil
}

// supersededProvision returns err, the failure of a write made under
// tenantID's provision stamp, as *tenant.ProvisionSupersededError when the
// write was refused because the stamp changed.
func supersededProvision(err error, tenantID string) error {
	if refused, ok := errors.AsType[*WriteGuardRefusedError](err); ok && refused.Key == ProvisionStampKey(tenantID) {
		return &tenant.ProvisionSupersededError{TenantID: tenantID}
	}
	return err
}

// heldProvisionStamp is a tenant's provision stamp holding the claim of the
// cleanup that undoes its create.
type heldProvisionStamp struct {
	kv       ReclaimKV
	tenantID string
	claim    []byte
}

// check implements reclaimFence.
func (f *heldProvisionStamp) check(ctx context.Context) error {
	current, _, err := readMarker(ctx, f.kv, ProvisionStampKey(f.tenantID))
	if err != nil {
		return err
	}
	if !bytes.Equal(current, f.claim) {
		return &tenant.ProvisionSupersededError{TenantID: f.tenantID}
	}
	return nil
}

// deleteLocal implements reclaimFence.
func (f *heldProvisionStamp) deleteLocal(ctx context.Context, local *BackendKVService, prefix string, keys []string) error {
	guard := kvstore.Guard{Key: ProvisionStampKey(f.tenantID), Value: f.claim}
	return deleteLocalGuarded(ctx, local, guard, prefix, keys, &tenant.ProvisionSupersededError{TenantID: f.tenantID})
}

// undoStamper is the cleanupStamper of a cleanup that goes on to undo the
// create: tenant.UndoCreateTenant finds in it the claim that was stamped, the
// compare its writes carry, and the release of the stamps.
type undoStamper struct {
	cleanupStamper

	// home are the stamps that go with the tenant's home; the other groups
	// outlive the tenant.
	home []stampRecord

	// claim is what was last stamped, nil before the first stamp.
	claim []byte
}

// newUndoStamper returns the undoStamper of tenantID for the stores c cleans
// up. A store that enforces no compare is refused.
func newUndoStamper(ctx context.Context, c *ProvisionCleanup, tenantID string) (*undoStamper, error) {
	lasting, err := c.Store.systemStamps(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	groups, err := c.groupStamps(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return &undoStamper{
		cleanupStamper: cleanupStamper{groups: groups, catalog: c.Store.Catalog},
		home:           groups[len(lasting):],
	}, nil
}

// Stamp implements tenant.ProvisionStamper.
func (s *undoStamper) Stamp(ctx context.Context, tenantID string, fence []byte, held func(context.Context) error) error {
	if err := s.cleanupStamper.Stamp(ctx, tenantID, fence, held); err != nil {
		return err
	}
	s.claim = fence
	return nil
}

// Guard returns ctx with the compare of the claimed stamp on every proposal,
// and the same compare as a guard. Both are empty before the first stamp.
func (s *undoStamper) Guard(ctx context.Context, tenantID string) (context.Context, kvstore.Guard, error) {
	if s.claim == nil {
		return ctx, kvstore.Guard{}, nil
	}
	guard, err := ProvisionStampGuard(tenantID, s.claim)
	if err != nil {
		return nil, kvstore.Guard{}, err
	}
	return WithWriteGuard(ctx, guard), kvstore.Guard{Key: ProvisionStampKey(tenantID), Value: s.claim}, nil
}

// Release swaps claim for released in the stamps of the tenant's home, or in
// those that outlive the tenant. The swap is guarded like every other write of
// the undo. Two records may be of one store, and a swap whose outcome was
// unknown may have landed, so a stamp that already holds released is done. A
// stamp with any other value is a successor's and stays.
func (s *undoStamper) Release(ctx context.Context, tenantID string, claim, released []byte, home bool) error {
	stamps := s.groups[:len(s.groups)-len(s.home)]
	if home {
		stamps = s.home
	}
	guard, err := ProvisionStampGuard(tenantID, claim)
	if err != nil {
		return err
	}
	guarded := WithWriteGuard(ctx, guard)
	for _, stamp := range stamps {
		swapped, err := stamp.store.CompareAndSwap(guarded, ProvisionStampKey(tenantID), claim, released)
		if refused, ok := errors.AsType[*WriteGuardRefusedError](err); ok && refused.Key == ProvisionStampKey(tenantID) {
			swapped, err = false, nil
		}
		if err != nil {
			return err
		}
		if swapped {
			continue
		}
		current, err := stamp.read(ctx)
		if err != nil {
			return err
		}
		if !bytes.Equal(current, released) {
			return &tenant.ProvisionSupersededError{TenantID: tenantID}
		}
	}
	return nil
}

// clearCompactionRecords clears every record in store's compaction table that
// owned accepts. A store with no table, or one that keeps no MVCC history --
// a record is only ever written to an MVCC store -- has nothing to clear and
// is not read. A store that cannot be read fails the reclamation, typed: a
// policy left behind would be inherited by a database created again under
// the name.
func clearCompactionRecords(ctx context.Context, store CompactionStateStore, owned func(scope string, st *compaction.State) bool) error {
	if store == nil {
		return nil
	}
	if r, ok := store.(RevisionHistoryReporter); ok && !r.KeepsRevisionHistory() {
		return nil
	}
	states, err := store.CompactionStates(ctx)
	if err != nil {
		return &ReclaimCompactionError{Err: err}
	}
	for scope, st := range states {
		if st == nil || !owned(scope, st) {
			continue
		}
		if err := store.ClearCompactionState(ctx, scope); err != nil {
			return &ReclaimCompactionError{Scope: scope, Err: err}
		}
	}
	return nil
}

// namespacedTarget returns the store holding tenantID's composite-namespaced
// keys.
//
// With no resolver wired, or a resolver that reports the tenant is not on a
// store of its own, that is the system store. A resolver error FAILS the
// reclamation rather than falling back: scanning the system store for a
// tenant whose keys are on a dedicated Host would report a successful drop
// over data that is still there, which is the defect itself.
func (s *KeyspaceReclaimService) namespacedTarget(ctx context.Context, tenantID string) (ReclaimTarget, error) {
	if s.resolver == nil {
		return s.system, nil
	}
	target, dedicated, err := s.resolver.ReclaimTarget(ctx, tenantID)
	if err != nil {
		return ReclaimTarget{}, &ReclaimStoreUnavailableError{TenantID: tenantID, Err: err}
	}
	if !dedicated {
		return s.system, nil
	}
	return target, nil
}

// reclaim deletes every key under keyPrefixes, drops every secondary index
// named under indexPrefixes, and -- when vectorNS is non-empty -- deletes
// every vector namespace under it, all from one store. held, when set, is the
// fence of the drop or of the cleanup: it is compared with every batch of
// keys a local engine deletes, and checked under the vector namespace's
// reclamation lock before any vector namespace is deleted.
func (s *KeyspaceReclaimService) reclaim(ctx context.Context, t ReclaimTarget, keyPrefixes, indexPrefixes []string, vectorNS string, held reclaimFence) error {
	var fenced func(context.Context) error
	if held != nil {
		fenced = held.check
	}
	if err := reclaimKeys(ctx, t, keyPrefixes, held); err != nil {
		return err
	}
	if err := reclaimIndexes(ctx, t.Index, indexPrefixes); err != nil {
		return err
	}
	return reclaimVectorNamespaces(ctx, t.Vector, vectorNS, fenced)
}

// reclaimKeys deletes every key under each prefix.
//
// When t.KV is a RangeDeleteKV it does so in range proposals of at most
// reclaimRangeDeleteChunkSize listed keys each: the sorted listing is cut into
// chunks, and each chunk's range runs from its first key to the next chunk's
// first key (the last runs to the end of the prefix), so no proposal's apply
// cost is unbounded however large the database is. Every engine and every
// sm_type applies protocol.OpDeleteRange as a batch of deletes over the live
// keys in the range, so index entries, history, lease bindings and per-key
// watch events are what one-at-a-time deletes would have produced, committed
// at one revision rather than one each.
//
// Otherwise it falls back to one Delete per key, O(keys) proposals.
//
// A local engine has no state machine to evaluate a write guard. When it has
// a guarded batch and held is set, its keys go in batches of the same size,
// each comparing held's record inside the batch.
//
// A prefix that matches nothing is success, which is what makes a re-issued
// drop able to finish an interrupted one.
func reclaimKeys(ctx context.Context, t ReclaimTarget, prefixes []string, held reclaimFence) error {
	if t.KV == nil || len(prefixes) == 0 {
		return nil
	}
	for _, prefix := range prefixes {
		if prefix == "" {
			// Unreachable through the constructors in database_keys.go, which
			// refuse an empty scope. Asserted here so a future caller that
			// builds its own list cannot turn a teardown into a store wipe.
			return &ReclaimScopeError{}
		}
		keys, err := t.KV.ListAll(ctx, prefix)
		if err != nil {
			return &ReclaimPrefixError{Prefix: prefix, Op: "list", Err: err}
		}
		if len(keys) == 0 {
			continue
		}
		if local, ok := t.KV.(*BackendKVService); ok && held != nil && local.comparesInWrite() {
			if err := held.deleteLocal(ctx, local, prefix, keys); err != nil {
				return err
			}
			continue
		}
		if ranged, ok := t.KV.(RangeDeleteKV); ok {
			sort.Strings(keys)
			remaining, err := reclaimKeyRanges(ctx, ranged, prefix, keys)
			if err != nil {
				return err
			}
			keys = remaining
		}
		for _, k := range keys {
			if err := t.KV.Delete(ctx, k); err != nil {
				return &ReclaimPrefixError{Prefix: prefix, Op: "delete", Err: err}
			}
		}
	}
	return nil
}

// deleteLocal deletes the keys listed under prefix from local, in batches
// that apply only while the marker holds the drop's tombstone.
func (f *heldDropFence) deleteLocal(ctx context.Context, local *BackendKVService, prefix string, keys []string) error {
	guard := kvstore.Guard{Key: DropFenceKey(f.tenantID, f.db), Value: f.tombstone}
	return deleteLocalGuarded(ctx, local, guard, prefix, keys, &database.DropSupersededError{Name: f.db, TenantID: f.tenantID})
}

// deleteLocalGuarded deletes the keys listed under prefix from local, in
// batches that apply only while guard holds, and returns superseded once one
// did not.
func deleteLocalGuarded(ctx context.Context, local *BackendKVService, guard kvstore.Guard, prefix string, keys []string, superseded error) error {
	for chunk := range slices.Chunk(keys, reclaimRangeDeleteChunkSize) {
		applied, err := local.deleteGuarded(ctx, guard, chunk)
		if err != nil {
			return &ReclaimPrefixError{Prefix: prefix, Op: "delete", Err: err}
		}
		if !applied {
			return superseded
		}
	}
	return nil
}

// reclaimKeyRanges deletes the sorted keys listed under prefix in chunked
// range proposals and returns the keys it left for reclaimKeys to delete one
// at a time: none when every chunk was range-deleted, and every key from the
// first undeleted chunk on when the shard has not activated
// featuregate.RangeDelete -- a group mid-upgrade, where some replica cannot
// apply the opcode. The gate's refusal is a definite answer that nothing was
// proposed, not a failure to guess around, so falling back on it is exact.
func reclaimKeyRanges(ctx context.Context, ranged RangeDeleteKV, prefix string, keys []string) ([]string, error) {
	prefixLimit := prefixEnd([]byte(prefix))
	for start := 0; start < len(keys); start += reclaimRangeDeleteChunkSize {
		end := start + reclaimRangeDeleteChunkSize
		if end > len(keys) {
			end = len(keys)
		}
		rangeEnd := prefixLimit
		if end < len(keys) {
			rangeEnd = []byte(keys[end])
		}
		if err := ranged.DeleteRange(ctx, []byte(keys[start]), rangeEnd); err != nil {
			var notActive *feature.NotActiveError
			if errors.As(err, &notActive) {
				return keys[start:], nil
			}
			return nil, &ReclaimPrefixError{Prefix: prefix, Op: "delete_range", Err: err}
		}
	}
	return nil, nil
}

// reclaimIndexes drops every secondary index whose name begins with one of
// the given prefixes.
//
// The index catalog is a namespace of its own inside the state machine, not a
// range of KV keys, so the prefix deletes above do not reach it. An index
// left behind points at documents that no longer exist and collides with an
// index of the same name in a database later created under the same name --
// the defect go-qrdb#399 fixed one level down, at collection drop.
func reclaimIndexes(ctx context.Context, idx ReclaimIndex, prefixes []string) error {
	if idx == nil || len(prefixes) == 0 {
		return nil
	}
	names, err := idx.ListIndexes(ctx)
	if err != nil {
		return &ReclaimIndexError{Op: "list", Err: err}
	}
	for _, name := range names {
		if !hasAnyPrefix(name, prefixes) {
			continue
		}
		if err := idx.DropIndex(ctx, name); err != nil {
			return &ReclaimIndexError{Name: name, Op: "drop", Err: err}
		}
	}
	return nil
}

// reclaimVectorNamespaces deletes every vector namespace under ns. Vectors
// live in their own per-node store rather than the state machine's keyspace,
// so like the index catalog they survive a key prefix delete. A non-nil fenced
// refusal deletes nothing and is returned as it is.
func reclaimVectorNamespaces(ctx context.Context, vec ReclaimVector, ns string, fenced func(context.Context) error) error {
	if vec == nil || ns == "" {
		return nil
	}
	// Excludes a write already in flight against ns: see the
	// VectorNamespaceLocker doc comment on vectorService. A ReclaimVector
	// that does not implement it (a unit-test double) gets no exclusion,
	// which is fine -- those doubles never race a concurrent write.
	if locker, ok := vec.(VectorNamespaceLocker); ok {
		unlock := locker.LockVectorNamespaceReclaim(ns)
		defer unlock()
	}
	// A vector namespace is not removed by a Raft proposal, so no write
	// guard reaches it: fenced, when set, is the check made in its place.
	// It runs under the reclamation lock, which is held through every
	// delete below, so a successor created after a check made before the
	// lock cannot have its namespaces deleted by this drop (go-qrdb#893).
	if fenced != nil {
		if err := fenced(ctx); err != nil {
			return err
		}
	}
	resp, err := vec.ListNamespaces(ctx, &ListNamespacesRequest{})
	if err != nil {
		return &ReclaimVectorError{Op: "list", Err: err}
	}
	if resp == nil {
		return nil
	}
	for _, info := range resp.Namespaces {
		if !strings.HasPrefix(info.Namespace, ns) {
			continue
		}
		if _, err := vec.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: info.Namespace}); err != nil {
			return &ReclaimVectorError{Namespace: info.Namespace, Op: "delete", Err: err}
		}
	}
	return nil
}

// hasAnyPrefix reports whether s begins with any of the given prefixes.
func hasAnyPrefix(s string, prefixes []string) bool {
	for _, p := range prefixes {
		if p != "" && strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}
