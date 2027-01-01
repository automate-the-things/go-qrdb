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
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// buildDedicatedStoreServices builds a *DatabaseServices bundle directly over
// a barrier-enabled, non-raft dedicated-store database's own encrypting
// Backend() -- database.BarrierBackend, wrapping the database's own storage
// with AES-256-GCM keyed by its own barrier (see database.DatabaseBarrierManager
// and database.Manager.Create/Open). No Raft group is involved: this is the
// "lighter, single-node store" path for a database whose dedicated store is a
// plain --data-dir directory rather than Backend == database.BackendRaft.
//
// Raft-backed isolation is deliberately NOT served here: a database with
// Backend == database.BackendRaft never gets a per-database barrier bolted
// onto a shared/prefix tenant. Raft-backed encryption at rest comes ONLY from
// an IsolationRaft tenant's dedicated shard (see RaftBackendFactory.Services,
// keyed by the OWNING TENANT's barrier), never from a database-level barrier
// independent of tenant isolation.
//
// The Collection service built here is the one the registry accessor returns
// for this path: it is NOT rebuilt over a namespace wrapper, because this
// database's own encrypting store belongs to exactly one (tenant, database)
// pair already -- there is no shared keyspace to separate from. Contrast
// applyComposite, which must rebuild for exactly the opposite reason.
//
// It provides KV and a KV-backed Collection service (no secondary indexes,
// since IndexServicer has no direct-storage implementation over a plain
// database.Backend today). Every other engine -- MVCC, Batch, Transaction,
// Lease, TimeSeries, Index, Watch, Vector -- has no direct-storage
// implementation over a plain database.Backend and is left nil. The REST/
// gRPC/QUIC/MCP service accessors already treat a nil engine as
// "not implemented for this database" (service.ServiceNotImplementedError --
// see restServiceRegistry.MVCCService et al.) rather than panicking or
// silently falling back to the shared, unencrypted store, so this is a safe,
// fail-closed partial bundle rather than a silent capability downgrade.
//
// The backend already fails closed while its barrier is sealed
// (database.BarrierBackend returns database.SealedError from every
// operation); NewNamedBackendKVService translates that into a
// service.BarrierSealedError so transports map it to their standard
// sealed-barrier status instead of a generic internal error.
// Collection here is wired with a SequenceServicer
// (service.CollectionService.WithSequenceService) built over the same KV
// handle by value compare-and-swap (service.NewValueSequenceService): this
// path's plain database.Backend has no MVCC revision or transaction layer
// for service.NewSequenceService, but its database.AtomicBackend guarded
// writes advance a sequence as safely on one node. The sequence state lives
// in the database's own store, so an IDStrategyIncrement collection
// continues its IDs across a close and reopen instead of restarting a
// process-local counter. A backend without the atomic writes refuses the
// allocation (kvstore.ErrAtomicWriteUnsupported) rather than degrading.
//
// sqlDataCheck is the node's check for SQL data, which the KV handle makes
// before it stores a SQL key; nil makes none.
func buildDedicatedStoreServices(db *database.Database, sqlDataCheck func() error) *DatabaseServices {
	// dropCheck is run by every mutating BackendKVService method before it
	// delegates to db.Backend(), so a handle resolved before a
	// Manager.Drop began answers database.DroppingError instead of reaching
	// a store the drop is about to close and remove (see the dropCheck field
	// of service.BackendKVService for why a check suffices for a dedicated
	// local store).
	dropCheck := func() error {
		if db.Dropping() {
			return &database.DroppingError{Name: db.Name()}
		}
		return nil
	}
	kv := service.NewNamedBackendKVService(db.Name(), db.Backend(), dropCheck, sqlDataCheck)
	return &DatabaseServices{
		Name:       db.Name(),
		KV:         kv,
		Collection: service.NewCollectionService(kv).WithSequenceService(service.NewValueSequenceService(kv)),
	}
}

// dedicatedStoreServiceCache caches per-database dedicated-store service
// bundles (buildDedicatedStoreServices) so restServiceRegistry.resolve does
// not rebuild one on every request. It is safe for concurrent use.
type dedicatedStoreServiceCache struct {
	mu      sync.RWMutex
	entries map[string]*dedicatedStoreServiceEntry

	// meter holds every collection service built here to its tenant's
	// collection limit. Set once, before the first build; nil enforces none.
	meter *collectionMeter

	// sqlDataCheck is the node's check for SQL data, which every store built
	// here makes before it stores a SQL key. Set once, before the first
	// build; nil when the registry has no key-value service of the node.
	sqlDataCheck func() error
}

// dedicatedStoreServiceEntry pairs a cached bundle with the *database.Database
// instance it was built from, so a subsequent database.Manager.Get returning a
// DIFFERENT instance for the same name (e.g. a drop followed by a recreate)
// invalidates the cache instead of serving a stale, closed backend.
type dedicatedStoreServiceEntry struct {
	db   *database.Database
	svcs *DatabaseServices
}

// newDedicatedStoreServiceCache creates an empty cache.
func newDedicatedStoreServiceCache() *dedicatedStoreServiceCache {
	return &dedicatedStoreServiceCache{entries: make(map[string]*dedicatedStoreServiceEntry)}
}

// getOrBuild returns the cached bundle for db, building and caching one with
// buildDedicatedStoreServices when absent or when db is a different
// *database.Database instance than the one currently cached under its name.
func (c *dedicatedStoreServiceCache) getOrBuild(db *database.Database) *DatabaseServices {
	name := db.Name()

	c.mu.RLock()
	if e, ok := c.entries[name]; ok && e.db == db {
		c.mu.RUnlock()
		return e.svcs
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[name]; ok && e.db == db {
		return e.svcs
	}
	svcs := buildDedicatedStoreServices(db, c.sqlDataCheck)
	c.meter.apply(svcs.Collection)
	c.entries[name] = &dedicatedStoreServiceEntry{db: db, svcs: svcs}
	return svcs
}
