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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// collectionWorkPrefix is the key prefix of the collection work journal; see
// service.CollectionWorkPrefix, where it is declared so the tenant keyspace
// reclamation can remove a deleted tenant's entries.
const collectionWorkPrefix = service.CollectionWorkPrefix

// collectionWorkEntry is one journal entry. Tenant, Database and Name are
// read from the value, never parsed back out of the key, because a
// collection name may contain '/'; the key must equal the one they derive
// (collectionWorkKey) or the entry is not acted on. Nonce makes every Record
// a distinct value, so the sweeper's compare-and-delete of an entry it saw
// settled cannot remove one a later transition re-recorded.
type collectionWorkEntry struct {
	Tenant     string    `json:"tenant"`
	Database   string    `json:"database"`
	Name       string    `json:"name"`
	Nonce      string    `json:"nonce"`
	RecordedAt time.Time `json:"recorded_at"`
}

// collectionWorkKey returns the journal key of one collection.
func collectionWorkKey(tenantID, database, name string) string {
	return collectionWorkPrefix + tenantID + "/" + database + "/" + name
}

// collectionWorkJournal writes one tenant's journal entries into the raw
// (un-namespaced) KV of the store its collections live in.
type collectionWorkJournal struct {
	kv     collectionWorkStore
	tenant string
	now    func() time.Time
}

// collectionWorkStore is the store a collection work journal lives in: the
// raw KV of a tenant host or of the system tenant's shared bundle (a
// service.KVServicer), or an isolated tenant's home store (homeWorkStore).
type collectionWorkStore interface {
	Put(ctx context.Context, key string, value []byte) error
	Scan(ctx context.Context, prefix string) (map[string][]byte, error)
	CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error)
}

// homeWorkStore is a tenant's home store (tenant.StoreResolver.Resolve) seen
// as a collectionWorkStore. Row 1729 slice 3: a barrier tenant's work
// journal lives in its home, never in the system shard.
type homeWorkStore struct{ store kvstore.KVStore }

func (h homeWorkStore) Put(ctx context.Context, key string, value []byte) error {
	return h.store.Put(ctx, key, value)
}

func (h homeWorkStore) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	out := make(map[string][]byte)
	err := h.store.Scan(ctx, prefix, func(key string, value []byte) error {
		out[key] = append([]byte(nil), value...)
		return nil
	})
	return out, err
}

func (h homeWorkStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	atomic, ok := h.store.(kvstore.AtomicKVStore)
	if !ok {
		return false, ErrCollectionWorkHomeNotAtomic
	}
	return atomic.CompareAndDelete(ctx, key, expected)
}

// ErrCollectionWorkHomeNotAtomic is returned when a tenant's home store
// cannot compare-and-delete, so a settled work entry cannot be removed
// without racing a newer one.
var ErrCollectionWorkHomeNotAtomic = errors.New("server: tenant home store has no compare-and-delete for collection work")

// ErrCollectionWorkHomesNotWired is returned by a barrier tenant's work
// journal when the server resolves no tenant home stores
// (WithCollectionWorkHomes). It fails closed: the entry is never written to
// the shared store instead.
var ErrCollectionWorkHomesNotWired = errors.New("server: no tenant home stores are wired for collection work")

// homeCollectionWorkJournal records a barrier tenant's collection work in the
// tenant's home store, resolved on every Record so a home attached after the
// registry was built, or a sealed tenant, is seen as it is now.
type homeCollectionWorkJournal struct {
	homes  tenant.StoreResolver
	tenant string
}

// Record implements service.CollectionWorkJournal.
func (j *homeCollectionWorkJournal) Record(ctx context.Context, database, name string) error {
	if j.homes == nil {
		return ErrCollectionWorkHomesNotWired
	}
	store, err := j.homes.Resolve(ctx, j.tenant)
	if err != nil {
		return err
	}
	return (&collectionWorkJournal{kv: homeWorkStore{store: store}, tenant: j.tenant}).Record(ctx, database, name)
}

// Compile-time interface check.
var _ service.CollectionWorkJournal = (*collectionWorkJournal)(nil)

// Record writes a fresh entry for database/name.
func (j *collectionWorkJournal) Record(ctx context.Context, database, name string) error {
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	now := time.Now
	if j.now != nil {
		now = j.now
	}
	data, err := json.Marshal(&collectionWorkEntry{
		Tenant: j.tenant, Database: database, Name: name,
		Nonce: hex.EncodeToString(nonce[:]), RecordedAt: now(),
	})
	if err != nil {
		return err
	}
	return j.kv.Put(ctx, collectionWorkKey(j.tenant, database, name), data)
}

// collectionWorkItem is one journal entry as scanned: the entry, and the key
// and exact bytes a compare-and-delete settles it with.
type collectionWorkItem struct {
	key   string
	raw   []byte
	entry collectionWorkEntry
}

// scanCollectionWork reads every well-formed journal entry in kv. An entry
// that does not decode, or whose key is not the one its own fields derive, is
// skipped: nothing is torn down on the word of a record that does not agree
// with itself.
func scanCollectionWork(ctx context.Context, kv collectionWorkStore) ([]collectionWorkItem, error) {
	raw, err := kv.Scan(ctx, collectionWorkPrefix)
	if err != nil {
		return nil, err
	}
	items := make([]collectionWorkItem, 0, len(raw))
	for key, value := range raw {
		var entry collectionWorkEntry
		if err := json.Unmarshal(value, &entry); err != nil {
			continue
		}
		if entry.Tenant == "" || entry.Database == "" || entry.Name == "" || key != collectionWorkKey(entry.Tenant, entry.Database, entry.Name) {
			continue
		}
		items = append(items, collectionWorkItem{key: key, raw: value, entry: entry})
	}
	return items, nil
}

// CollectionWorkNotServedError is returned when the collection sweeper asks
// for a journaled database this node does not serve from the store the
// journal entry was found in: a raft tenant (whose databases have no journal)
// or a volume tenant whose Host is not started here.
type CollectionWorkNotServedError struct {
	TenantID string
	Database string
}

// Error returns a human-readable description.
func (e *CollectionWorkNotServedError) Error() string {
	return "server: collection work for " + e.TenantID + "/" + e.Database + " is not served by this node"
}

// journaledCollectionService resolves the collection service of a database a
// collection work journal entry names, WITHOUT the node-local catalog check
// resolve applies to a request.
//
// The catalog cannot be consulted: a prefix tenant's named database lives in
// the shared replicated store, but only the node that created it holds its
// catalog entry, and the node leading the store after a leader change is
// usually not that node. The journal entry is itself the evidence: it was
// written into this store by a collection service built for exactly this
// (tenant, database). Tenant resolution -- existence, isolation, a sealed
// barrier -- still applies, and so does the storage quota wrapper, so a sweep
// releases what it frees.
func (r *restServiceRegistry) journaledCollectionService(tenantID, db string) (service.CollectionServicer, error) {
	isolation, info, err := r.resolveTenant(tenantID)
	if err != nil {
		return nil, err
	}
	if isolation == tenant.IsolationBarrier && (r.homes != nil || r.raftBackend != nil) {
		// Row 1729 slice 5: a barrier tenant's databases are served from
		// its data home, and so is the journal the sweeper found there.
		managed, err := r.managedDatabase(tenantID, db)
		if err != nil {
			return nil, err
		}
		svcs, err := r.resolveHome(tenantID, db, info, managed)
		if err != nil {
			return nil, err
		}
		if svcs.Collection == nil {
			return nil, notImplemented("collection", "")
		}
		return svcs.Collection, nil
	}
	var base *DatabaseServices
	switch isolation {
	case tenant.IsolationVolume:
		if r.tenantHosts == nil || !r.tenantHosts.Started(tenantID) {
			return nil, &CollectionWorkNotServedError{TenantID: tenantID, Database: db}
		}
		if base, err = r.tenantHosts.Services(context.Background(), tenantID); err != nil {
			return nil, err
		}
	case tenant.IsolationRaft:
		return nil, &CollectionWorkNotServedError{TenantID: tenantID, Database: db}
	default:
		// The bundle resolve serves this database from: one registered
		// under its name, else the default the shared store is built over.
		if base = r.dbReg.GetOrDefault(db); base == nil {
			base = r.dbReg.Default()
		}
		if base == nil {
			return nil, &CollectionWorkNotServedError{TenantID: tenantID, Database: db}
		}
		managed, err := r.managedDatabase(tenantID, db)
		if err != nil {
			return nil, err
		}
		fence, err := r.sharedStoreFence(tenantID, db, managed)
		if err != nil {
			return nil, err
		}
		svcs := r.applyQuota(r.applyCompositeJournal(base, tenantID, db, fence, r.sharedStoreJournal(base, tenantID, info)), tenantID, info)
		if svcs.Collection == nil {
			return nil, notImplemented("collection", "")
		}
		return svcs.Collection, nil
	}
	if base == nil {
		return nil, &CollectionWorkNotServedError{TenantID: tenantID, Database: db}
	}
	// The sweeper's write is a collection-lifecycle transition, not the drop
	// reclamation itself, so it is fenced exactly like any other write to
	// this database's keyspace: a drop in flight refuses it, same as a
	// request that resolved the same (tenant, db) through resolve.
	managed, err := r.managedDatabase(tenantID, db)
	if err != nil {
		return nil, err
	}
	fence, err := r.sharedStoreFence(tenantID, db, managed)
	if err != nil {
		return nil, err
	}
	svcs := r.applyQuota(r.applyComposite(base, tenantID, db, fence), tenantID, info)
	if svcs.Collection == nil {
		return nil, notImplemented("collection", "")
	}
	return svcs.Collection, nil
}

// journaledCollectionResolver is the registry capability the collection
// sweeper resolves journaled work through. restServiceRegistry implements it.
type journaledCollectionResolver interface {
	journaledCollectionService(tenantID, db string) (service.CollectionServicer, error)
}

var _ journaledCollectionResolver = (*restServiceRegistry)(nil)
