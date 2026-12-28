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

package tenant

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The keys OpenDAO uses in a tenant's own store. A shared-store tenant's
// databases live beside them, at "{database}/", so the first segment holds a
// character no database name may contain.
//
//	~dao/epoch                        the keyspace's epoch
//	~dao/{epoch}/{entityType}/{id}    the records
//	~dao/{epoch}.indexes/{entityType} the index definitions registered
//
// The epoch is drawn at random by the first open and reclaimed with the rest
// of the tenant's keyspace. A tenant created again under the same id draws
// another, so a DAO opened for the earlier tenant names none of its keys. An
// open the removal overtakes may write its epoch after the reclaim: it is then
// refused (stillCurrent), so a successor that finds the epoch is alone in
// using it. The key is left there, since the successor may already have
// records under it.
const (
	daoKeyspace = "~dao/"
	daoEpochKey = daoKeyspace + "epoch"
)

func daoRecordsPrefix(epoch string) string { return daoKeyspace + epoch + "/" }

func daoIndexesKey(epoch, entityType string) string {
	return daoKeyspace + epoch + ".indexes/" + entityType
}

// daoRegisterAttempts bounds how often one open registers again because
// another node registered other definitions of the entity type meanwhile.
const daoRegisterAttempts = 8

// errDAOIndexesContended is returned when every attempt met another
// registration of the same entity type.
var errDAOIndexesContended = errors.New("the entity type's indexes are being registered with other definitions")

// OpenDAO opens a GenericDAO for entityType in tenantID's own store.
//
// The store is resolved through resolver and read on every call, so a tenant
// that is sealed or whose home cannot be reached is refused with an error
// matching ErrTenantSealed, and a deleted one with *TenantDeletedError. No
// other store ever answers for it.
//
// The records live in a keyspace of their own in that store, apart from the
// tenant's databases and identity records. A DAO kept past an undone create
// never reaches a tenant created later under the same id, and an open that such
// an undo overtakes is refused.
//
// The store must implement kvstore.AtomicKVStore. Without a compare, two
// processes could each open a keyspace of their own, so any other store is
// refused with kvstore.ErrAtomicWriteUnsupported before anything is written.
//
// The entity type's tagged and compound indexes are registered with the store
// once: the definitions registered are recorded beside the records, and an
// open that finds its own there proposes nothing, whichever process or
// resolver registered them. The record goes when the tenant's keyspace is
// reclaimed. Other definitions, or an index that is gone, are registered
// again. A store that keeps no index is asked on each open, which writes
// nothing, and the DAO's Find scans it for the same records.
//
// OpenDAO checks no permission of a caller: like Resolve, it trusts tenantID.
// An id Resolve serves without a tenant record is served here too, and a
// tenant created under it later finds those records.
func OpenDAO[E dao.Entity](
	ctx context.Context,
	resolver StoreResolver,
	tenantID, entityType string,
	newEntity func() E,
	opts ...dao.Option,
) (dao.GenericDAO[E], error) {
	if resolver == nil {
		return nil, dao.InvalidConfigError{Field: "resolver", Reason: "cannot be nil"}
	}
	if tenantid.IsSystem(tenantID) {
		tenantID = tenantid.System
	}
	d, err := openDAO(ctx, resolver, tenantID, entityType, newEntity, opts)
	if err != nil {
		return nil, fmt.Errorf("tenant: open DAO %q of tenant %q: %w", entityType, tenantID, err)
	}
	return d, nil
}

func openDAO[E dao.Entity](
	ctx context.Context,
	resolver StoreResolver,
	tenantID, entityType string,
	newEntity func() E,
	opts []dao.Option,
) (dao.GenericDAO[E], error) {
	store, created, err := resolveTenant(ctx, resolver, tenantID)
	if err != nil {
		return nil, err
	}
	atomicStore, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		return nil, kvstore.ErrAtomicWriteUnsupported
	}
	ctx = withOwnIndexRefusals(ctx)
	keyspace := &daoKeyspaceStore{KVStore: store, atomicStore: atomicStore, tenantID: tenantID}
	epoch, err := keyspace.openEpoch(ctx)
	if err != nil {
		return nil, err
	}
	if err := stillCurrent(ctx, resolver, tenantID, created); err != nil {
		return nil, err
	}
	records, err := kvstore.NewNamespacedKVStore(store, daoRecordsPrefix(epoch))
	if err != nil {
		return nil, err
	}
	indexes := &daoIndexes{keyspace: keyspace, records: records, epoch: epoch}
	register := func(entityType string, defs []kvstore.EntityIndex) error {
		return indexes.register(ctx, entityType, defs)
	}
	return dao.New(newDAOStore(records, register), entityType, newEntity, opts...)
}

// resolvedTenantKey is the context key of the *time.Time in which the default
// resolver notes when the tenant whose record it routed by was created. It
// passes through a resolver wrapped around the default one.
type resolvedTenantKey struct{}

// resolveTenant resolves tenantID's store, and reports when the tenant it was
// resolved for was created: zero when the resolver read no tenant record.
func resolveTenant(ctx context.Context, resolver StoreResolver, tenantID string) (kvstore.KVStore, time.Time, error) {
	var created time.Time
	store, err := resolver.Resolve(context.WithValue(ctx, resolvedTenantKey{}, &created), tenantID)
	return store, created, err
}

// stillCurrent refuses an open whose tenant, created at created, was removed
// after its store was resolved. It is asked once the open holds its epoch. A
// removal deletes the tenant's record before it reclaims the keyspace, so a
// tenant still current here held the epoch before any reclaim, which will
// take it. A tenant that is not may hold one written since, or its
// successor's.
func stillCurrent(ctx context.Context, resolver StoreResolver, tenantID string, created time.Time) error {
	_, now, err := resolveTenant(ctx, resolver, tenantID)
	if err != nil {
		return err
	}
	if !created.IsZero() && !now.Equal(created) {
		return ErrTenantNotFound
	}
	return nil
}

// DAOsHoldRecords reports whether tenantID's store holds a record written
// through OpenDAO. An isolation change moves the tenant to another store and
// would leave such records behind.
func DAOsHoldRecords(ctx context.Context, resolver StoreResolver, tenantID string) (bool, error) {
	store, err := resolver.Resolve(ctx, tenantID)
	if err != nil {
		return false, err
	}
	ctx = withOwnIndexRefusals(ctx)
	keyspace := &daoKeyspaceStore{KVStore: store, tenantID: tenantID}
	epoch, err := keyspace.read(ctx, daoEpochKey)
	if err != nil || len(epoch) == 0 {
		return false, err
	}
	found := false
	errFound := errors.New("found")
	err = store.Scan(ctx, daoRecordsPrefix(string(epoch)), func(string, []byte) error {
		found = true
		return errFound
	})
	if found {
		return true, nil
	}
	return false, err
}

// daoKeyspaceStore reads and writes the opener's own keys in a tenant's store.
type daoKeyspaceStore struct {
	kvstore.KVStore
	atomicStore kvstore.AtomicKVStore // KVStore's own; nil when only reading
	tenantID    string
}

// read returns the value of key, nil when it is absent.
func (s *daoKeyspaceStore) read(ctx context.Context, key string) ([]byte, error) {
	value, err := s.Get(ctx, key)
	return value, s.unavailable(err)
}

// swap writes next under key while it still holds prev, nil for an absent key.
func (s *daoKeyspaceStore) swap(ctx context.Context, key string, prev, next []byte) (bool, error) {
	var (
		swapped bool
		err     error
	)
	if prev == nil {
		swapped, err = s.atomicStore.PutIfAbsent(ctx, key, next)
	} else {
		swapped, err = s.atomicStore.CompareAndSwap(ctx, key, prev, next)
	}
	return swapped, s.unavailable(err)
}

// unavailable makes a failure of an isolated tenant's home match
// ErrTenantSealed, as Resolve's own refusal does. The store confined to the
// tenant's identity namespace is the shared one, and its failure is no seal.
func (s *daoKeyspaceStore) unavailable(err error) error {
	var refused *HomeIndexRefusedError
	if err == nil || errors.Is(err, ErrTenantSealed) || errors.As(err, &refused) {
		return err
	}
	if n, ok := s.KVStore.(interface{ Namespace() string }); ok && n.Namespace() == IdentityNamespace(s.tenantID) {
		return err
	}
	return &TenantHomeUnavailableError{TenantID: s.tenantID, Err: err}
}

// openEpoch returns the keyspace's epoch, drawing it when there is none.
func (s *daoKeyspaceStore) openEpoch(ctx context.Context) (string, error) {
	epoch, err := s.read(ctx, daoEpochKey)
	if err != nil || len(epoch) > 0 {
		return string(epoch), err
	}
	done, err := daoTurns.take(ctx, s.tenantID)
	if err != nil {
		return "", err
	}
	defer done()
	epoch, err = s.read(ctx, daoEpochKey)
	if err != nil || len(epoch) > 0 {
		return string(epoch), err
	}
	drawn := rand.Text()
	if swapped, err := s.swap(ctx, daoEpochKey, nil, []byte(drawn)); err != nil || swapped {
		return drawn, err
	}
	epoch, err = s.read(ctx, daoEpochKey)
	if err == nil && len(epoch) == 0 {
		err = ErrTenantNotFound // reclaimed since: the tenant is being removed
	}
	return string(epoch), err
}

// daoIndexes registers one open's index definitions, for as long as dao.New
// runs.
type daoIndexes struct {
	keyspace *daoKeyspaceStore
	records  kvstore.KVStore
	epoch    string
}

// daoDefinitions maps an index name to the definition registered under it.
type daoDefinitions map[string]string

// register registers indexes unless the store already serves these same
// definitions. Concurrent opens in this process take turns, so first opens
// propose once.
func (r *daoIndexes) register(ctx context.Context, entityType string, indexes []kvstore.EntityIndex) error {
	want := make(daoDefinitions, len(indexes))
	for i := range indexes {
		want[indexes[i].ResolvedName(entityType)] = fmt.Sprintf("%#v", indexes[i])
	}
	key := daoIndexesKey(r.epoch, entityType)
	_, have, err := r.definitions(ctx, key)
	if err != nil {
		return err
	}
	if r.serves(ctx, have, want, entityType, indexes) {
		return nil
	}

	done, err := daoTurns.take(ctx, r.keyspace.tenantID)
	if err != nil {
		return err
	}
	defer done()
	for range daoRegisterAttempts {
		raw, have, err := r.definitions(ctx, key)
		if err != nil {
			return err
		}
		if r.serves(ctx, have, want, entityType, indexes) {
			return nil
		}
		// A definition about to be replaced is struck first, so a failure
		// part-way leaves none recorded that the store no longer serves.
		kept := maps.Clone(have)
		maps.DeleteFunc(kept, func(name, def string) bool {
			next, replaced := want[name]
			return replaced && next != def
		})
		if len(kept) != len(have) {
			var swapped bool
			if raw, swapped, err = r.record(ctx, key, raw, kept); err != nil {
				return err
			}
			if !swapped {
				continue
			}
		}
		if err := r.records.RegisterEntityIndexes(entityType, indexes); err != nil {
			return err
		}
		// A home may take the declaration only with its next operation, and
		// report a refusal of it to another caller's. These probes ask for the
		// refusals of this registration, which are nobody else's.
		probeCtx := withOwnIndexRefusals(ctx, r.storeNames(entityType, indexes)...)
		for i := range indexes {
			if err := r.probe(probeCtx, entityType, &indexes[i]); err != nil {
				return err
			}
		}
		maps.Copy(kept, want)
		_, swapped, err := r.record(ctx, key, raw, kept)
		if err != nil {
			return err
		}
		if swapped {
			return nil
		}
	}
	return errDAOIndexesContended
}

// storeNames returns the names the tenant's store knows indexes under.
func (r *daoIndexes) storeNames(entityType string, indexes []kvstore.EntityIndex) []string {
	names := make([]string, len(indexes))
	for i := range indexes {
		names[i] = daoRecordsPrefix(r.epoch) + indexes[i].ResolvedName(entityType)
	}
	return names
}

// definitions reads the definitions recorded under key, and their encoding.
func (r *daoIndexes) definitions(ctx context.Context, key string) ([]byte, daoDefinitions, error) {
	raw, err := r.keyspace.read(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	have := daoDefinitions{}
	if raw != nil {
		if err := json.Unmarshal(raw, &have); err != nil {
			return nil, nil, fmt.Errorf("decode the registered index definitions: %w", err)
		}
	}
	return raw, have, nil
}

// record replaces the encoding prev under key with defs.
func (r *daoIndexes) record(ctx context.Context, key string, prev []byte, defs daoDefinitions) ([]byte, bool, error) {
	next, err := json.Marshal(defs)
	if err != nil {
		return nil, false, err
	}
	swapped, err := r.keyspace.swap(ctx, key, prev, next)
	return next, swapped, err
}

// serves reports whether every wanted definition is the one recorded, and its
// index still exists.
func (r *daoIndexes) serves(ctx context.Context, have, want daoDefinitions, entityType string, indexes []kvstore.EntityIndex) bool {
	for name, def := range want {
		if have[name] != def {
			return false
		}
	}
	for i := range indexes {
		if r.probe(ctx, entityType, &indexes[i]) != nil {
			return false
		}
	}
	return true
}

// probe returns an error when the store has no such index. It scans an empty
// interval, whose bounds a numeric index accepts too.
func (r *daoIndexes) probe(ctx context.Context, entityType string, ei *kvstore.EntityIndex) error {
	name, bound := ei.ResolvedName(entityType), []byte("0")
	if ei.IsCompound() {
		_, err := r.records.ScanCompoundIndex(ctx, name, nil, bound, bound)
		return err
	}
	_, err := r.records.ScanIndex(ctx, name, bound, bound)
	return err
}

// daoTurns serialises the writes of concurrent opens for one tenant.
var daoTurns daoTurnstile

// daoTurnstile hands out one turn at a time for a key, and keeps nothing
// about a key no caller holds or waits for. The zero value is ready to use.
type daoTurnstile struct {
	mu    sync.Mutex
	turns map[string]*daoTurn
}

type daoTurn struct {
	held  chan struct{}
	users int
}

// take waits for key's turn until ctx ends. The caller ends the turn with done.
func (t *daoTurnstile) take(ctx context.Context, key string) (done func(), err error) {
	t.mu.Lock()
	turn := t.turns[key]
	if turn == nil {
		turn = &daoTurn{held: make(chan struct{}, 1)}
		if t.turns == nil {
			t.turns = make(map[string]*daoTurn)
		}
		t.turns[key] = turn
	}
	turn.users++
	t.mu.Unlock()

	leave := func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		if turn.users--; turn.users == 0 {
			delete(t.turns, key)
		}
	}
	select {
	case turn.held <- struct{}{}:
		return func() { <-turn.held; leave() }, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}

// daoStore is the records' store with its index registration replaced.
type daoStore struct {
	kvstore.KVStore
	register func(entityType string, indexes []kvstore.EntityIndex) error
}

// RegisterEntityIndexes implements kvstore.KVStore.
func (s *daoStore) RegisterEntityIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	return s.register(entityType, indexes)
}

// newDAOStore replaces store's index registration with register and keeps the
// optional capabilities a DAO looks for: it offers exactly those store has.
func newDAOStore(store kvstore.KVStore, register func(string, []kvstore.EntityIndex) error) kvstore.KVStore {
	base := &daoStore{KVStore: store, register: register}
	atomicStore, isAtomic := store.(kvstore.AtomicKVStore)
	batchStore, isBatch := store.(kvstore.MultiGuardedBatchKVStore)
	switch {
	case isAtomic && isBatch:
		return &struct {
			*daoStore
			daoAtomicOps
			daoBatchOps
		}{base, daoAtomicOps{atomicStore}, daoBatchOps{batchStore}}
	case isAtomic:
		return &struct {
			*daoStore
			daoAtomicOps
		}{base, daoAtomicOps{atomicStore}}
	case isBatch:
		return &struct {
			*daoStore
			daoBatchOps
		}{base, daoBatchOps{batchStore}}
	default:
		return base
	}
}

// daoAtomicOps forwards what kvstore.AtomicKVStore adds to a KVStore.
type daoAtomicOps struct{ atomicStore kvstore.AtomicKVStore }

func (o daoAtomicOps) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return o.atomicStore.PutIfAbsent(ctx, key, value)
}

func (o daoAtomicOps) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return o.atomicStore.CompareAndDelete(ctx, key, expected)
}

func (o daoAtomicOps) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return o.atomicStore.CompareAndSwap(ctx, key, expected, next)
}

// daoBatchOps forwards what kvstore.MultiGuardedBatchKVStore adds to a KVStore.
type daoBatchOps struct {
	batchStore kvstore.MultiGuardedBatchKVStore
}

func (o daoBatchOps) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return o.batchStore.PutAllIfUnchanged(ctx, guardKey, guardValue, writes)
}

func (o daoBatchOps) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return o.batchStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// HasGuardedBatch implements kvstore.GuardedBatchReporter.
func (o daoBatchOps) HasGuardedBatch() bool { return kvstore.HasGuardedBatch(o.batchStore) }
