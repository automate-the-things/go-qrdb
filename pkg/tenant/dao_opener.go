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

package tenant

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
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
//	~dao/epoch/{incarnation}         the epoch of that incarnation
//	~dao/{epoch}/{entityType}/{id}   the records
//	~dao/{epoch}.indexes/{indexName} the definition that index has
//
// The epoch is drawn at random by the incarnation's first open. A tenant
// created again under the same id is another incarnation and draws another
// epoch, whether or not the earlier one's keyspace was reclaimed.
const (
	daoKeyspace    = "~dao/"
	daoEpochPrefix = daoKeyspace + "epoch/"
)

// daoEpochKey returns the key of the epoch of the tenant created at created.
// An id without a tenant record has a zero time, and an epoch of its own.
func daoEpochKey(created time.Time) string {
	if created.IsZero() {
		return daoEpochPrefix + "0"
	}
	return daoEpochPrefix + strconv.FormatInt(created.UnixNano(), 10)
}

func daoRecordsPrefix(epoch string) string { return daoKeyspace + epoch + "/" }

func daoIndexKey(epoch, indexName string) string {
	return daoKeyspace + epoch + ".indexes/" + indexName
}

// OpenDAO opens a GenericDAO for entityType in tenantID's own store.
//
// The store is resolved through resolver and read on every call, so a tenant
// that is sealed or whose home cannot be reached is refused with an error
// matching ErrTenantSealed, and a deleted one with *TenantDeletedError. No
// other store ever answers for it.
//
// The records live in a keyspace of their own in that store, apart from the
// tenant's databases and identity records. They belong to the tenant's
// incarnation: a tenant created again under the same id starts with none, even
// while the earlier one's are still in the store.
//
// Each operation of the DAO asks the resolver again. Once the tenant is
// removed it is refused as Resolve refuses the id, or with ErrTenantNotFound
// when another tenant has the id. Once the tenant's isolation has changed it
// is refused with ErrConcurrentUpdate: open the DAO again.
//
// The store must implement kvstore.AtomicKVStore. Without a compare, two
// processes could each open a keyspace of their own, so any other store is
// refused with kvstore.ErrAtomicWriteUnsupported before anything is written.
//
// The entity type's tagged and compound indexes are registered with the store
// once. The definition of each is recorded beside the records before the store
// is asked for the index, and an open that finds its own there, and the index,
// writes nothing, whichever process or resolver registered it. The first
// definition of an index stays: an open with another one, such as a unique
// index where a non-unique one was registered, is refused before the store is
// asked. Under another dao.WithDatabase name it is another index over the same
// records.
// The definitions go when the tenant's keyspace is reclaimed. An index that is
// gone is registered again. A store that keeps no index is asked on each open,
// and the DAO's Find scans it for the same records.
//
// OpenDAO checks no permission of a caller: like Resolve, it trusts tenantID.
// An id Resolve serves without a tenant record is served here too, and a
// tenant created under it later has none of those records. The incarnation is
// known from the resolver NewStoreResolver returns, also when another one is
// wrapped around it: a resolver that does not ask it serves every tenant as an
// id without a record.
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
	store, opened, err := resolveTenant(ctx, resolver, tenantID)
	if err != nil {
		return nil, err
	}
	atomicStore, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		return nil, kvstore.ErrAtomicWriteUnsupported
	}
	ctx = withOwnIndexRefusals(ctx)
	keyspace := &daoKeyspaceStore{KVStore: store, atomicStore: atomicStore, tenantID: tenantID}
	epoch, err := keyspace.openEpoch(ctx, daoEpochKey(opened.created))
	if err != nil {
		return nil, err
	}
	tenant := &daoTenant{resolver: resolver, tenantID: tenantID, opened: opened}
	if err := tenant.current(ctx); err != nil {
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
	return dao.New(newDAOStore(records, tenant, register), entityType, newEntity, opts...)
}

// resolvedTenantKey is the context key of the *resolvedTenant in which the
// default resolver notes the tenant whose record it routed by. It passes
// through a resolver wrapped around the default one.
type resolvedTenantKey struct{}

// resolvedTenant is what a tenant's record said when its store was resolved.
// It is zero when the resolver read no tenant record.
type resolvedTenant struct {
	created   time.Time
	isolation IsolationType
}

// resolveTenant resolves tenantID's store and the tenant it was resolved for.
func resolveTenant(ctx context.Context, resolver StoreResolver, tenantID string) (kvstore.KVStore, resolvedTenant, error) {
	var tenant resolvedTenant
	store, err := resolver.Resolve(context.WithValue(ctx, resolvedTenantKey{}, &tenant), tenantID)
	return store, tenant, err
}

// errDAOIsolationChanged is returned by a DAO opened before its tenant's
// isolation changed.
var errDAOIsolationChanged = fmt.Errorf("the tenant's isolation changed since the DAO was opened: %w", ErrConcurrentUpdate)

// daoTenant is the tenant a DAO was opened for.
type daoTenant struct {
	resolver StoreResolver
	tenantID string
	opened   resolvedTenant
}

// current refuses when the tenant the DAO was opened for no longer has the id,
// cannot be reached, or keeps its records in another store by now.
func (t *daoTenant) current(ctx context.Context) error {
	_, now, err := resolveTenant(ctx, t.resolver, t.tenantID)
	switch {
	case err != nil:
		return err
	case !now.created.Equal(t.opened.created):
		return ErrTenantNotFound
	case now.isolation != t.opened.isolation:
		return errDAOIsolationChanged
	}
	return nil
}

// DAOsHoldRecords reports whether tenantID's store holds a record written
// through OpenDAO. An isolation change moves the tenant to another store and
// would leave such records behind.
func DAOsHoldRecords(ctx context.Context, resolver StoreResolver, tenantID string) (bool, error) {
	store, tenant, err := resolveTenant(ctx, resolver, tenantID)
	if err != nil {
		return false, err
	}
	ctx = withOwnIndexRefusals(ctx)
	keyspace := &daoKeyspaceStore{KVStore: store, tenantID: tenantID}
	epoch, err := keyspace.read(ctx, daoEpochKey(tenant.created))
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

// openEpoch returns the epoch under key, drawing it when there is none.
func (s *daoKeyspaceStore) openEpoch(ctx context.Context, key string) (string, error) {
	epoch, err := s.read(ctx, key)
	if err != nil || len(epoch) > 0 {
		return string(epoch), err
	}
	done, err := daoTurns.take(ctx, s.tenantID)
	if err != nil {
		return "", err
	}
	defer done()
	epoch, err = s.read(ctx, key)
	if err != nil || len(epoch) > 0 {
		return string(epoch), err
	}
	drawn := rand.Text()
	if swapped, err := s.swap(ctx, key, nil, []byte(drawn)); err != nil || swapped {
		return drawn, err
	}
	epoch, err = s.read(ctx, key)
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

// daoIndexClaim is an index and the definition an open has for it.
type daoIndexClaim struct {
	index      *kvstore.EntityIndex
	name       string // the index's name within the records
	key        string // where the definition is recorded
	definition []byte
}

// daoIndexDefinition is the recorded form of an index's definition. The name
// is in its key.
type daoIndexDefinition struct {
	Prefix        string   `json:"prefix"`
	Fields        []string `json:"fields"`
	Unique        bool     `json:"unique,omitempty"`
	Sparse        bool     `json:"sparse,omitempty"`
	CaseSensitive bool     `json:"case_sensitive,omitempty"`
	Numeric       bool     `json:"numeric,omitempty"`
}

// claims returns what this open has to record for indexes.
func (r *daoIndexes) claims(entityType string, indexes []kvstore.EntityIndex) ([]daoIndexClaim, error) {
	claims := make([]daoIndexClaim, len(indexes))
	for i := range indexes {
		ei := &indexes[i]
		def := daoIndexDefinition{
			Prefix:        ei.ResolvedPrefix(entityType),
			Fields:        ei.JSONFieldNames,
			Unique:        ei.Unique,
			Sparse:        ei.Sparse,
			CaseSensitive: ei.CaseSensitive,
			Numeric:       ei.Numeric,
		}
		if !ei.IsCompound() {
			def.Fields = []string{ei.JSONFieldName}
		}
		raw, err := json.Marshal(def)
		if err != nil {
			return nil, err
		}
		name := ei.ResolvedName(entityType)
		claims[i] = daoIndexClaim{index: ei, name: name, key: daoIndexKey(r.epoch, name), definition: raw}
	}
	return claims, nil
}

// register registers indexes unless the store already serves them.
//
// An engine takes the name of an index it has as that index, whatever else the
// declaration says. So a definition is recorded before it is proposed, only
// where none is, and never changed or withdrawn: a proposal whose outcome is
// unknown may still reach the store. Whichever process proposes an index, it
// is the recorded one.
//
// Concurrent opens in this process take turns, so first opens propose once.
func (r *daoIndexes) register(ctx context.Context, entityType string, indexes []kvstore.EntityIndex) error {
	claims, err := r.claims(entityType, indexes)
	if err != nil {
		return err
	}
	if missing, err := r.unrecorded(ctx, claims); err != nil {
		return err
	} else if len(missing) == 0 && r.probe(ctx, claims) == nil {
		return nil
	}

	done, err := daoTurns.take(ctx, r.keyspace.tenantID)
	if err != nil {
		return err
	}
	defer done()
	missing, err := r.unrecorded(ctx, claims)
	if err != nil {
		return err
	}
	if len(missing) == 0 && r.probe(ctx, claims) == nil {
		return nil
	}
	for i := range missing {
		if err := r.record(ctx, &missing[i]); err != nil {
			return err
		}
	}
	if err := r.records.RegisterEntityIndexes(entityType, indexes); err != nil {
		return err
	}
	// A home may take the declaration only with its next operation, and
	// report a refusal of it to another caller's. These probes ask for the
	// refusals of this registration, which are nobody else's.
	return r.probe(withOwnIndexRefusals(ctx, r.storeNames(claims)...), claims)
}

// storeNames returns the names the tenant's store knows the indexes under.
func (r *daoIndexes) storeNames(claims []daoIndexClaim) []string {
	names := make([]string, len(claims))
	for i := range claims {
		names[i] = daoRecordsPrefix(r.epoch) + claims[i].name
	}
	return names
}

// unrecorded returns the claims whose index has no recorded definition, and
// refuses when one has another.
func (r *daoIndexes) unrecorded(ctx context.Context, claims []daoIndexClaim) ([]daoIndexClaim, error) {
	var missing []daoIndexClaim
	for i := range claims {
		recorded, err := r.keyspace.read(ctx, claims[i].key)
		switch {
		case err != nil:
			return nil, err
		case recorded == nil:
			missing = append(missing, claims[i])
		case !bytes.Equal(recorded, claims[i].definition):
			return nil, claims[i].conflict(recorded)
		}
	}
	return missing, nil
}

// record records the claim's definition unless another process has recorded
// one, and refuses when that is another definition.
func (r *daoIndexes) record(ctx context.Context, claim *daoIndexClaim) error {
	if swapped, err := r.keyspace.swap(ctx, claim.key, nil, claim.definition); err != nil || swapped {
		return err
	}
	recorded, err := r.keyspace.read(ctx, claim.key)
	switch {
	case err != nil:
		return err
	case recorded == nil:
		return ErrTenantNotFound // reclaimed since: the tenant is being removed
	case !bytes.Equal(recorded, claim.definition):
		return claim.conflict(recorded)
	}
	return nil
}

// conflict is the refusal of a definition other than the recorded one.
func (c *daoIndexClaim) conflict(recorded []byte) error {
	return fmt.Errorf("index %q keeps the definition it was first registered with: registered %s, now %s",
		c.name, recorded, c.definition)
}

// probe returns an error when the store lacks one of the indexes. It scans an
// empty interval, whose bounds a numeric index accepts too.
func (r *daoIndexes) probe(ctx context.Context, claims []daoIndexClaim) error {
	bound := []byte("0")
	for i := range claims {
		var err error
		if claims[i].index.IsCompound() {
			_, err = r.records.ScanCompoundIndex(ctx, claims[i].name, nil, bound, bound)
		} else {
			_, err = r.records.ScanIndex(ctx, claims[i].name, bound, bound)
		}
		if err != nil {
			return err
		}
	}
	return nil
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

// daoStore is the records' store as one DAO uses it: every operation is
// refused once the DAO's tenant is no longer current, and index registration
// is replaced.
type daoStore struct {
	records  kvstore.KVStore
	tenant   *daoTenant
	register func(entityType string, indexes []kvstore.EntityIndex) error
}

// daoAsk runs op while the DAO's tenant is current.
func daoAsk[T any](ctx context.Context, tenant *daoTenant, op func() (T, error)) (T, error) {
	if err := tenant.current(ctx); err != nil {
		var none T
		return none, err
	}
	return op()
}

// RegisterEntityIndexes implements kvstore.KVStore.
func (s *daoStore) RegisterEntityIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	return s.register(entityType, indexes)
}

// Put implements kvstore.KVStore.
func (s *daoStore) Put(ctx context.Context, key string, value []byte) error {
	if err := s.tenant.current(ctx); err != nil {
		return err
	}
	return s.records.Put(ctx, key, value)
}

// Get implements kvstore.KVStore.
func (s *daoStore) Get(ctx context.Context, key string) ([]byte, error) {
	return daoAsk(ctx, s.tenant, func() ([]byte, error) { return s.records.Get(ctx, key) })
}

// Delete implements kvstore.KVStore.
func (s *daoStore) Delete(ctx context.Context, key string) error {
	if err := s.tenant.current(ctx); err != nil {
		return err
	}
	return s.records.Delete(ctx, key)
}

// Scan implements kvstore.KVStore.
func (s *daoStore) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	if err := s.tenant.current(ctx); err != nil {
		return err
	}
	return s.records.Scan(ctx, prefix, fn)
}

// List implements kvstore.KVStore.
func (s *daoStore) List(ctx context.Context, prefix string) ([]string, error) {
	return daoAsk(ctx, s.tenant, func() ([]string, error) { return s.records.List(ctx, prefix) })
}

// Exists implements kvstore.KVStore.
func (s *daoStore) Exists(ctx context.Context, key string) (bool, error) {
	return daoAsk(ctx, s.tenant, func() (bool, error) { return s.records.Exists(ctx, key) })
}

// QueryIndex implements kvstore.KVStore.
func (s *daoStore) QueryIndex(ctx context.Context, indexName string, value []byte) ([][]byte, error) {
	return daoAsk(ctx, s.tenant, func() ([][]byte, error) { return s.records.QueryIndex(ctx, indexName, value) })
}

// ScanIndex implements kvstore.KVStore.
func (s *daoStore) ScanIndex(ctx context.Context, indexName string, start, end []byte) (map[string][][]byte, error) {
	return daoAsk(ctx, s.tenant, func() (map[string][][]byte, error) {
		return s.records.ScanIndex(ctx, indexName, start, end)
	})
}

// QueryCompoundIndex implements kvstore.KVStore.
func (s *daoStore) QueryCompoundIndex(ctx context.Context, indexName string, values [][]byte) ([][]byte, error) {
	return daoAsk(ctx, s.tenant, func() ([][]byte, error) {
		return s.records.QueryCompoundIndex(ctx, indexName, values)
	})
}

// ScanCompoundIndex implements kvstore.KVStore.
func (s *daoStore) ScanCompoundIndex(ctx context.Context, indexName string, prefixValues [][]byte, rangeStart, rangeEnd []byte) (map[string][][]byte, error) {
	return daoAsk(ctx, s.tenant, func() (map[string][][]byte, error) {
		return s.records.ScanCompoundIndex(ctx, indexName, prefixValues, rangeStart, rangeEnd)
	})
}

// newDAOStore returns records as a DAO opened for tenant uses it, with the
// optional capabilities a DAO looks for: it offers exactly those records has.
func newDAOStore(records kvstore.KVStore, tenant *daoTenant, register func(string, []kvstore.EntityIndex) error) kvstore.KVStore {
	base := &daoStore{records: records, tenant: tenant, register: register}
	atomicStore, isAtomic := records.(kvstore.AtomicKVStore)
	batchStore, isBatch := records.(kvstore.MultiGuardedBatchKVStore)
	atomicOps, batchOps := daoAtomicOps{atomicStore, tenant}, daoBatchOps{batchStore, tenant}
	switch {
	case isAtomic && isBatch:
		return &struct {
			*daoStore
			daoAtomicOps
			daoBatchOps
		}{base, atomicOps, batchOps}
	case isAtomic:
		return &struct {
			*daoStore
			daoAtomicOps
		}{base, atomicOps}
	case isBatch:
		return &struct {
			*daoStore
			daoBatchOps
		}{base, batchOps}
	default:
		return base
	}
}

// daoAtomicOps is what kvstore.AtomicKVStore adds to a daoStore.
type daoAtomicOps struct {
	atomicStore kvstore.AtomicKVStore
	owner       *daoTenant
}

func (o daoAtomicOps) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return daoAsk(ctx, o.owner, func() (bool, error) { return o.atomicStore.PutIfAbsent(ctx, key, value) })
}

func (o daoAtomicOps) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return daoAsk(ctx, o.owner, func() (bool, error) { return o.atomicStore.CompareAndDelete(ctx, key, expected) })
}

func (o daoAtomicOps) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return daoAsk(ctx, o.owner, func() (bool, error) { return o.atomicStore.CompareAndSwap(ctx, key, expected, next) })
}

// daoBatchOps is what kvstore.MultiGuardedBatchKVStore adds to a daoStore.
type daoBatchOps struct {
	batchStore kvstore.MultiGuardedBatchKVStore
	owner      *daoTenant
}

func (o daoBatchOps) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return daoAsk(ctx, o.owner, func() (bool, error) {
		return o.batchStore.PutAllIfUnchanged(ctx, guardKey, guardValue, writes)
	})
}

func (o daoBatchOps) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return daoAsk(ctx, o.owner, func() (bool, error) { return o.batchStore.PutAllIfAllUnchanged(ctx, guards, writes) })
}

// HasGuardedBatch implements kvstore.GuardedBatchReporter.
func (o daoBatchOps) HasGuardedBatch() bool { return kvstore.HasGuardedBatch(o.batchStore) }
