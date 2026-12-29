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
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// openerItem has two single-field indexes and a compound one, so one open
// makes two registrations.
type openerItem struct {
	ID    uint64 `json:"id"`
	Title string `json:"title" index:"true"`
	State string `json:"state" index:"true"`
}

func (i *openerItem) EntityID() uint64      { return i.ID }
func (i *openerItem) SetEntityID(id uint64) { i.ID = id }
func (i *openerItem) CompoundIndexes() []index.CompoundIndexDef {
	return []index.CompoundIndexDef{{Fields: []string{"Title", "State"}}}
}

func newOpenerItem() *openerItem { return &openerItem{} }

const registrationsPerOpen = 2

// Two shapes of one entity type: Rank is text in one, a number in the other.
type rankText struct {
	ID   uint64 `json:"id"`
	Rank string `json:"rank" index:"true"`
}

func (r *rankText) EntityID() uint64      { return r.ID }
func (r *rankText) SetEntityID(id uint64) { r.ID = id }

type rankNumber struct {
	ID   uint64 `json:"id"`
	Rank int    `json:"rank" index:"true"`
}

func (r *rankNumber) EntityID() uint64      { return r.ID }
func (r *rankNumber) SetEntityID(id uint64) { r.ID = id }

var errNoSuchIndex = errors.New("index not found")

// registeringStore keeps the index definitions registered with it, the last
// one of a name replacing the one before, and counts the registrations, as
// each is a proposal on a replicated store.
type registeringStore struct {
	*kvstore.MemoryKVStore
	mu      sync.Mutex
	count   int
	err     error
	readErr error
	indexes map[string]kvstore.EntityIndex
	// refuse, when set, is what the next operation reports of a registration
	// that was accepted and then refused, as an admitted home does.
	refuse, pending error
	// entered and release, when set, hold each registration in the store.
	entered, release chan struct{}
	// beforeEpochRead and beforeEpochWrite, when set, run once, before the
	// store reads or writes an opener's epoch.
	beforeEpochRead, beforeEpochWrite func()
}

// runOnce runs *hook when key is an epoch's, and clears it first.
func (s *registeringStore) runOnce(hook *func(), key string) {
	if !strings.Contains(key, daoEpochPrefix) {
		return
	}
	s.mu.Lock()
	run := *hook
	*hook = nil
	s.mu.Unlock()
	if run != nil {
		run()
	}
}

func (s *registeringStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	s.runOnce(&s.beforeEpochWrite, key)
	return s.MemoryKVStore.PutIfAbsent(ctx, key, value)
}

func newRegisteringStore() *registeringStore {
	return &registeringStore{MemoryKVStore: kvstore.NewMemoryKVStore(), indexes: map[string]kvstore.EntityIndex{}}
}

func (s *registeringStore) RegisterEntityIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	if s.entered != nil {
		s.entered <- struct{}{}
		<-s.release
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.count++
	if s.err != nil {
		return s.err
	}
	if s.refuse != nil {
		s.pending = s.refuse
		return nil
	}
	for _, ei := range indexes {
		s.indexes[ei.ResolvedName(entityType)] = ei
	}
	return nil
}

func (s *registeringStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.runOnce(&s.beforeEpochRead, key)
	s.mu.Lock()
	err := s.readErr
	if err == nil {
		err, s.pending = s.pending, nil
	}
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.MemoryKVStore.Get(ctx, key)
}

func (s *registeringStore) ScanIndex(_ context.Context, name string, _, _ []byte) (map[string][][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.pending; err != nil {
		s.pending = nil
		return nil, err
	}
	if _, ok := s.indexes[name]; !ok {
		return nil, errNoSuchIndex
	}
	return nil, nil
}

func (s *registeringStore) ScanCompoundIndex(ctx context.Context, name string, _ [][]byte, start, end []byte) (map[string][][]byte, error) {
	return s.ScanIndex(ctx, name, start, end)
}

func (s *registeringStore) registrations() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

func (s *registeringStore) failWith(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// index returns the definition of the one index whose name ends in suffix.
func (s *registeringStore) index(t *testing.T, suffix string) (string, kvstore.EntityIndex) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, ei := range s.indexes {
		if strings.HasSuffix(name, suffix) {
			return name, ei
		}
	}
	t.Fatalf("no index %q in %v", suffix, s.indexes)
	return "", kvstore.EntityIndex{}
}

// reclaim removes everything under prefix, as a tenant's removal does.
func (s *registeringStore) reclaim(t *testing.T, prefix string) {
	t.Helper()
	keys, err := s.List(context.Background(), prefix)
	require.NoError(t, err)
	for _, key := range keys {
		require.NoError(t, s.Delete(context.Background(), key))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for name := range s.indexes {
		if strings.HasPrefix(name, prefix) {
			delete(s.indexes, name)
		}
	}
}

// foreignResolver is a StoreResolver from outside this package.
type foreignResolver struct{ store kvstore.KVStore }

func (r *foreignResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return r.store, nil
}

// wrappingResolver is what a logging or metrics layer puts around a resolver.
// It cannot be a map key.
type wrappingResolver struct {
	StoreResolver
	_ []int
}

// uncomparableStore cannot be compared with the store of the next open.
type uncomparableStore struct {
	kvstore.AtomicKVStore
	_ []int
}

// batchStore takes guarded batches and applies none.
type batchStore struct{ kvstore.KVStore }

func (*batchStore) PutAllIfUnchanged(context.Context, string, []byte, []kvstore.KV) (bool, error) {
	return false, nil
}

func (*batchStore) PutAllIfAllUnchanged(context.Context, []kvstore.Guard, []kvstore.KV) (bool, error) {
	return false, nil
}

// storeWrappingResolver wraps the store of each resolution anew.
type storeWrappingResolver struct{ StoreResolver }

func (r *storeWrappingResolver) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	store, err := r.StoreResolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return uncomparableStore{AtomicKVStore: store.(kvstore.AtomicKVStore)}, nil
}

// plainStore offers no optional capability.
type plainStore struct{ kvstore.KVStore }

// newOpenerFixture is a resolver over a counting shared store, with prefix
// tenants acme and globex.
func newOpenerFixture(t *testing.T) (*registeringStore, *TenantService, StoreResolver) {
	t.Helper()
	svc, reg := newTestService(t)
	WithTenantUndoGate(undoActive)(svc)
	WithNodeID("node-a")(svc)
	WithUndoCleanupRoster(rosterOf("node-a"))(svc)
	svc.SetTenantDataProbe(&fakeDataProbe{})
	shared := newRegisteringStore()
	for _, id := range []string{"acme", "globex"} {
		_, err := svc.CreateTenant(context.Background(), id, id, IsolationPrefix, testFirstAdmin())
		require.NoError(t, err)
	}
	return shared, svc, newLocalHomedResolver(t, shared, reg, svc)
}

// newKVOpenerFixture is newOpenerFixture over the tenant service of a node
// without a seal, with the prefix tenant acme.
func newKVOpenerFixture(t *testing.T) (*registeringStore, TenantServicer, StoreResolver) {
	t.Helper()
	svc := undoneKVService(t, kvstore.NewMemoryKVStore(), "node-a", rosterOf("node-a"))
	_, err := svc.CreateTenant(context.Background(), "acme", "Acme", IsolationPrefix, testFirstAdmin())
	require.NoError(t, err)
	shared := newRegisteringStore()
	resolver, err := NewStoreResolver(shared, nil, svc)
	require.NoError(t, err)
	return shared, svc, resolver
}

func openItems(t *testing.T, resolver StoreResolver, tenantID string, opts ...dao.Option) dao.GenericDAO[*openerItem] {
	t.Helper()
	d, err := OpenDAO(context.Background(), resolver, tenantID, "item", newOpenerItem, opts...)
	require.NoError(t, err)
	return d
}

func TestOpenDAO_SecondOpenRegistersNothing(t *testing.T) {
	shared, svc, resolver := newOpenerFixture(t)
	ctx := context.Background()

	openItems(t, resolver, "acme")
	require.Equal(t, registrationsPerOpen, shared.registrations())
	// dao.New collects the tagged fields from a map: repeat, so a record that
	// depended on their order would show.
	for range 20 {
		openItems(t, resolver, "acme")
	}
	assert.Equal(t, registrationsPerOpen, shared.registrations(), "a second open proposed a registration")

	_, err := svc.UpdateTenant(ctx, "acme", TenantPatch{Name: "Acme Corp", IsolationType: IsolationPrefix})
	require.NoError(t, err)
	openItems(t, resolver, "acme")
	assert.Equal(t, registrationsPerOpen, shared.registrations(), "a rename forgot the registration")

	// Another tenant, another entity type and other index names of the same
	// type each have their own registration, and none displaces another's.
	openItems(t, resolver, "globex")
	assert.Equal(t, 2*registrationsPerOpen, shared.registrations(), "another tenant's registration was taken for this one's")
	_, err = OpenDAO(ctx, resolver, "acme", "other", newOpenerItem)
	require.NoError(t, err)
	assert.Equal(t, 3*registrationsPerOpen, shared.registrations())
	openItems(t, resolver, "acme", dao.WithDatabase("db"))
	assert.Equal(t, 4*registrationsPerOpen, shared.registrations(), "the database's index names were never registered")
	openItems(t, resolver, "acme")
	openItems(t, resolver, "acme", dao.WithDatabase("db"))
	assert.Equal(t, 4*registrationsPerOpen, shared.registrations())
}

// What was registered is known by the tenant's store, not by the resolver or
// the store value an open happened to come through.
func TestOpenDAO_AnyResolverOverTheStoreRegistersNothingMore(t *testing.T) {
	shared, svc, resolver := newOpenerFixture(t)
	second, err := NewStoreResolver(shared, nil, svc)
	require.NoError(t, err)

	openItems(t, resolver, "acme")
	for name, r := range map[string]StoreResolver{
		"second resolver":      second,
		"wrapping resolver":    wrappingResolver{StoreResolver: resolver},
		"store not comparable": &storeWrappingResolver{resolver},
	} {
		openItems(t, r, "acme")
		assert.Equal(t, registrationsPerOpen, shared.registrations(), name)
	}
}

// Two processes opening on a store that cannot compare could each draw an
// epoch, so such a store is refused before anything is written, whether or not
// an epoch is there already.
func TestOpenDAO_StoreWithoutCompareIsRefused(t *testing.T) {
	ctx := context.Background()
	inner := newRegisteringStore()
	plain := &foreignResolver{store: plainStore{inner}}
	refused := func(why string) {
		t.Helper()
		before, err := inner.List(ctx, "")
		require.NoError(t, err)
		registered := inner.registrations()
		d, err := OpenDAO(ctx, plain, "acme", "item", newOpenerItem)
		require.ErrorIs(t, err, kvstore.ErrAtomicWriteUnsupported, why)
		assert.NotErrorIs(t, err, ErrTenantSealed, why)
		assert.Nil(t, d, why)
		after, err := inner.List(ctx, "")
		require.NoError(t, err)
		assert.ElementsMatch(t, before, after, why)
		assert.Equal(t, registered, inner.registrations(), why)
	}
	refused("empty store")

	d := openItems(t, &foreignResolver{store: inner}, "acme")
	require.NoError(t, d.Save(ctx, &openerItem{ID: 1}))
	refused("store opened before")
	holds, err := DAOsHoldRecords(ctx, plain, "acme")
	require.NoError(t, err)
	assert.True(t, holds, "a question that only reads needs no compare")
}

func TestOpenDAO_KeepsTheStoresCapabilities(t *testing.T) {
	full, err := kvstore.NewNamespacedKVStore(newRegisteringStore(), "x/")
	require.NoError(t, err)
	wrapped := newDAOStore(full, nil, nil)
	_, fullAtomic := full.(kvstore.AtomicKVStore)
	_, wrappedAtomic := wrapped.(kvstore.AtomicKVStore)
	assert.Equal(t, fullAtomic, wrappedAtomic)
	_, fullBatch := full.(kvstore.MultiGuardedBatchKVStore)
	_, wrappedBatch := wrapped.(kvstore.MultiGuardedBatchKVStore)
	assert.Equal(t, fullBatch, wrappedBatch)
	assert.Equal(t, kvstore.HasGuardedBatch(full), kvstore.HasGuardedBatch(wrapped))

	plain := newDAOStore(plainStore{full}, nil, nil)
	_, ok := plain.(kvstore.AtomicKVStore)
	assert.False(t, ok, "a store that cannot compare was offered as one that can")
	_, ok = plain.(kvstore.MultiGuardedBatchKVStore)
	assert.False(t, ok)
}

func TestOpenDAO_EmptyTenantIsTheSystemTenant(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	openItems(t, resolver, "")
	openItems(t, resolver, tenantid.System)
	assert.Equal(t, registrationsPerOpen, shared.registrations())
}

func TestOpenDAO_ConfinesEachTenantAndHonoursOptions(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	ctx := context.Background()

	gen := dao.NewFieldHashGenerator("Title")
	acme := openItems(t, resolver, "acme", dao.WithIDGenerator(gen))
	item := &openerItem{Title: "one", State: "ready"}
	require.NoError(t, acme.Save(ctx, item))
	assert.Equal(t, gen.NextID(item), item.ID, "the ID generator option was dropped")

	got, err := openItems(t, resolver, "acme").Get(ctx, item.ID)
	require.NoError(t, err)
	assert.Equal(t, "one", got.Title)
	n, err := openItems(t, resolver, "globex").Count(ctx)
	require.NoError(t, err)
	assert.Zero(t, n, "globex's DAO sees acme's record")

	// A database named like the entity type owns "acme/item/".
	shared.reclaim(t, ComposeNamespace("acme", "item"))
	_, err = openItems(t, resolver, "acme").Get(ctx, item.ID)
	require.NoError(t, err, "dropping a database deleted a DAO's record")
}

func TestOpenDAO_IsolationChangeRegistersInTheNewStore(t *testing.T) {
	f := newHomeFixture(t)
	ctx := context.Background()
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	homes := []*registeringStore{newRegisteringStore(), newRegisteringStore()}
	for _, home := range homes {
		r := &foreignResolver{store: home}
		openItems(t, r, "vault")
		openItems(t, r, "vault")
		assert.Equal(t, registrationsPerOpen, home.registrations(), "a new store was taken for the registered one")
	}
	_, err := OpenDAO(ctx, f.resolver, "vault", "item", newOpenerItem)
	require.ErrorIs(t, err, ErrTenantSealed, "no home is attached")
}

func TestOpenDAO_DeletedTenantIsRefused(t *testing.T) {
	shared, svc, resolver := newOpenerFixture(t)
	ctx := context.Background()
	openItems(t, resolver, "acme")
	require.NoError(t, svc.DeleteTenant(ctx, "acme"))

	before := shared.registrations()
	_, err := OpenDAO(ctx, resolver, "acme", "item", newOpenerItem)
	var deleted *TenantDeletedError
	require.ErrorAs(t, err, &deleted)
	assert.Equal(t, before, shared.registrations())
	assert.Empty(t, daoTurns.turns, "something is remembered after the opens ended")
}

// An undone id is created again with no reclaimer attached, so the earlier
// tenant's keys are all still in the store. The two tenants have no record in
// common, and a DAO the earlier one's caller kept answers nothing.
func TestOpenDAO_ReusedIDIsAnotherKeyspace(t *testing.T) {
	for name, build := range map[string]func(*testing.T) (*registeringStore, TenantServicer, StoreResolver){
		"tenant service": func(t *testing.T) (*registeringStore, TenantServicer, StoreResolver) {
			return newOpenerFixture(t)
		},
		"key-value tenant service": newKVOpenerFixture,
	} {
		t.Run(name, func(t *testing.T) {
			shared, svc, resolver := build(t)
			ctx := context.Background()
			old := openItems(t, resolver, "acme")
			require.NoError(t, old.Save(ctx, &openerItem{ID: 7, Title: "old", State: "ready"}))
			before := shared.registrations()

			require.NoError(t, svc.(CreateUndoer).UndoCreateTenant(ctx, "acme"))
			_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
			require.NoError(t, err)
			successor := openItems(t, resolver, "acme")
			assert.Equal(t, before+registrationsPerOpen, shared.registrations(), "the new tenant inherited the undone one's registration")
			n, err := successor.Count(ctx)
			require.NoError(t, err)
			assert.Zero(t, n, "the new tenant's DAO holds the undone one's records")
			holds, err := DAOsHoldRecords(ctx, resolver, "acme")
			require.NoError(t, err)
			assert.False(t, holds, "the undone tenant's records were taken for the new one's")

			require.NoError(t, successor.Save(ctx, &openerItem{ID: 7, Title: "new", State: "ready"}))
			_, err = old.Get(ctx, 7)
			require.ErrorIs(t, err, ErrTenantNotFound)
			_, err = old.Count(ctx)
			require.ErrorIs(t, err, ErrTenantNotFound)
			_, err = old.Find(ctx).Where("State = ?", "ready").Execute()
			require.ErrorIs(t, err, ErrTenantNotFound)
			require.ErrorIs(t, old.Save(ctx, &openerItem{ID: 7, Title: "stale"}), ErrTenantNotFound)
			require.ErrorIs(t, old.Delete(ctx, &openerItem{ID: 7}), ErrTenantNotFound)
			got, err := successor.Get(ctx, 7)
			require.NoError(t, err)
			assert.Equal(t, "new", got.Title, "the old DAO reached the successor's record")
		})
	}
}

// Records written under an id no tenant record names are not those of a
// tenant created under it later.
func TestOpenDAO_UnregisteredIDIsNoTenantsKeyspace(t *testing.T) {
	_, svc, resolver := newOpenerFixture(t)
	ctx := context.Background()
	before := openItems(t, resolver, "initech")
	require.NoError(t, before.Save(ctx, &openerItem{ID: 1}))
	n, err := openItems(t, resolver, "initech").Count(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, n)

	_, err = svc.CreateTenant(ctx, "initech", "Initech", IsolationPrefix, testFirstAdmin())
	require.NoError(t, err)
	n, err = openItems(t, resolver, "initech").Count(ctx)
	require.NoError(t, err)
	assert.Zero(t, n)
	require.ErrorIs(t, before.Save(ctx, &openerItem{ID: 2}), ErrTenantNotFound)
}

// Every operation a DAO's store has is refused once the id is another
// tenant's, so none reaches the store by a way that does not ask.
func TestOpenDAO_NoOperationOutlivesTheTenant(t *testing.T) {
	shared, svc, resolver := newOpenerFixture(t)
	ctx := context.Background()
	acme, opened, err := resolveTenant(ctx, resolver, "acme")
	require.NoError(t, err)
	store := newDAOStore(acme, &daoTenant{resolver: resolver, tenantID: "acme", opened: opened}, nil)
	atomicStore := store.(kvstore.AtomicKVStore)
	batches := newDAOStore(&batchStore{KVStore: acme}, &daoTenant{resolver: resolver, tenantID: "acme", opened: opened}, nil).(kvstore.MultiGuardedBatchKVStore)
	k, v := "item/1", []byte("{}")
	writes := []kvstore.KV{{Key: k, Value: v}}
	ops := map[string]func() error{
		"Put":                  func() error { return store.Put(ctx, k, v) },
		"Get":                  func() error { _, err := store.Get(ctx, k); return err },
		"Delete":               func() error { return store.Delete(ctx, k) },
		"Scan":                 func() error { return store.Scan(ctx, "", func(string, []byte) error { return nil }) },
		"List":                 func() error { _, err := store.List(ctx, ""); return err },
		"Exists":               func() error { _, err := store.Exists(ctx, k); return err },
		"QueryIndex":           func() error { _, err := store.QueryIndex(ctx, "i", v); return err },
		"ScanIndex":            func() error { _, err := store.ScanIndex(ctx, "i", nil, nil); return err },
		"QueryCompoundIndex":   func() error { _, err := store.QueryCompoundIndex(ctx, "i", nil); return err },
		"ScanCompoundIndex":    func() error { _, err := store.ScanCompoundIndex(ctx, "i", nil, nil, nil); return err },
		"PutIfAbsent":          func() error { _, err := atomicStore.PutIfAbsent(ctx, k, v); return err },
		"CompareAndDelete":     func() error { _, err := atomicStore.CompareAndDelete(ctx, k, v); return err },
		"CompareAndSwap":       func() error { _, err := atomicStore.CompareAndSwap(ctx, k, v, v); return err },
		"PutAllIfUnchanged":    func() error { _, err := batches.PutAllIfUnchanged(ctx, k, v, writes); return err },
		"PutAllIfAllUnchanged": func() error { _, err := batches.PutAllIfAllUnchanged(ctx, nil, writes); return err },
	}
	for name, op := range ops {
		assert.NotErrorIs(t, op(), ErrTenantNotFound, "%s before the removal", name)
	}

	require.NoError(t, svc.UndoCreateTenant(ctx, "acme"))
	_, err = svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
	require.NoError(t, err)
	before, err := shared.List(ctx, "")
	require.NoError(t, err)
	for name, op := range ops {
		assert.ErrorIs(t, op(), ErrTenantNotFound, name)
	}
	after, err := shared.List(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, before, after)
}

// A DAO stays on the store it was opened on, so it is refused once the
// tenant's records belong in another.
func TestOpenDAO_IsRefusedAfterAnIsolationChange(t *testing.T) {
	f := newHomeFixture(t)
	ctx := context.Background()
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	f.router.SetHomeStoreSource(newFakeHomeSource())
	d := openItems(t, f.resolver, "vault")
	f.svc.SetTenantDataProbe(&fakeDataProbe{})
	_, err := f.svc.UpdateTenant(ctx, "vault", TenantPatch{IsolationType: IsolationPrefix})
	require.NoError(t, err)

	require.ErrorIs(t, d.Save(ctx, &openerItem{ID: 1}), ErrConcurrentUpdate)
	_, err = d.Count(ctx)
	require.ErrorIs(t, err, ErrConcurrentUpdate)
}

// An undone create that overtakes an open leaves the open nothing: neither the
// epoch it wrote after the reclaim nor the one the successor drew is used by a
// DAO of the earlier tenant.
func TestOpenDAO_OpenOvertakenByAnUndoneCreateIsRefused(t *testing.T) {
	ctx := context.Background()
	var deleted *TenantDeletedError
	undo := func(t *testing.T, shared *registeringStore, svc *TenantService) {
		t.Helper()
		require.NoError(t, svc.UndoCreateTenant(ctx, "acme"))
		shared.reclaim(t, IdentityNamespace("acme"))
	}
	create := func(t *testing.T, svc *TenantService) {
		t.Helper()
		_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
		require.NoError(t, err)
	}
	// overtaken opens for the earlier tenant and checks the refusal, wrapped
	// resolvers included.
	overtaken := func(t *testing.T, resolver StoreResolver) error {
		t.Helper()
		d, err := OpenDAO(ctx, wrappingResolver{StoreResolver: resolver}, "acme", "item", newOpenerItem)
		require.Error(t, err, "the earlier tenant's open got a DAO on the successor's keyspace")
		assert.Nil(t, d)
		return err
	}

	t.Run("undone before the epoch is written", func(t *testing.T) {
		shared, svc, resolver := newOpenerFixture(t)
		shared.beforeEpochWrite = func() { undo(t, shared, svc) }
		require.ErrorAs(t, overtaken(t, resolver), &deleted)
		create(t, svc)
		require.NoError(t, openItems(t, resolver, "acme").Save(ctx, &openerItem{ID: 7}))
	})
	t.Run("created again before the epoch is written", func(t *testing.T) {
		shared, svc, resolver := newOpenerFixture(t)
		shared.beforeEpochWrite = func() { undo(t, shared, svc); create(t, svc) }
		require.ErrorIs(t, overtaken(t, resolver), ErrTenantNotFound)
		require.NoError(t, openItems(t, resolver, "acme").Save(ctx, &openerItem{ID: 7}))
	})
	t.Run("the successor's epoch is read", func(t *testing.T) {
		shared, svc, resolver := newOpenerFixture(t)
		var successor dao.GenericDAO[*openerItem]
		shared.beforeEpochRead = func() {
			undo(t, shared, svc)
			create(t, svc)
			successor = openItems(t, resolver, "acme")
		}
		require.ErrorIs(t, overtaken(t, resolver), ErrTenantNotFound)
		require.NoError(t, successor.Save(ctx, &openerItem{ID: 7}))
		_, err := openItems(t, resolver, "acme").Get(ctx, 7)
		require.NoError(t, err, "the refused open took the successor's epoch away")
	})
}

func TestOpenDAO_SealedOrUnreachableTenantIsRefused(t *testing.T) {
	f := newHomeFixture(t)
	ctx := context.Background()
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	src := newFakeHomeSource()
	f.router.SetHomeStoreSource(src)

	d := openItems(t, f.resolver, "vault")
	require.NoError(t, d.Save(ctx, &openerItem{Title: "one"}))

	refused := func(why string) {
		t.Helper()
		got, err := OpenDAO(ctx, f.resolver, "vault", "item", newOpenerItem)
		require.ErrorIs(t, err, ErrTenantSealed, why)
		assert.Nil(t, got, why)
		assert.ErrorContains(t, err, `"vault"`, why)
	}
	noLeader := errors.New("home group has no leader")
	src.storeErr = noLeader
	refused("no home store")
	src.storeErr = nil
	openItems(t, f.resolver, "vault")

	// The handle is still handed out; the home behind it answers nothing.
	src.stores["vault"].err = noLeader
	refused("home lost after a successful open")
	src.stores["vault"].err = nil
	openItems(t, f.resolver, "vault")

	tb, err := f.reg.GetTenant("vault")
	require.NoError(t, err)
	require.NoError(t, tb.Seal())
	refused("sealed barrier")
	assert.Empty(t, f.shared.data, "a sealed tenant's DAO reached the shared store")
}

// A failing shared store is no sealed tenant.
func TestOpenDAO_SharedStoreFailureIsNotASeal(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	noLeader := errors.New("no leader")
	shared.readErr = noLeader
	_, err := OpenDAO(context.Background(), resolver, "acme", "item", newOpenerItem)
	require.ErrorIs(t, err, noLeader)
	assert.NotErrorIs(t, err, ErrTenantSealed)
}

func TestOpenDAO_FailedRegistrationIsNotRemembered(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	noLeader := errors.New("no leader")
	shared.failWith(noLeader)
	_, err := OpenDAO(context.Background(), resolver, "acme", "item", newOpenerItem)
	require.ErrorIs(t, err, noLeader)

	shared.failWith(nil)
	before := shared.registrations()
	openItems(t, resolver, "acme")
	assert.Equal(t, before+registrationsPerOpen, shared.registrations())
}

// An admitted home accepts a declaration and may refuse it at its next
// operation. The refusal is reported once, to whoever made that operation.
func TestOpenDAO_DeclarationRefusedLaterIsNotRemembered(t *testing.T) {
	ctx := context.Background()
	limit := errors.New("index limit reached")
	for name, refuse := range map[string]error{
		"reported to the open":       &HomeIndexRefusedError{EntityType: "item", Err: limit},
		"reported to another caller": nil,
	} {
		t.Run(name, func(t *testing.T) {
			home := newRegisteringStore()
			r := &foreignResolver{store: home}
			if refuse == nil {
				// Accepted, dropped, and the refusal already taken.
				home.refuse = kvstore.ErrIndexUnsupported
				r.store = &refusalTaken{home}
			} else {
				home.refuse = refuse
			}
			_, err := OpenDAO(ctx, r, "vault", "item", newOpenerItem)
			require.Error(t, err, "an open succeeded without its indexes")
			if refuse != nil {
				require.ErrorIs(t, err, limit)
			}
			assert.NotErrorIs(t, err, ErrTenantSealed)

			home.refuse = nil
			before := home.registrations()
			openItems(t, r, "vault")
			assert.Equal(t, before+registrationsPerOpen, home.registrations(), "the refused declaration was remembered")
		})
	}
}

// refusalTaken is a home on which another caller's operation always comes
// between a registration and the next operation.
type refusalTaken struct{ *registeringStore }

func (s *refusalTaken) RegisterEntityIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	err := s.registeringStore.RegisterEntityIndexes(entityType, indexes)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = nil
	return err
}

// A refusal of somebody else's declaration does not fail an open, and still
// reaches the caller who declared it, with that caller's next operation. The
// refusals of the open's own declarations are the open's alone.
func TestOpenDAO_AnotherCallersRefusalIsLeftForThem(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	homes := newTestLocalHomes(t, f.reg, WithHomeAdmission(&countingAdmission{}))
	f.router.SetHomeStoreSource(homes)
	home, err := homes.HomeStore(ctx, "vault")
	require.NoError(t, err)

	// The memory home keeps no compound index, and says so with its next
	// operation. openerItem declares one too.
	declare := func() {
		t.Helper()
		require.NoError(t, home.RegisterEntityIndexes("other", []kvstore.EntityIndex{{IndexName: "other.A_B", FieldNames: []string{"A", "B"}}}))
	}
	reported := func(why string) {
		t.Helper()
		_, err := home.Get(ctx, "any")
		var refused *HomeIndexRefusedError
		require.ErrorAs(t, err, &refused, why)
		assert.Equal(t, "other", refused.EntityType, why)
		assert.NotContains(t, err.Error(), "item", why)
		_, err = home.Get(ctx, "any")
		require.NoError(t, err, "a refusal was reported twice: %s", why)
	}
	declare()
	openItems(t, f.resolver, "vault")
	reported("first open")
	declare()
	openItems(t, f.resolver, "vault")
	reported("later open")
	declare()
	_, err = DAOsHoldRecords(ctx, f.resolver, "vault")
	require.NoError(t, err)
	reported("data probe")
}

func TestOpenDAO_ChangedDefinitionIsRefused(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	ctx := context.Background()
	openText := func(opts ...dao.Option) error {
		_, err := OpenDAO(ctx, resolver, "acme", "rank", func() *rankText { return &rankText{} }, opts...)
		return err
	}
	openNumber := func(opts ...dao.Option) error {
		_, err := OpenDAO(ctx, resolver, "acme", "rank", func() *rankNumber { return &rankNumber{} }, opts...)
		return err
	}
	require.NoError(t, openText())
	require.ErrorContains(t, openNumber(), "rank.Rank")
	_, ei := shared.index(t, "rank.Rank")
	assert.False(t, ei.Numeric, "the refused definition replaced the index")
	assert.Equal(t, 1, shared.registrations(), "a refused definition was proposed")
	require.NoError(t, openText())

	// Another database name is another index.
	require.NoError(t, openNumber(dao.WithDatabase("db")))
	require.Error(t, openText(dao.WithDatabase("db")))
	assert.Equal(t, 2, shared.registrations())

	// A definition whose registration failed may have reached the store, so it
	// stays the only one, and is registered again.
	noLeader := errors.New("no leader")
	shared.failWith(noLeader)
	require.ErrorIs(t, openText(dao.WithDatabase("other")), noLeader)
	shared.failWith(nil)
	before := shared.registrations()
	require.Error(t, openNumber(dao.WithDatabase("other")))
	assert.Equal(t, before, shared.registrations())
	require.NoError(t, openText(dao.WithDatabase("other")))
	assert.Equal(t, before+1, shared.registrations())
}

// Two processes open the entity type with different definitions. They share
// the store and nothing else, so neither waits for the other's turn. Whatever
// the order, the store ends with the index the record names, and an open with
// the other definition is refused.
func TestOpenDAO_ProcessesWithOtherDefinitionsAgree(t *testing.T) {
	ctx := context.Background()
	store := newRegisteringStore()
	store.entered, store.release = make(chan struct{}, 2), make(chan struct{})
	r := &foreignResolver{store: store}
	// The turns are kept by tenant id: two ids over one store are two processes.
	openText := func() error {
		_, err := OpenDAO(ctx, r, "process-a", "rank", func() *rankText { return &rankText{} })
		return err
	}
	openNumber := func() error {
		_, err := OpenDAO(ctx, r, "process-b", "rank", func() *rankNumber { return &rankNumber{} })
		return err
	}
	text, number := make(chan error, 1), make(chan error, 1)
	go func() { text <- openText() }()
	<-store.entered // the text index is on its way to the store
	go func() { number <- openNumber() }()
	select {
	case <-store.entered: // both are
	case err := <-number:
		require.Error(t, err)
		number <- err
	}
	close(store.release)
	require.NoError(t, <-text)
	require.Error(t, <-number, "both processes got the index they asked for")

	_, ei := store.index(t, "rank.Rank")
	assert.False(t, ei.Numeric, "the store has the refused definition's index")
	require.NoError(t, openText())
	require.Error(t, openNumber())
}

// overtakenStore lets another process write first: before runs once, ahead of
// the first PutIfAbsent of a key that contains at. When reclaimed is set, the
// other's value is gone again by the time the lost write is looked into.
type overtakenStore struct {
	*registeringStore
	at        string
	before    func()
	reclaimed bool
}

func (s *overtakenStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if s.at == "" || !strings.Contains(key, s.at) {
		return s.registeringStore.PutIfAbsent(ctx, key, value)
	}
	s.at = ""
	if s.reclaimed {
		return false, nil
	}
	s.before()
	return s.registeringStore.PutIfAbsent(ctx, key, value)
}

// An open that another process overtakes, between its read of a key and its
// write, goes by what the other wrote.
func TestOpenDAO_OvertakenByAnotherProcess(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		at        string
		number    bool // the other process has the other definition
		reclaimed bool
		check     func(t *testing.T, err error)
	}{
		{name: "epoch", at: "~dao/epoch/", check: func(t *testing.T, err error) { require.NoError(t, err) }},
		{name: "same definition", at: ".indexes/", check: func(t *testing.T, err error) { require.NoError(t, err) }},
		{name: "other definition", at: ".indexes/", number: true, check: func(t *testing.T, err error) {
			require.ErrorContains(t, err, "rank.Rank")
		}},
		{name: "epoch reclaimed", at: "~dao/epoch/", reclaimed: true, check: func(t *testing.T, err error) {
			require.ErrorIs(t, err, ErrTenantNotFound)
		}},
		{name: "definition reclaimed", at: ".indexes/", reclaimed: true, check: func(t *testing.T, err error) {
			require.ErrorIs(t, err, ErrTenantNotFound)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRegisteringStore()
			// The turns are kept by tenant id: two ids over one store are two
			// processes.
			other := func() {
				var err error
				if tc.number {
					_, err = OpenDAO(ctx, &foreignResolver{store: store}, "process-b", "rank", func() *rankNumber { return &rankNumber{} })
				} else {
					_, err = OpenDAO(ctx, &foreignResolver{store: store}, "process-b", "rank", func() *rankText { return &rankText{} })
				}
				require.NoError(t, err)
			}
			overtaken := &overtakenStore{registeringStore: store, at: tc.at, before: other, reclaimed: tc.reclaimed}
			_, err := OpenDAO(ctx, &foreignResolver{store: overtaken}, "process-a", "rank", func() *rankText { return &rankText{} })
			tc.check(t, err)
			require.Empty(t, overtaken.at, "the open was never overtaken")
			if tc.reclaimed {
				assert.Zero(t, store.registrations(), "an index was proposed without its definition recorded")
				return
			}
			_, ei := store.index(t, "rank.Rank")
			assert.Equal(t, tc.number, ei.Numeric, "the store has not the recorded definition's index")
		})
	}
}

func TestOpenDAO_DroppedIndexIsRegisteredAgain(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	openItems(t, resolver, "acme")
	name, _ := shared.index(t, "item.State")
	delete(shared.indexes, name)
	before := shared.registrations()
	openItems(t, resolver, "acme")
	assert.Equal(t, before+1, shared.registrations(), "only the single-field kind lost an index")
	shared.index(t, "item.State")
}

func TestOpenDAO_ConcurrentFirstOpensRegisterOnce(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			_, err := OpenDAO(context.Background(), resolver, "acme", "item", newOpenerItem)
			assert.NoError(t, err)
		})
	}
	wg.Wait()
	assert.Equal(t, registrationsPerOpen, shared.registrations())
	assert.Empty(t, daoTurns.turns, "a turn outlived its opens")
}

func TestOpenDAO_WaitForARegistrationEndsWithTheContext(t *testing.T) {
	store := newRegisteringStore()
	store.entered, store.release = make(chan struct{}, registrationsPerOpen), make(chan struct{})
	resolver := &foreignResolver{store: store}
	first := make(chan error, 1)
	go func() {
		_, err := OpenDAO(context.Background(), resolver, "acme", "item", newOpenerItem)
		first <- err
	}()
	<-store.entered

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := daoTurns.take(ctx, "acme")
	assert.ErrorIs(t, err, context.Canceled)
	_, err = OpenDAO(ctx, resolver, "acme", "item", newOpenerItem)
	assert.ErrorIs(t, err, context.Canceled)
	close(store.release)
	require.NoError(t, <-first)
}

// Find scans a store that keeps no index for the records an indexed query
// names.
func TestOpenDAO_FindOnABarrierStoreWithoutIndexes(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	tb, err := f.reg.GetTenant("vault")
	require.NoError(t, err)
	barrier, err := seal.NewTenantBarrierKVStore(tb)
	require.NoError(t, err)
	require.ErrorIs(t, barrier.RegisterEntityIndexes("item", []kvstore.EntityIndex{{FieldName: "State"}}), kvstore.ErrIndexUnsupported)
	resolver := &foreignResolver{store: barrier}

	d := openItems(t, resolver, "vault")
	for _, it := range []*openerItem{{ID: 1, Title: "a", State: "ready"}, {ID: 2, Title: "b", State: "ready"}, {ID: 3, Title: "c", State: "done"}} {
		require.NoError(t, d.Save(ctx, it))
	}
	for range 2 {
		got, err := openItems(t, resolver, "vault").Find(ctx).Where("State = ?", "ready").Execute()
		require.NoError(t, err)
		var titles []string
		for _, it := range got {
			titles = append(titles, it.Title)
		}
		assert.ElementsMatch(t, []string{"a", "b"}, titles)
	}
}

func TestOpenDAO_UnsupportedIndexesAreRecordedOnce(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	shared.failWith(kvstore.ErrIndexUnsupported)
	openItems(t, resolver, "acme")
	before, err := shared.List(context.Background(), "")
	require.NoError(t, err)
	openItems(t, resolver, "acme")
	after, err := shared.List(context.Background(), "")
	require.NoError(t, err)
	assert.ElementsMatch(t, before, after)
	assert.Len(t, after, 4, "only the epoch and the definitions of the three indexes are stored")
}

func TestDAOsHoldRecords(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	ctx := context.Background()
	holds := func(want bool, why string) {
		t.Helper()
		got, err := DAOsHoldRecords(ctx, resolver, "acme")
		require.NoError(t, err)
		assert.Equal(t, want, got, why)
	}
	holds(false, "never opened")
	d := openItems(t, resolver, "acme")
	require.NoError(t, openItems(t, resolver, "globex").Save(ctx, &openerItem{ID: 1}))
	holds(false, "opened, nothing saved")
	require.NoError(t, d.Save(ctx, &openerItem{ID: 1}))
	holds(true, "a record saved")

	noLeader := errors.New("no leader")
	shared.readErr = noLeader
	_, err := DAOsHoldRecords(ctx, resolver, "acme")
	require.ErrorIs(t, err, noLeader)
	_, err = DAOsHoldRecords(ctx, resolver, "bad/id")
	require.Error(t, err)
}

func TestOpenDAO_RefusesBadArguments(t *testing.T) {
	_, _, resolver := newOpenerFixture(t)
	ctx := context.Background()
	var invalid dao.InvalidConfigError

	_, err := OpenDAO(ctx, nil, "acme", "item", newOpenerItem)
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, "resolver", invalid.Field)
	_, err = OpenDAO(ctx, resolver, "acme", "", newOpenerItem)
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, "entityType", invalid.Field)
	_, err = OpenDAO[*openerItem](ctx, resolver, "acme", "item", nil)
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, "newEntity", invalid.Field)
}
