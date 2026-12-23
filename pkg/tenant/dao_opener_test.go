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
	"errors"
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

// registeringStore counts the registrations that reach it, as each is a
// proposal on a replicated store.
type registeringStore struct {
	*memKVStore
	mu    sync.Mutex
	count int
	err   error
	// entered and release, when set, hold each registration in the store.
	entered, release chan struct{}
}

func newRegisteringStore() *registeringStore {
	return &registeringStore{memKVStore: newMemKVStore()}
}

func (s *registeringStore) RegisterEntityIndexes(string, []kvstore.EntityIndex) error {
	if s.entered != nil {
		s.entered <- struct{}{}
		<-s.release
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.count++
	return s.err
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

// foreignResolver is a StoreResolver from outside this package.
type foreignResolver struct {
	store kvstore.KVStore
	err   error
	calls int
}

func (r *foreignResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	r.calls++
	return r.store, r.err
}

// constResolver is a foreign resolver safe for concurrent use.
type constResolver struct{ store kvstore.KVStore }

func (r constResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return r.store, nil
}

// uncomparableResolver cannot be a map key.
type uncomparableResolver struct {
	store kvstore.KVStore
	_     []int
}

func (r uncomparableResolver) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return r.store, nil
}

// uncomparableStore cannot be compared with the store of the next open.
type uncomparableStore struct {
	*registeringStore
	_ []int
}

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
	// dao.New collects the tagged fields from a map: repeat, so a key that
	// depended on their order would show.
	for range 20 {
		openItems(t, resolver, "acme")
	}
	assert.Equal(t, registrationsPerOpen, shared.registrations(), "a second open proposed a registration")

	// An update that leaves the isolation type alone forgets nothing.
	_, err := svc.UpdateTenant(ctx, "acme", TenantPatch{Name: "Acme Corp", IsolationType: IsolationPrefix})
	require.NoError(t, err)
	openItems(t, resolver, "acme")
	assert.Equal(t, registrationsPerOpen, shared.registrations(), "a rename forgot the registration")

	// Another tenant, another entity type and another set of definitions of
	// the same type each have their own registration.
	openItems(t, resolver, "globex")
	assert.Equal(t, 2*registrationsPerOpen, shared.registrations(), "another tenant's registration was taken for this one's")
	_, err = OpenDAO(ctx, resolver, "acme", "other", newOpenerItem)
	require.NoError(t, err)
	assert.Equal(t, 3*registrationsPerOpen, shared.registrations())
	openItems(t, resolver, "acme", dao.WithDatabase("db"))
	assert.Equal(t, 4*registrationsPerOpen, shared.registrations(), "the database's index names were never registered")
	openItems(t, resolver, "acme")
	assert.Equal(t, 4*registrationsPerOpen, shared.registrations())
}

func TestOpenDAO_EmptyTenantIsTheSystemTenant(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	openItems(t, resolver, "")
	openItems(t, resolver, tenantid.System)
	assert.Equal(t, registrationsPerOpen, shared.registrations())
}

func TestOpenDAO_ConfinesEachTenantAndHonoursOptions(t *testing.T) {
	_, _, resolver := newOpenerFixture(t)
	ctx := context.Background()

	gen := dao.NewFieldHashGenerator("Title")
	acme := openItems(t, resolver, "acme", dao.WithIDGenerator(gen))
	item := &openerItem{Title: "one", State: "ready"}
	require.NoError(t, acme.Save(ctx, item))
	assert.Equal(t, gen.NextID(item), item.ID, "the ID generator option was dropped")

	// A second open reads what the first wrote; another tenant's does not.
	got, err := openItems(t, resolver, "acme").Get(ctx, item.ID)
	require.NoError(t, err)
	assert.Equal(t, "one", got.Title)
	n, err := openItems(t, resolver, "globex").Count(ctx)
	require.NoError(t, err)
	assert.Zero(t, n, "globex's DAO sees acme's record")
}

// Moving the tenant away and back leaves it on the same confined shared
// store, with no open in between to notice.
func TestOpenDAO_IsolationChangeForgetsTheRegistration(t *testing.T) {
	shared, svc, resolver := newOpenerFixture(t)
	ctx := context.Background()
	openItems(t, resolver, "acme")
	openItems(t, resolver, "globex")
	before := shared.registrations()

	for i, iso := range []IsolationType{IsolationVolume, IsolationPrefix} {
		info, err := svc.UpdateTenant(ctx, "acme", TenantPatch{IsolationType: iso})
		require.NoError(t, err)
		require.EqualValues(t, i+1, info.IsolationRevision)
	}
	openItems(t, resolver, "acme")
	assert.Equal(t, before+registrationsPerOpen, shared.registrations(), "the open after an isolation change registered nothing")
	openItems(t, resolver, "acme")
	openItems(t, resolver, "globex")
	assert.Equal(t, before+registrationsPerOpen, shared.registrations())
}

func TestOpenDAO_DeletedTenantIsRefusedAndForgotten(t *testing.T) {
	shared, svc, resolver := newOpenerFixture(t)
	ctx := context.Background()
	openItems(t, resolver, "acme")
	require.NoError(t, svc.DeleteTenant(ctx, "acme"))

	before := shared.registrations()
	_, err := OpenDAO(ctx, resolver, "acme", "item", newOpenerItem)
	var deleted *TenantDeletedError
	require.ErrorAs(t, err, &deleted)
	assert.Equal(t, before, shared.registrations())
	assert.NotContains(t, resolver.(*defaultStoreResolver).daoIndexes.tenants, "acme")
}

// An undone id is created again on the same confined shared store, whose
// index definitions the undo reclaimed.
func TestOpenDAO_ReusedIDRegistersAgain(t *testing.T) {
	shared, svc, resolver := newOpenerFixture(t)
	ctx := context.Background()
	openItems(t, resolver, "acme")
	before := shared.registrations()

	require.NoError(t, svc.UndoCreateTenant(ctx, "acme"))
	_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
	require.NoError(t, err)
	openItems(t, resolver, "acme")
	assert.Equal(t, before+registrationsPerOpen, shared.registrations(), "the new tenant inherited the undone one's registration")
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
	// Each open asks again: a store resolved earlier never answers.
	src.storeErr = errors.New("home group has no leader")
	refused("unreachable home")
	src.storeErr = nil
	openItems(t, f.resolver, "vault")

	tb, err := f.reg.GetTenant("vault")
	require.NoError(t, err)
	require.NoError(t, tb.Seal())
	refused("sealed barrier")
	assert.Empty(t, f.shared.data, "a sealed tenant's DAO reached the shared store")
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
}

func TestOpenDAO_WaitForARegistrationEndsWithTheContext(t *testing.T) {
	store := newRegisteringStore()
	store.entered, store.release = make(chan struct{}, registrationsPerOpen), make(chan struct{})
	resolver := constResolver{store}
	first := make(chan error, 1)
	go func() {
		_, err := OpenDAO(context.Background(), resolver, "acme", "item", newOpenerItem)
		first <- err
	}()
	<-store.entered

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := OpenDAO(ctx, resolver, "acme", "item", newOpenerItem)
	assert.ErrorIs(t, err, context.Canceled)
	close(store.release)
	require.NoError(t, <-first)
}

// The store that keeps no index is remembered as such, and Find scans it for
// the records an indexed query names.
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
	// The second open takes the remembered refusal.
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

func TestOpenDAO_UnsupportedIndexesAreAskedOnce(t *testing.T) {
	shared, _, resolver := newOpenerFixture(t)
	shared.failWith(kvstore.ErrIndexUnsupported)
	openItems(t, resolver, "acme")
	openItems(t, resolver, "acme")
	assert.Equal(t, registrationsPerOpen, shared.registrations())
}

func TestOpenDAO_ForeignResolver(t *testing.T) {
	first, second := newRegisteringStore(), newRegisteringStore()
	r := &foreignResolver{store: first}
	openItems(t, r, "acme")
	openItems(t, r, "acme")
	assert.Equal(t, 2, r.calls, "every open must resolve")
	assert.Equal(t, registrationsPerOpen, first.registrations())

	r.store = second
	openItems(t, r, "acme")
	assert.Equal(t, registrationsPerOpen, second.registrations(), "a new store was taken for the registered one")

	// What cannot be compared is never taken for something registered.
	for name, resolver := range map[string]StoreResolver{
		"resolver": uncomparableResolver{store: first},
		"store":    &foreignResolver{store: uncomparableStore{registeringStore: first}},
	} {
		before := first.registrations()
		openItems(t, resolver, "acme")
		openItems(t, resolver, "acme")
		assert.Equal(t, before+2*registrationsPerOpen, first.registrations(), name)
	}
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
