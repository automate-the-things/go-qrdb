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
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tenantseal"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// fakeHomeSource is a HomeStoreSource over one in-memory store per tenant.
type fakeHomeSource struct {
	mu        sync.Mutex
	stores    map[string]*memKVStore
	ensured   []string
	ensureErr error
	storeErr  error
	calls     int
}

func newFakeHomeSource() *fakeHomeSource {
	return &fakeHomeSource{stores: map[string]*memKVStore{}}
}

func (f *fakeHomeSource) EnsureHome(_ context.Context, tenantID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensured = append(f.ensured, tenantID)
	return f.ensureErr
}

func (f *fakeHomeSource) HomeStore(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.storeErr != nil {
		return nil, f.storeErr
	}
	s, ok := f.stores[tenantID]
	if !ok {
		s = newMemKVStore()
		f.stores[tenantID] = s
	}
	return s, nil
}

var _ HomeStoreSource = (*fakeHomeSource)(nil)

// getTenantFailingService is a TenantService whose registry cannot be read.
type getTenantFailingService struct {
	*TenantService
	err error
}

func (s *getTenantFailingService) GetTenant(context.Context, string) (*TenantInfo, error) {
	return nil, s.err
}

// homeFixture is a tenant service, a resolver over it with NO home source
// attached, the shared store and the barrier registry.
type homeFixture struct {
	shared   *memKVStore
	svc      *TenantService
	reg      *seal.BarrierRegistry
	resolver StoreResolver
	router   HomeRouter
}

func newHomeFixture(t *testing.T) *homeFixture {
	t.Helper()
	shared, svc, reg, resolver := newResolverFixture(t)
	router, ok := resolver.(HomeRouter)
	if !ok {
		t.Fatal("the default StoreResolver must implement HomeRouter")
	}
	router.SetHomeStoreSource(nil)
	return &homeFixture{shared: shared, svc: svc, reg: reg, resolver: resolver, router: router}
}

// createIsolated creates a barrier tenant with the given policy and unseals
// its barrier, so resolution reaches the home source.
func (f *homeFixture) createIsolated(t *testing.T, id string, policy TenantIsolationPolicy) {
	t.Helper()
	ctx := context.Background()
	if _, err := f.svc.CreateTenant(ctx, id, id, IsolationBarrier, WithIsolationPolicy(policy), testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(%s): %v", id, err)
	}
	if err := f.reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant(%s): %v", id, err)
	}
}

// putTenant persists a tenant record directly, bypassing CreateTenant's
// barrier registration, for tests that read routing metadata only.
func putTenant(t *testing.T, svc *TenantService, id string, iso IsolationType, policy TenantIsolationPolicy) {
	t.Helper()
	info := &TenantInfo{ID: id, Name: id, IsolationType: iso, IsolationPolicy: policy}
	if err := putTenantMeta(context.Background(), svc, info); err != nil {
		t.Fatalf("persist tenant %s: %v", id, err)
	}
}

// Every isolated tenant resolves to its home store whatever its policy and
// the floor's: an operator-access tenant's records are no more in the
// system shard than a strict one's.
func TestStoreResolver_IsolatedTenantResolvesToHomeStoreUnderEveryPolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		floor  ClusterIsolationPolicy
		policy TenantIsolationPolicy
	}{
		{"operator-access floor, inherit", ClusterIsolationPolicyOperatorAccess, TenantIsolationPolicyInherit},
		{"operator-access floor, strict", ClusterIsolationPolicyOperatorAccess, TenantIsolationPolicyStrict},
		{"strict floor, inherit", ClusterIsolationPolicyStrict, TenantIsolationPolicyInherit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHomeFixture(t)
			ctx := context.Background()
			if err := f.svc.SetClusterIsolationPolicy(ctx, tc.floor); err != nil {
				t.Fatalf("SetClusterIsolationPolicy: %v", err)
			}
			f.createIsolated(t, "vault", tc.policy)
			src := newFakeHomeSource()
			f.router.SetHomeStoreSource(src)

			got, err := f.resolver.Resolve(ctx, "vault")
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			if err := got.Put(ctx, "users/alice", []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			// The home store is the tenant's own: the key lands un-namespaced
			// in it, and at no key at all in the shared store.
			if _, ok := src.stores["vault"].data["users/alice"]; !ok {
				t.Fatal("write did not land in the tenant's home store")
			}
			for _, k := range []string{"users/alice", "vault/users/alice"} {
				if _, ok := f.shared.data[k]; ok {
					t.Fatalf("isolated tenant's record found in the shared store at %q", k)
				}
			}
		})
	}
}

func TestStoreResolver_IsolatedTenantFailsClosedWithoutSource(t *testing.T) {
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)

	_, err := f.resolver.Resolve(context.Background(), "vault")
	var unavailable *TenantHomeUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("Resolve without a home source = %v, want *TenantHomeUnavailableError", err)
	}
	if !errors.Is(err, ErrTenantSealed) || !errors.Is(err, ErrTenantHomeNotAttached) {
		t.Fatalf("err = %v, want it to match ErrTenantSealed and ErrTenantHomeNotAttached", err)
	}
}

func TestStoreResolver_IsolatedTenantFailsClosedOnSourceError(t *testing.T) {
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyStrict)
	src := newFakeHomeSource()
	src.storeErr = errors.New("not a replica")
	f.router.SetHomeStoreSource(src)

	_, err := f.resolver.Resolve(context.Background(), "vault")
	if !errors.Is(err, src.storeErr) || !errors.Is(err, ErrTenantSealed) {
		t.Fatalf("err = %v, want the source's error wrapped as ErrTenantSealed", err)
	}
}

func TestStoreResolver_DetachedSourceFailsClosedAgain(t *testing.T) {
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	f.router.SetHomeStoreSource(newFakeHomeSource())
	f.router.SetHomeStoreSource(nil)

	if _, err := f.resolver.Resolve(context.Background(), "vault"); !errors.Is(err, ErrTenantHomeNotAttached) {
		t.Fatalf("Resolve after detaching = %v, want ErrTenantHomeNotAttached", err)
	}
}

// A sealed or absent barrier refuses before the home source is consulted.
func TestStoreResolver_SealedTenantNeverReachesTheSource(t *testing.T) {
	f := newHomeFixture(t)
	ctx := context.Background()
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	putTenant(t, f.svc, "unregistered", IsolationBarrier, TenantIsolationPolicyInherit)
	src := newFakeHomeSource()
	f.router.SetHomeStoreSource(src)
	if err := f.reg.SealTenant("vault"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}

	for _, id := range []string{"vault", "unregistered"} {
		store, err := f.resolver.Resolve(ctx, id)
		if !errors.Is(err, ErrTenantSealed) || store != nil {
			t.Fatalf("Resolve(%s) = (%v, %v), want ErrTenantSealed and no store", id, store, err)
		}
	}
	if src.calls != 0 {
		t.Fatalf("home source consulted %d times for a tenant with no unsealed barrier", src.calls)
	}
}

// The refusal of a sealed tenant is marked for the caller whose certificate
// names that tenant, and for no other caller.
func TestStoreResolver_SealedTenantIsNamedToItsOwnCertificateOnly(t *testing.T) {
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	f.router.SetHomeStoreSource(newFakeHomeSource())
	if err := f.reg.SealTenant("vault"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}

	bg := context.Background()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		told bool
	}{
		{"certificate of the tenant", tenantseal.WithCertificateTenant(bg, "vault"), true},
		{"certificate of another tenant", tenantseal.WithCertificateTenant(bg, "acme"), false},
		{"no certificate", bg, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.resolver.Resolve(tc.ctx, "vault")
			if !errors.Is(err, ErrTenantSealed) {
				t.Fatalf("Resolve = %v, want ErrTenantSealed", err)
			}
			if got := tenantseal.Told(err); got != tc.told {
				t.Fatalf("Told(%v) = %v, want %v", err, got, tc.told)
			}
		})
	}
}


// A node that holds no barrier for an isolated tenant refuses it with the same
// error, and does not know whether the tenant is sealed: its own certificate
// is not told that it is.
func TestStoreResolver_AbsentBarrierIsNotNamedSealed(t *testing.T) {
	f := newHomeFixture(t)
	putTenant(t, f.svc, "vault", IsolationBarrier, TenantIsolationPolicyInherit)
	bare, err := NewStoreResolver(newMemKVStore(), nil, f.svc)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	ctx := tenantseal.WithCertificateTenant(context.Background(), "vault")
	for name, resolver := range map[string]StoreResolver{
		"no barrier for the tenant": f.resolver,
		"no barrier registry":       bare,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := resolver.Resolve(ctx, "vault")
			if !errors.Is(err, ErrTenantSealed) {
				t.Fatalf("Resolve = %v, want ErrTenantSealed", err)
			}
			if tenantseal.Told(err) {
				t.Fatalf("Told(%v) = true for a tenant whose seal state was not read", err)
			}
		})
	}
}

// A home store that is not reachable is not a sealed tenant: not even the
// tenant's own certificate is told that it is.
func TestStoreResolver_UnreachableHomeIsNotNamedSealed(t *testing.T) {
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	ctx := tenantseal.WithCertificateTenant(context.Background(), "vault")

	_, err := f.resolver.Resolve(ctx, "vault")
	if !errors.Is(err, ErrTenantHomeNotAttached) || tenantseal.Told(err) {
		t.Fatalf("Resolve without a home source = %v, told %v; want ErrTenantHomeNotAttached, not told", err, tenantseal.Told(err))
	}
	src := newFakeHomeSource()
	src.storeErr = errors.New("not a replica")
	f.router.SetHomeStoreSource(src)
	_, err = f.resolver.Resolve(ctx, "vault")
	if !errors.Is(err, src.storeErr) || tenantseal.Told(err) {
		t.Fatalf("Resolve with a failing source = %v, told %v; want the source's error, not told", err, tenantseal.Told(err))
	}
}

func TestHomeLocator_InHomeFollowsTheRouting(t *testing.T) {
	f := newHomeFixture(t)
	locator, ok := f.resolver.(HomeLocator)
	if !ok {
		t.Fatal("the default StoreResolver must implement HomeLocator")
	}
	putTenant(t, f.svc, "vault", IsolationRaft, TenantIsolationPolicyStrict)
	putTenant(t, f.svc, "loose", IsolationBarrier, TenantIsolationPolicyInherit)
	putTenant(t, f.svc, "vol", IsolationVolume, TenantIsolationPolicyInherit)
	putTenant(t, f.svc, "prefixed", IsolationPrefix, TenantIsolationPolicyStrict)

	for _, tc := range []struct {
		tenant string
		want   bool
	}{
		{"", false},
		{"system", false},
		{"never-registered", false},
		{"prefixed", false},
		{"loose", true},
		{"vol", true},
		{"vault", true},
	} {
		got, err := locator.InHome(context.Background(), tc.tenant)
		if err != nil {
			t.Fatalf("InHome(%q): %v", tc.tenant, err)
		}
		if got != tc.want {
			t.Errorf("InHome(%q) = %v, want %v", tc.tenant, got, tc.want)
		}
	}
}

func TestHomeLocator_InHomeErrors(t *testing.T) {
	_, svc, reg, _ := newResolverFixture(t)
	lookupErr := errors.New("registry unreadable")
	failing, err := NewStoreResolver(newMemKVStore(), reg, &getTenantFailingService{TenantService: svc, err: lookupErr})
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	if _, err := failing.(HomeLocator).InHome(context.Background(), "loose"); !errors.Is(err, lookupErr) {
		t.Fatalf("InHome with an unreadable registry = %v, want the read error", err)
	}
}

func TestHomeRouter_EnsureHome_ProvisionsEveryIsolatedTenant(t *testing.T) {
	f := newHomeFixture(t)
	putTenant(t, f.svc, "vault", IsolationRaft, TenantIsolationPolicyStrict)
	putTenant(t, f.svc, "loose", IsolationBarrier, TenantIsolationPolicyInherit)
	putTenant(t, f.svc, "vol", IsolationVolume, TenantIsolationPolicyInherit)
	src := newFakeHomeSource()
	f.router.SetHomeStoreSource(src)

	for _, id := range []string{"vault", "loose", "vol"} {
		if err := f.router.EnsureHome(context.Background(), id); err != nil {
			t.Fatalf("EnsureHome(%s): %v", id, err)
		}
	}
	if len(src.ensured) != 3 {
		t.Fatalf("ensured = %v, want every isolated tenant", src.ensured)
	}
}

func TestHomeRouter_EnsureHome_NoOpForSharedTenant(t *testing.T) {
	f := newHomeFixture(t)
	putTenant(t, f.svc, "prefixed", IsolationPrefix, TenantIsolationPolicyInherit)
	src := newFakeHomeSource()
	f.router.SetHomeStoreSource(src)

	if err := f.router.EnsureHome(context.Background(), "prefixed"); err != nil {
		t.Fatalf("EnsureHome: %v", err)
	}
	if len(src.ensured) != 0 {
		t.Fatalf("a shared tenant must not get a home store, ensured = %v", src.ensured)
	}
}

func TestHomeRouter_EnsureHome_Errors(t *testing.T) {
	ctx := context.Background()

	t.Run("unknown tenant", func(t *testing.T) {
		f := newHomeFixture(t)
		if err := f.router.EnsureHome(ctx, "ghost"); !errors.Is(err, ErrTenantNotFound) {
			t.Fatalf("err = %v, want ErrTenantNotFound", err)
		}
	})

	t.Run("no source attached", func(t *testing.T) {
		f := newHomeFixture(t)
		putTenant(t, f.svc, "vol", IsolationVolume, TenantIsolationPolicyInherit)
		if err := f.router.EnsureHome(ctx, "vol"); !errors.Is(err, ErrTenantHomeNotAttached) {
			t.Fatalf("err = %v, want ErrTenantHomeNotAttached", err)
		}
	})

	t.Run("source fails", func(t *testing.T) {
		f := newHomeFixture(t)
		putTenant(t, f.svc, "vault", IsolationRaft, TenantIsolationPolicyStrict)
		src := newFakeHomeSource()
		src.ensureErr = errors.New("no quorum")
		f.router.SetHomeStoreSource(src)
		err := f.router.EnsureHome(ctx, "vault")
		var unavailable *TenantHomeUnavailableError
		if !errors.As(err, &unavailable) || !errors.Is(err, src.ensureErr) {
			t.Fatalf("err = %v, want *TenantHomeUnavailableError wrapping the source error", err)
		}
	})
}

func TestTenantHomeUnavailableError_Message(t *testing.T) {
	err := &TenantHomeUnavailableError{TenantID: "vault", Err: ErrTenantHomeNotAttached}
	if got := err.Error(); got != `tenant: home store of "vault" unavailable: `+ErrTenantHomeNotAttached.Error() {
		t.Fatalf("Error() = %q", got)
	}
}

func TestNewLocalHomes_RefusesANilRegistry(t *testing.T) {
	if _, err := NewLocalHomes(nil, newMemHomeOpener()); !errors.Is(err, ErrNilRegistry) {
		t.Fatalf("NewLocalHomes(nil) = %v, want ErrNilRegistry", err)
	}
}

func TestNewLocalHomes_RefusesANilOpener(t *testing.T) {
	_, _, reg, _ := newResolverFixture(t)
	if _, err := NewLocalHomes(reg, nil); !errors.Is(err, ErrNilHomeOpener) {
		t.Fatalf("NewLocalHomes(reg, nil) = %v, want ErrNilHomeOpener", err)
	}
}

// The standalone home store is the home the opener opened over the tenant's
// barrier, through the resolver; nothing reaches the shared store, and the
// barrier's own store keeps no record (it holds seal material only).
func TestLocalHomes_RecordsLiveInTheTenantHome(t *testing.T) {
	f := newHomeFixture(t)
	ctx := context.Background()
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	homes := newTestLocalHomes(t, f.reg)
	f.router.SetHomeStoreSource(homes)
	if err := f.router.EnsureHome(ctx, "vault"); err != nil {
		t.Fatalf("EnsureHome: %v", err)
	}

	store, err := f.resolver.Resolve(ctx, "vault")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := store.Put(ctx, "users/alice", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, ok := store.(kvstore.AtomicKVStore); !ok {
		t.Fatal("the local home store must keep the barrier's atomic capability")
	}
	tb, err := f.reg.GetTenant("vault")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	got, err := tenantHome(t, f, "vault").Get(ctx, "users/alice")
	if err != nil || string(got) != "v" {
		t.Fatalf("home Get(users/alice) = (%q, %v), want the record", got, err)
	}
	if keys, err := tb.List(ctx, HomeName+"/"); err != nil || len(keys) != 0 {
		t.Fatalf("barrier store holds home records %v (%v); want none", keys, err)
	}
	if len(f.shared.data) != 0 {
		t.Fatalf("shared store holds %v; want nothing", sharedKeys(f.shared))
	}

	again, err := homes.HomeStore(ctx, "vault")
	if err != nil || again != store {
		t.Fatalf("HomeStore again = (%v, %v), want the cached store", again, err)
	}

	if err := f.reg.SealTenant("vault"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if _, err := again.Get(ctx, "users/alice"); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("Get on a sealed barrier = %v, want seal.ErrSealed", err)
	}
}


// sealingOpener is a HomeOpener whose tenant seals while its home is opened.
type sealingOpener struct{ reg *seal.BarrierRegistry }

func (o sealingOpener) OpenHome(_ context.Context, tb *seal.TenantBarrier) (HomeKVStore, func(), error) {
	if err := o.reg.SealTenant(tb.TenantID()); err != nil {
		return nil, nil, err
	}
	return nil, nil, seal.ErrSealed
}

// A tenant that seals after its store was resolved is refused at the next
// operation with seal.ErrSealed, and only its own certificate is told why.
func TestLocalHomes_SealedAfterResolveIsNamedToItsOwnCertificateOnly(t *testing.T) {
	bg := context.Background()
	for at, sealing := range map[string]bool{"before the operation": false, "while the home opens": true} {
		f := newHomeFixture(t)
		f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
		homes := newTestLocalHomes(t, f.reg)
		if sealing {
			var err error
			if homes, err = NewLocalHomes(f.reg, sealingOpener{reg: f.reg}); err != nil {
				t.Fatalf("NewLocalHomes: %v", err)
			}
		}
		for _, tc := range []struct {
			name string
			ctx  context.Context
			told bool
		}{
			{"certificate of the tenant", tenantseal.WithCertificateTenant(bg, "vault"), true},
			{"certificate of another tenant", tenantseal.WithCertificateTenant(bg, "acme"), false},
			{"no certificate", bg, false},
		} {
			t.Run(at+"/"+tc.name, func(t *testing.T) {
				store, err := homes.HomeStore(tc.ctx, "vault")
				if err != nil {
					t.Fatalf("HomeStore: %v", err)
				}
				if !sealing {
					if err := f.reg.SealTenant("vault"); err != nil {
						t.Fatalf("SealTenant: %v", err)
					}
				}
				_, err = store.Get(tc.ctx, "users/alice")
				if !errors.Is(err, seal.ErrSealed) {
					t.Fatalf("Get = %v, want seal.ErrSealed", err)
				}
				if got := tenantseal.Told(err); got != tc.told {
					t.Fatalf("Told(%v) = %v, want %v", err, got, tc.told)
				}
			})
		}
	}
}

// TestLocalHomes_ConcurrentFirstLookupsShareOneHandle pins that concurrent
// first HomeStore calls for one barrier all get the same store, so an index
// declared through one constrains writes through every other.
func TestLocalHomes_ConcurrentFirstLookupsShareOneHandle(t *testing.T) {
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	for round := 0; round < 50; round++ {
		homes := newTestLocalHomes(t, f.reg)
		const callers = 16
		stores := make([]kvstore.KVStore, callers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				s, err := homes.HomeStore(context.Background(), "vault")
				if err != nil {
					t.Errorf("HomeStore: %v", err)
				}
				stores[i] = s
			}()
		}
		close(start)
		wg.Wait()
		for i := 1; i < callers; i++ {
			if stores[i] != stores[0] {
				t.Fatalf("round %d: caller %d got a store of its own", round, i)
			}
		}
	}
}

func TestLocalHomes_UnregisteredTenantFails(t *testing.T) {
	_, _, reg, _ := newResolverFixture(t)
	homes := newTestLocalHomes(t, reg)
	ctx := context.Background()
	if err := homes.EnsureHome(ctx, "ghost"); err == nil {
		t.Fatal("EnsureHome for a tenant with no barrier here must fail")
	}
	if _, err := homes.HomeStore(ctx, "ghost"); err == nil {
		t.Fatal("HomeStore for a tenant with no barrier here must fail")
	}
}

// getTenantOnly is a tenant lookup that cannot list tenants.
type getTenantOnly struct{ svc *TenantService }

func (g getTenantOnly) GetTenant(ctx context.Context, tenantID string) (*TenantInfo, error) {
	return g.svc.GetTenant(ctx, tenantID)
}

// listFailingLookup is a tenant lookup whose listing fails.
type listFailingLookup struct {
	getTenantOnly
	err error
}

func (l listFailingLookup) ListTenants(context.Context) ([]TenantInfo, error) { return nil, l.err }

// TenantIDs lists every registered tenant's id, and a resolver whose
// tenant service cannot list tenants (or whose listing fails) fails with an
// error, *TenantListUnsupportedError for the former, never an empty list.
func TestStoreResolver_TenantIDs_ListsEveryRegisteredTenant(t *testing.T) {
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	f.createIsolated(t, "ledger", TenantIsolationPolicyInherit)
	ctx := context.Background()

	resolver, ok := f.resolver.(*defaultStoreResolver)
	if !ok {
		t.Fatalf("NewStoreResolver returned %T, want *defaultStoreResolver", f.resolver)
	}
	ids, err := resolver.TenantIDs(ctx)
	if err != nil {
		t.Fatalf("TenantIDs: %v", err)
	}
	infos, err := f.svc.ListTenants(ctx)
	if err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	got := make(map[string]int, len(ids))
	for _, id := range ids {
		got[id]++
	}
	if len(ids) != len(infos) {
		t.Fatalf("TenantIDs = %v, want one id per ListTenants entry (%d)", ids, len(infos))
	}
	for _, info := range infos {
		if got[info.ID] != 1 {
			t.Fatalf("TenantIDs = %v, want %q exactly once", ids, info.ID)
		}
	}
	for _, id := range []string{"vault", "ledger"} {
		if got[id] != 1 {
			t.Fatalf("TenantIDs = %v, missing registered tenant %q", ids, id)
		}
	}

	unsupported := &defaultStoreResolver{tenants: getTenantOnly{svc: f.svc}}
	ids, err = unsupported.TenantIDs(ctx)
	var unsup *TenantListUnsupportedError
	if !errors.As(err, &unsup) || ids != nil {
		t.Fatalf("TenantIDs without a lister = (%v, %v), want (nil, *TenantListUnsupportedError)", ids, err)
	}

	errList := errors.New("list failed")
	failing := &defaultStoreResolver{tenants: listFailingLookup{getTenantOnly: getTenantOnly{svc: f.svc}, err: errList}}
	if ids, err = failing.TenantIDs(ctx); !errors.Is(err, errList) || ids != nil {
		t.Fatalf("TenantIDs on a failing lister = (%v, %v), want (nil, the listing error)", ids, err)
	}
}
