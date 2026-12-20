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

package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/identityidx"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// TestRoleSeederAdapter_ReconcileBuiltInRoles_Succeeds proves the adapter
// namespaces the shared store to the tenant's identity namespace and
// seeds the built-in roles there -- the same namespace tenant.StoreResolver
// confines every other prefix-tenant IAM read/write to.
//
// shared must be a kvstore.MultiGuardedBatchKVStore: ReconcileBuiltInRoles
// builds its role.Store WithIdentityIndex/WithAtomicIdentity (the firstboot
// role race fix), which role.NewStore refuses to construct over a store
// that cannot honour a guarded batch. A plain kvstore.NewMemoryKVStore
// cannot; guardedMemKVStore (below) can, and — unlike a disconnected pair
// of mocks — keeps reads and guarded writes on the SAME backing map, which
// this test's own read-back after ReconcileBuiltInRoles depends on.
func TestRoleSeederAdapter_ReconcileBuiltInRoles_Succeeds(t *testing.T) {
	shared := newGuardedMemKVStore()
	storeRecord(t, shared, "acme")
	a := roleSeederAdapter{shared: shared}

	if err := a.ReconcileBuiltInRoles(context.Background(), "acme"); err != nil {
		t.Fatalf("ReconcileBuiltInRoles: %v", err)
	}

	keys, err := shared.List(context.Background(), "acme/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) == 0 {
		t.Error("ReconcileBuiltInRoles wrote nothing under the tenant's identity namespace")
	}
}

// TestRoleSeederAdapter_ReconcileBuiltInRoles_NilSharedStorePropagatesError
// proves a nil shared store is reported as the namespaced store's own
// typed refusal, rather than panicking.
func TestRoleSeederAdapter_ReconcileBuiltInRoles_NilSharedStorePropagatesError(t *testing.T) {
	a := roleSeederAdapter{shared: nil}

	err := a.ReconcileBuiltInRoles(context.Background(), "acme")
	var nilInner *kvstore.NilInnerStoreError
	if !errors.As(err, &nilInner) {
		t.Fatalf("ReconcileBuiltInRoles with a nil shared store = %v (%T), want *kvstore.NilInnerStoreError", err, err)
	}
}

// seededIdentityKeys returns the identity-index keys under prefix in shared,
// leaving out the teardown fences: a fence is neither a claim nor an entry.
func seededIdentityKeys(t *testing.T, shared kvstore.KVStore, prefix string) []string {
	t.Helper()
	keys, err := shared.List(context.Background(), prefix)
	if err != nil {
		t.Fatalf("List(%q): %v", prefix, err)
	}
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if strings.Contains(k, identityidx.Keyspace+"fence/") {
			continue
		}
		out = append(out, k)
	}
	return out
}

// assertBuiltInRolesIndexedInSystem checks every built-in role of tenantID
// has its claim and its per-tenant entry in the system namespace, and that
// no identity-index key landed in the tenant's own namespace (where the role
// records and their own __sys: indexes stay).
func assertBuiltInRolesIndexedInSystem(t *testing.T, shared kvstore.KVStore, tenantID string) {
	t.Helper()
	ctx := context.Background()
	for _, r := range role.BuiltInRoles(tenantID) {
		claim := "system/" + identityidx.Keyspace + "tenant/role/" + r.ID
		entry := "system/" + identityidx.Keyspace + "by-tenant/" + tenantID + "/role/" + r.ID
		for _, k := range []string{claim, entry} {
			ok, err := shared.Exists(ctx, k)
			if err != nil {
				t.Fatalf("Exists(%q): %v", k, err)
			}
			if !ok {
				t.Errorf("built-in role %q: %q is missing", r.Name, k)
			}
		}
	}
	if keys := seededIdentityKeys(t, shared, tenantID+"/"+identityidx.Keyspace); len(keys) != 0 {
		t.Errorf("identity keys under the tenant namespace: %v", keys)
	}
}

// assertNoIdentityKeysFor checks no claim of tenantID's built-in roles and no
// per-tenant entry of tenantID remain.
func assertNoIdentityKeysFor(t *testing.T, shared kvstore.KVStore, tenantID string) {
	t.Helper()
	ctx := context.Background()
	for _, r := range role.BuiltInRoles(tenantID) {
		claim := "system/" + identityidx.Keyspace + "tenant/role/" + r.ID
		ok, err := shared.Exists(ctx, claim)
		if err != nil {
			t.Fatalf("Exists(%q): %v", claim, err)
		}
		if ok {
			t.Errorf("built-in role %q: claim %q remains", r.Name, claim)
		}
	}
	if keys := seededIdentityKeys(t, shared, "system/"+identityidx.Keyspace+"by-tenant/"+tenantID+"/"); len(keys) != 0 {
		t.Errorf("per-tenant entries remain: %v", keys)
	}
}

// TestRoleSeederAdapter_ClaimsLandInTheSystemNamespace proves the seeded
// built-in roles are indexed where the index lives and DeleteTenant releases:
// the claim and per-tenant entry under "system/", the role records under the
// tenant's own namespace. The release here is the one DeleteTenant runs.
func TestRoleSeederAdapter_ClaimsLandInTheSystemNamespace(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	storeRecord(t, shared, "acme")
	if err := (roleSeederAdapter{shared: shared}).ReconcileBuiltInRoles(ctx, "acme"); err != nil {
		t.Fatalf("ReconcileBuiltInRoles: %v", err)
	}
	assertBuiltInRolesIndexedInSystem(t, shared, "acme")

	system, err := kvstore.NewNamespacedKVStore(shared, "system/")
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	index, err := tenant.NewIdentityIndex(system)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	releaser, ok := index.(tenant.IdentityReleaser)
	if !ok {
		t.Fatal("the identity index is not an IdentityReleaser")
	}
	if err := releaser.RemoveTenantClaims(ctx, "acme"); err != nil {
		t.Fatalf("RemoveTenantClaims: %v", err)
	}
	assertNoIdentityKeysFor(t, shared, "acme")
}

// TestRoleSeederAdapter_ProvisioningAfterACustomRoleAskedForItsBuiltInID
// proves a tenant created later still gets its built-in roles when another
// tenant asked first for one of their deterministic ids (Codex round 3
// finding 5 on #2075): the custom role is refused, so the id stays free.
// An id already held by another tenant (written before the refusal existed)
// refuses the seeding as a conflict rather than seeding a role whose claim
// is not the tenant's.
func TestRoleSeederAdapter_ProvisioningAfterACustomRoleAskedForItsBuiltInID(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	storeRecord(t, shared, "acme")
	routed, err := newIdentityRoutedStore(shared, "acme")
	if err != nil {
		t.Fatalf("newIdentityRoutedStore: %v", err)
	}
	idx, err := tenant.NewIdentityIndex(routed)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	acmeRoles, err := role.NewStore(routed, role.WithIdentityIndex(idx), role.WithAtomicIdentity())
	if err != nil {
		t.Fatalf("role.NewStore: %v", err)
	}
	taken := role.SystemRoleID("globex", role.RoleNameAdmin)
	acmeCtx := tenant.WithTenantID(ctx, "acme")
	if _, err := acmeRoles.CreateRole(acmeCtx, &role.CreateRoleRequest{ID: taken, Name: "squatter", TenantID: "acme"}); err == nil {
		t.Fatalf("CreateRole(acme, globex's admin id) succeeded, want refused")
	}

	storeRecord(t, shared, "globex")
	if err := (roleSeederAdapter{shared: shared}).ReconcileBuiltInRoles(ctx, "globex"); err != nil {
		t.Fatalf("ReconcileBuiltInRoles(globex): %v", err)
	}
	assertBuiltInRolesIndexedInSystem(t, shared, "globex")

	// A claim on initech's admin id held by acme, as an older node could
	// have written it.
	system, err := kvstore.NewNamespacedKVStore(shared, "system/")
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	index, err := tenant.NewIdentityIndex(system)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	held := role.SystemRoleID("initech", role.RoleNameAdmin)
	if _, err := index.Record(ctx, tenant.IdentityRole, held, "acme"); err != nil {
		t.Fatalf("Record(initech's admin id for acme): %v", err)
	}
	storeRecord(t, shared, "initech")
	err = (roleSeederAdapter{shared: shared}).ReconcileBuiltInRoles(ctx, "initech")
	var exists *role.RoleIDExistsError
	if !errors.As(err, &exists) {
		t.Fatalf("ReconcileBuiltInRoles(initech) with its admin id held by acme = %v, want *role.RoleIDExistsError", err)
	}
	if claim, ok, lerr := index.Lookup(ctx, tenant.IdentityRole, held); lerr != nil || !ok || claim.Tenant != "acme" {
		t.Errorf("initech's admin id claim = %+v, %v, %v; want still acme's", claim, ok, lerr)
	}
}

// TestCreateTenant_SeededRolesAreReleasedByDeleteTenant runs the seeder the
// way the node wires it, through CreateTenant, and the release through
// DeleteTenant with the node's identity teardown wiring.
func TestCreateTenant_SeededRolesAreReleasedByDeleteTenant(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("seeder-system-passphrase"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	system, err := seal.NewStorageBarrier(discardLog(), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize (system): %v", err)
	}
	reg, _, _ := sealtest.PooledRegistry(t, system)
	// The tenant service keeps its records in the store the seeder writes
	// through, as the node's do (both adapt n.KV): the seeder guards its
	// writes on the record CreateTenant committed.
	svc, err := tenant.NewTenantService(sealBackendOver{shared}, reg, discardLog(),
		tenant.WithRoleSeeder(roleSeederAdapter{shared: shared}))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	resolver, err := tenant.NewStoreResolver(shared, nil, svc)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	if err := wireIdentityTeardown(svc, resolver, nil); err != nil {
		t.Fatalf("wireIdentityTeardown: %v", err)
	}

	if _, err := svc.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	assertBuiltInRolesIndexedInSystem(t, shared, "acme")

	if err := svc.DeleteTenant(ctx, "acme"); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
	assertNoIdentityKeysFor(t, shared, "acme")
}

// ---------------------------------------------------------------------------
// guardedMemKVStore: an in-memory kvstore.KVStore that also satisfies
// kvstore.AtomicKVStore and kvstore.MultiGuardedBatchKVStore, mirroring
// pkg/role's own memKVStore test double (store_test.go,
// mem_kvstore_atomic_test.go) field-for-field. Needed here, not reused from
// there, because memKVStore is unexported to pkg/role: this package needs
// the identical capability to exercise roleSeederAdapter's own
// WithAtomicIdentity construction.
// ---------------------------------------------------------------------------

type guardedMemKVStore struct {
	data sync.Map
	// mu guards PutAllIfAllUnchanged: sync.Map gives per-key atomicity, not
	// the check-many-then-write-many atomicity a guarded batch needs.
	mu sync.Mutex
}

func newGuardedMemKVStore() *guardedMemKVStore {
	return &guardedMemKVStore{}
}

var (
	_ kvstore.KVStore                  = (*guardedMemKVStore)(nil)
	_ kvstore.AtomicKVStore            = (*guardedMemKVStore)(nil)
	_ kvstore.MultiGuardedBatchKVStore = (*guardedMemKVStore)(nil)
)

func (m *guardedMemKVStore) Put(_ context.Context, key string, value []byte) error {
	m.data.Store(key, append([]byte(nil), value...))
	return nil
}

func (m *guardedMemKVStore) Get(_ context.Context, key string) ([]byte, error) {
	v, ok := m.data.Load(key)
	if !ok {
		return nil, nil
	}
	return v.([]byte), nil
}

func (m *guardedMemKVStore) Delete(_ context.Context, key string) error {
	m.data.Delete(key)
	return nil
}

func (m *guardedMemKVStore) Scan(_ context.Context, prefix string, fn func(key string, value []byte) error) error {
	var scanErr error
	m.data.Range(func(k, v any) bool {
		key := k.(string)
		if strings.HasPrefix(key, prefix) {
			if err := fn(key, v.([]byte)); err != nil {
				scanErr = err
				return false
			}
		}
		return true
	})
	return scanErr
}

func (m *guardedMemKVStore) List(_ context.Context, prefix string) ([]string, error) {
	var keys []string
	m.data.Range(func(k, _ any) bool {
		key := k.(string)
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
		return true
	})
	sort.Strings(keys)
	return keys, nil
}

func (m *guardedMemKVStore) Exists(_ context.Context, key string) (bool, error) {
	_, ok := m.data.Load(key)
	return ok, nil
}

func (m *guardedMemKVStore) RegisterEntityIndexes(_ string, _ []kvstore.EntityIndex) error {
	return nil
}

func (m *guardedMemKVStore) QueryIndex(_ context.Context, _ string, _ []byte) ([][]byte, error) {
	return nil, nil
}

func (m *guardedMemKVStore) ScanIndex(_ context.Context, _ string, _, _ []byte) (map[string][][]byte, error) {
	return nil, nil
}

func (m *guardedMemKVStore) QueryCompoundIndex(_ context.Context, _ string, _ [][]byte) ([][]byte, error) {
	return nil, nil
}

func (m *guardedMemKVStore) ScanCompoundIndex(_ context.Context, _ string, _ [][]byte, _, _ []byte) (map[string][][]byte, error) {
	return nil, nil
}

// PutIfAbsent implements kvstore.AtomicKVStore.
func (m *guardedMemKVStore) PutIfAbsent(_ context.Context, key string, value []byte) (bool, error) {
	_, loaded := m.data.LoadOrStore(key, append([]byte(nil), value...))
	return !loaded, nil
}

// CompareAndDelete implements kvstore.AtomicKVStore.
func (m *guardedMemKVStore) CompareAndDelete(_ context.Context, key string, expected []byte) (bool, error) {
	// Under m.mu, as a guarded batch is: sync.Map's own CompareAndDelete
	// compares values with ==, which a []byte cannot do.
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.data.Load(key)
	if !ok || !bytes.Equal(current.([]byte), expected) {
		return false, nil
	}
	m.data.Delete(key)
	return true, nil
}

// CompareAndSwap implements kvstore.AtomicKVStore.
func (m *guardedMemKVStore) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.data.Load(key)
	if !ok || !bytes.Equal(current.([]byte), expected) {
		return false, nil
	}
	m.data.Store(key, append([]byte(nil), next...))
	return true, nil
}

// PutAllIfUnchanged implements kvstore.GuardedBatchKVStore in terms of
// PutAllIfAllUnchanged, exactly as the production adapters do.
func (m *guardedMemKVStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return m.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

// PutAllIfAllUnchanged implements kvstore.MultiGuardedBatchKVStore: it
// evaluates every guard and applies every write while holding m.mu, so no
// other operation on this store can observe -- or produce -- a state where
// only some of the writes landed. Guards are evaluated on EXISTENCE first,
// exactly as the production encoding does: a nil Guard.Value requires the
// key to be absent, and a non-nil one requires it to be present AND hold
// exactly that value.
// HasGuardedBatch reports the batch PutAllIfAllUnchanged applies under one
// lock: the identity index refuses a store that does not report it.
func (m *guardedMemKVStore) HasGuardedBatch() bool { return true }

func (m *guardedMemKVStore) PutAllIfAllUnchanged(_ context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, g := range guards {
		v, exists := m.data.Load(g.Key)
		if g.Value == nil {
			if exists {
				return false, nil
			}
			continue
		}
		if !exists || !bytes.Equal(v.([]byte), g.Value) {
			return false, nil
		}
	}
	for _, w := range writes {
		if w.Delete {
			m.data.Delete(w.Key)
			continue
		}
		m.data.Store(w.Key, append([]byte(nil), w.Value...))
	}
	return true, nil
}

// ---------------------------------------------------------------------------
// identityRoutedStore: construction refusals, routing and error paths.
// ---------------------------------------------------------------------------

// errInjected is the fault faultyGuardedStore returns.
var errInjected = errors.New("injected store fault")

// faultyGuardedStore is a guardedMemKVStore that fails chosen operations: a
// List or Scan whose prefix starts with failListPrefix, and every guarded
// batch when failBatch is set. reportGuarded is what HasGuardedBatch reports.
type faultyGuardedStore struct {
	*guardedMemKVStore
	failListPrefix string
	failBatch      bool
	reportGuarded  bool
}

func (f *faultyGuardedStore) failsList(prefix string) bool {
	return f.failListPrefix != "" && strings.HasPrefix(prefix, f.failListPrefix)
}

func (f *faultyGuardedStore) List(ctx context.Context, prefix string) ([]string, error) {
	if f.failsList(prefix) {
		return nil, errInjected
	}
	return f.guardedMemKVStore.List(ctx, prefix)
}

func (f *faultyGuardedStore) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	if f.failsList(prefix) {
		return errInjected
	}
	return f.guardedMemKVStore.Scan(ctx, prefix, fn)
}

func (f *faultyGuardedStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	if f.failBatch {
		return false, errInjected
	}
	return f.guardedMemKVStore.PutAllIfUnchanged(ctx, guardKey, guardValue, writes)
}

func (f *faultyGuardedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if f.failBatch {
		return false, errInjected
	}
	return f.guardedMemKVStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

func (f *faultyGuardedStore) HasGuardedBatch() bool { return f.reportGuarded }

// guardedNotAtomicStore has guarded batches but no compare-and-swap: the
// embedded interface hides guardedMemKVStore's AtomicKVStore methods.
type guardedNotAtomicStore struct {
	kvstore.KVStore
	m *guardedMemKVStore
}

func (g guardedNotAtomicStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return g.m.PutAllIfUnchanged(ctx, guardKey, guardValue, writes)
}

func (g guardedNotAtomicStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return g.m.PutAllIfAllUnchanged(ctx, guards, writes)
}

// newRoutedForTest builds the "acme" routed store over shared.
func newRoutedForTest(t *testing.T, shared kvstore.KVStore) *identityRoutedStore {
	t.Helper()
	s, err := newIdentityRoutedStore(shared, "acme")
	if err != nil {
		t.Fatalf("newIdentityRoutedStore: %v", err)
	}
	return s
}

// idKey is an identity-index key (a claim) as the role store writes it.
const idKey = identityidx.Keyspace + "tenant/role/r1"

func mustGet(t *testing.T, store kvstore.KVStore, key string) []byte {
	t.Helper()
	v, err := store.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return v
}

func assertEmptyKeyError(t *testing.T, err error, field string, index int) {
	t.Helper()
	var ek *kvstore.EmptyKeyError
	if !errors.As(err, &ek) {
		t.Fatalf("err = %v (%T), want *kvstore.EmptyKeyError", err, err)
	}
	if ek.Field != field || ek.Index != index {
		t.Errorf("EmptyKeyError = {%q %d}, want {%q %d}", ek.Field, ek.Index, field, index)
	}
}

func TestRoleSeederAdapter_RefusesSharedStoreWithoutGuardedBatch(t *testing.T) {
	shared := kvstore.NewMemoryKVStore()
	err := (roleSeederAdapter{shared: shared}).ReconcileBuiltInRoles(context.Background(), "acme")
	if !errors.Is(err, errSeederStoreNotAtomic) {
		t.Fatalf("ReconcileBuiltInRoles over a store without guarded batches = %v, want errSeederStoreNotAtomic", err)
	}
	keys, err := shared.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) != 0 {
		t.Errorf("a refused seed wrote %v", keys)
	}
}

func TestRoleSeederAdapter_RefusesSharedStoreWithoutCompareAndSwap(t *testing.T) {
	m := newGuardedMemKVStore()
	shared := guardedNotAtomicStore{KVStore: m, m: m}
	err := (roleSeederAdapter{shared: shared}).ReconcileBuiltInRoles(context.Background(), "acme")
	if !errors.Is(err, errSeederStoreNotAtomic) {
		t.Fatalf("ReconcileBuiltInRoles over a store without compare-and-swap = %v, want errSeederStoreNotAtomic", err)
	}
	keys, _ := m.List(context.Background(), "")
	if len(keys) != 0 {
		t.Errorf("a refused seed wrote %v", keys)
	}
}

func TestRoleSeederAdapter_ReconcileBuiltInRoles_StoreFaultPropagates(t *testing.T) {
	shared := &faultyGuardedStore{guardedMemKVStore: newGuardedMemKVStore(), failBatch: true}
	storeRecord(t, shared, "acme")
	err := (roleSeederAdapter{shared: shared}).ReconcileBuiltInRoles(context.Background(), "acme")
	if err == nil {
		t.Fatal("ReconcileBuiltInRoles over a store whose guarded batches fail returned nil")
	}
	if keys, _ := shared.guardedMemKVStore.List(context.Background(), "system/"+identityidx.Keyspace); len(keys) != 0 {
		t.Errorf("a failed seed left identity claims %v", keys)
	}
}

func TestRoleSeederAdapter_ReconcileBuiltInRoles_AlreadySeededIsIdempotent(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	storeRecord(t, shared, "acme")
	a := roleSeederAdapter{shared: shared}
	if err := a.ReconcileBuiltInRoles(ctx, "acme"); err != nil {
		t.Fatalf("first ReconcileBuiltInRoles: %v", err)
	}
	before, _ := shared.List(ctx, "")
	if err := a.ReconcileBuiltInRoles(ctx, "acme"); err != nil {
		t.Fatalf("second ReconcileBuiltInRoles over seeded roles: %v", err)
	}
	after, _ := shared.List(ctx, "")
	if strings.Join(before, "\n") != strings.Join(after, "\n") {
		t.Errorf("re-seeding changed the key set:\nbefore %v\nafter  %v", before, after)
	}
	assertBuiltInRolesIndexedInSystem(t, shared, "acme")
}

func TestIdentityRoutedStore_PointOpsRouteByKey(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	s := newRoutedForTest(t, shared)

	for key, physical := range map[string]string{
		"roles/r1": "acme/roles/r1",
		idKey:      "system/" + idKey,
	} {
		if err := s.Put(ctx, key, []byte("v")); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
		if got := mustGet(t, shared, physical); string(got) != "v" {
			t.Errorf("Put(%q) stored %q at %q, want \"v\"", key, got, physical)
		}
		if got := mustGet(t, s, key); string(got) != "v" {
			t.Errorf("Get(%q) = %q, want \"v\"", key, got)
		}
		if ok, err := s.Exists(ctx, key); err != nil || !ok {
			t.Errorf("Exists(%q) = %v, %v, want true", key, ok, err)
		}
		if err := s.Delete(ctx, key); err != nil {
			t.Fatalf("Delete(%q): %v", key, err)
		}
		if ok, _ := shared.Exists(ctx, physical); ok {
			t.Errorf("Delete(%q) left %q", key, physical)
		}
	}
}

func TestIdentityRoutedStore_AtomicOpsRouteByKey(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	s := newRoutedForTest(t, shared)

	for key, physical := range map[string]string{
		"roles/r1": "acme/roles/r1",
		idKey:      "system/" + idKey,
	} {
		if ok, err := s.PutIfAbsent(ctx, key, []byte("a")); err != nil || !ok {
			t.Fatalf("PutIfAbsent(%q) = %v, %v, want true", key, ok, err)
		}
		if ok, err := s.PutIfAbsent(ctx, key, []byte("x")); err != nil || ok {
			t.Errorf("second PutIfAbsent(%q) = %v, %v, want false", key, ok, err)
		}
		if ok, err := s.CompareAndSwap(ctx, key, []byte("x"), []byte("b")); err != nil || ok {
			t.Errorf("CompareAndSwap(%q) on a stale value = %v, %v, want false", key, ok, err)
		}
		if ok, err := s.CompareAndSwap(ctx, key, []byte("a"), []byte("b")); err != nil || !ok {
			t.Fatalf("CompareAndSwap(%q) = %v, %v, want true", key, ok, err)
		}
		if got := mustGet(t, shared, physical); string(got) != "b" {
			t.Errorf("%q = %q after CompareAndSwap, want \"b\"", physical, got)
		}
		if ok, err := s.CompareAndDelete(ctx, key, []byte("a")); err != nil || ok {
			t.Errorf("CompareAndDelete(%q) on a stale value = %v, %v, want false", key, ok, err)
		}
		if ok, err := s.CompareAndDelete(ctx, key, []byte("b")); err != nil || !ok {
			t.Fatalf("CompareAndDelete(%q) = %v, %v, want true", key, ok, err)
		}
		if ok, _ := shared.Exists(ctx, physical); ok {
			t.Errorf("CompareAndDelete(%q) left %q", key, physical)
		}
	}
}

// seedRoutedFixture writes a tenant record, a stray identity key in the
// tenant's own namespace (which a spanning listing must not report), a system
// identity key, and another tenant's record.
func seedRoutedFixture(t *testing.T, shared kvstore.KVStore) {
	t.Helper()
	ctx := context.Background()
	for _, k := range []string{
		"acme/roles/r1",
		"acme/" + identityidx.Keyspace + "stray",
		"system/" + idKey,
		"other/roles/r9",
	} {
		if err := shared.Put(ctx, k, []byte(k)); err != nil {
			t.Fatalf("Put(%q): %v", k, err)
		}
	}
}

func TestIdentityRoutedStore_ListRoutesByPrefix(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	seedRoutedFixture(t, shared)
	s := newRoutedForTest(t, shared)

	for _, tc := range []struct {
		prefix string
		want   []string
	}{
		{prefix: identityidx.Keyspace, want: []string{idKey}},
		{prefix: "roles/", want: []string{"roles/r1"}},
		{prefix: "", want: []string{idKey, "roles/r1"}},
		{prefix: kvstore.ReservedPrefixSystem, want: []string{idKey}},
	} {
		got, err := s.List(ctx, tc.prefix)
		if err != nil {
			t.Fatalf("List(%q): %v", tc.prefix, err)
		}
		if strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Errorf("List(%q) = %v, want %v", tc.prefix, got, tc.want)
		}
	}
}

func TestIdentityRoutedStore_ListPropagatesFaults(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, failPrefix, prefix string
	}{
		{name: "tenant namespace", failPrefix: "acme/", prefix: ""},
		{name: "tenant namespace, not spanning", failPrefix: "acme/", prefix: "roles/"},
		{name: "system namespace", failPrefix: "system/", prefix: ""},
		{name: "system namespace, identity prefix", failPrefix: "system/", prefix: identityidx.Keyspace},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := &faultyGuardedStore{guardedMemKVStore: newGuardedMemKVStore(), failListPrefix: tc.failPrefix}
			seedRoutedFixture(t, shared.guardedMemKVStore)
			got, err := newRoutedForTest(t, shared).List(ctx, tc.prefix)
			if !errors.Is(err, errInjected) {
				t.Fatalf("List(%q) err = %v, want the injected fault", tc.prefix, err)
			}
			if got != nil {
				t.Errorf("List(%q) returned %v with its error, want nil", tc.prefix, got)
			}
		})
	}
}

// scanKeys scans prefix and returns the keys visited, in sorted order.
func scanKeys(s kvstore.KVStore, prefix string) ([]string, error) {
	var keys []string
	err := s.Scan(context.Background(), prefix, func(key string, value []byte) error {
		if !bytes.HasSuffix(value, []byte(key)) {
			return errors.New("value of " + key + " is " + string(value))
		}
		keys = append(keys, key)
		return nil
	})
	sort.Strings(keys)
	return keys, err
}

func TestIdentityRoutedStore_ScanRoutesByPrefix(t *testing.T) {
	shared := newGuardedMemKVStore()
	seedRoutedFixture(t, shared)
	s := newRoutedForTest(t, shared)

	for _, tc := range []struct {
		prefix string
		want   []string
	}{
		{prefix: identityidx.Keyspace, want: []string{idKey}},
		{prefix: "roles/", want: []string{"roles/r1"}},
		{prefix: "", want: []string{idKey, "roles/r1"}},
	} {
		got, err := scanKeys(s, tc.prefix)
		if err != nil {
			t.Fatalf("Scan(%q): %v", tc.prefix, err)
		}
		if strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Errorf("Scan(%q) = %v, want %v", tc.prefix, got, tc.want)
		}
	}
}

func TestIdentityRoutedStore_ScanPropagatesFaults(t *testing.T) {
	for _, tc := range []struct {
		name, failPrefix, prefix string
	}{
		{name: "tenant namespace", failPrefix: "acme/", prefix: ""},
		{name: "system namespace", failPrefix: "system/", prefix: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := &faultyGuardedStore{guardedMemKVStore: newGuardedMemKVStore(), failListPrefix: tc.failPrefix}
			seedRoutedFixture(t, shared.guardedMemKVStore)
			if _, err := scanKeys(newRoutedForTest(t, shared), tc.prefix); !errors.Is(err, errInjected) {
				t.Fatalf("Scan(%q) err = %v, want the injected fault", tc.prefix, err)
			}
		})
	}
}

func TestIdentityRoutedStore_ScanStopsOnCallbackError(t *testing.T) {
	shared := newGuardedMemKVStore()
	seedRoutedFixture(t, shared)
	s := newRoutedForTest(t, shared)
	stop := errors.New("stop")
	var visited []string
	err := s.Scan(context.Background(), "", func(key string, _ []byte) error {
		visited = append(visited, key)
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatalf("Scan err = %v, want the callback's error", err)
	}
	if len(visited) != 1 || visited[0] != "roles/r1" {
		t.Errorf("Scan visited %v after the callback failed, want [roles/r1] alone", visited)
	}
}

func TestIdentityRoutedStore_PutAllIfUnchanged(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	s := newRoutedForTest(t, shared)
	writes := []kvstore.KV{{Key: "roles/r1", Value: []byte("role")}, {Key: idKey, Value: []byte("claim")}}

	_, err := s.PutAllIfUnchanged(ctx, "", nil, writes)
	assertEmptyKeyError(t, err, "guard", 0)
	_, err = s.PutAllIfUnchanged(ctx, idKey, nil, []kvstore.KV{writes[0], {Key: ""}})
	assertEmptyKeyError(t, err, "write", 1)
	if keys, _ := shared.List(ctx, ""); len(keys) != 0 {
		t.Fatalf("a refused batch wrote %v", keys)
	}

	ok, err := s.PutAllIfUnchanged(ctx, idKey, nil, writes)
	if err != nil || !ok {
		t.Fatalf("PutAllIfUnchanged = %v, %v, want applied", ok, err)
	}
	if string(mustGet(t, shared, "acme/roles/r1")) != "role" || string(mustGet(t, shared, "system/"+idKey)) != "claim" {
		t.Error("the batch did not write each key to its own namespace")
	}
	// The guard is qualified into the system namespace: the claim now exists
	// there, so an absent-guard batch is refused and changes nothing.
	ok, err = s.PutAllIfUnchanged(ctx, idKey, nil, []kvstore.KV{{Key: "roles/r1", Value: []byte("again")}})
	if err != nil || ok {
		t.Fatalf("PutAllIfUnchanged over a held guard = %v, %v, want not applied", ok, err)
	}
	if string(mustGet(t, shared, "acme/roles/r1")) != "role" {
		t.Error("a refused batch overwrote the record")
	}
}

func TestIdentityRoutedStore_PutAllIfAllUnchanged(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	s := newRoutedForTest(t, shared)
	writes := []kvstore.KV{{Key: "roles/r1", Value: []byte("role")}, {Key: idKey, Value: []byte("claim")}}

	_, err := s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: idKey}, {Key: ""}}, writes)
	assertEmptyKeyError(t, err, "guard", 1)
	_, err = s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: idKey}}, []kvstore.KV{{Key: ""}})
	assertEmptyKeyError(t, err, "write", 0)
	if keys, _ := shared.List(ctx, ""); len(keys) != 0 {
		t.Fatalf("a refused batch wrote %v", keys)
	}

	guards := []kvstore.Guard{{Key: idKey}, {Key: "roles/r1"}}
	ok, err := s.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil || !ok {
		t.Fatalf("PutAllIfAllUnchanged = %v, %v, want applied", ok, err)
	}
	if string(mustGet(t, shared, "acme/roles/r1")) != "role" || string(mustGet(t, shared, "system/"+idKey)) != "claim" {
		t.Error("the batch did not write each key to its own namespace")
	}
	ok, err = s.PutAllIfAllUnchanged(ctx, guards, []kvstore.KV{{Key: "roles/r2", Value: []byte("x")}})
	if err != nil || ok {
		t.Fatalf("PutAllIfAllUnchanged over held guards = %v, %v, want not applied", ok, err)
	}
	if ok, _ := shared.Exists(ctx, "acme/roles/r2"); ok {
		t.Error("a refused batch wrote its record")
	}
}

func TestIdentityRoutedStore_GuardedBatchFaultsPropagate(t *testing.T) {
	ctx := context.Background()
	shared := &faultyGuardedStore{guardedMemKVStore: newGuardedMemKVStore(), failBatch: true}
	s := newRoutedForTest(t, shared)
	writes := []kvstore.KV{{Key: "roles/r1", Value: []byte("role")}}
	if _, err := s.PutAllIfUnchanged(ctx, idKey, nil, writes); !errors.Is(err, errInjected) {
		t.Errorf("PutAllIfUnchanged err = %v, want the injected fault", err)
	}
	if _, err := s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: idKey}}, writes); !errors.Is(err, errInjected) {
		t.Errorf("PutAllIfAllUnchanged err = %v, want the injected fault", err)
	}
}

// unreportedGuardedStore offers the guarded batch by type but has no
// HasGuardedBatch: only the methods of the embedded interface are promoted.
type unreportedGuardedStore struct {
	guardedStoreMethods
}

type guardedStoreMethods interface {
	kvstore.KVStore
	kvstore.AtomicKVStore
	kvstore.MultiGuardedBatchKVStore
}

func TestIdentityRoutedStore_HasGuardedBatchReportsSharedStore(t *testing.T) {
	for _, report := range []bool{true, false} {
		shared := &faultyGuardedStore{guardedMemKVStore: newGuardedMemKVStore(), reportGuarded: report}
		if got := newRoutedForTest(t, shared).HasGuardedBatch(); got != report {
			t.Errorf("HasGuardedBatch over a store reporting %v = %v", report, got)
		}
	}
	if newRoutedForTest(t, unreportedGuardedStore{newGuardedMemKVStore()}).HasGuardedBatch() {
		t.Error("HasGuardedBatch over a store with no reporter = true, want false")
	}
}

// sealBackendOver lets a tenant service keep its records in the guarded
// store the seeder writes through, as the node's tenant service and seeder
// share n.KV.
type sealBackendOver struct{ *guardedMemKVStore }

func (sealBackendOver) Close() error { return nil }

// Get reports an absent key as a seal backend does.
func (b sealBackendOver) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := b.guardedMemKVStore.Get(ctx, key)
	if err == nil && v == nil {
		return nil, seal.ErrSecretNotFound
	}
	return v, err
}

// PutIfAllAbsent is kvstore.FencedCreator as one guarded batch.
func (b sealBackendOver) PutIfAllAbsent(ctx context.Context, key string, data []byte, fences ...string) (bool, error) {
	guards := []kvstore.Guard{{Key: key}}
	for _, f := range fences {
		guards = append(guards, kvstore.Guard{Key: f})
	}
	return b.PutAllIfAllUnchanged(ctx, guards, []kvstore.KV{{Key: key, Value: data}})
}

// assertSeededNothing checks a refused seed left no claim, no per-tenant
// entry and no role record of tenantID.
func assertSeededNothing(t *testing.T, shared kvstore.KVStore, tenantID string) {
	t.Helper()
	assertNoIdentityKeysFor(t, shared, tenantID)
	keys, err := shared.List(context.Background(), tenantID+"/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) != 0 {
		t.Errorf("a refused seed wrote under the tenant namespace: %v", keys)
	}
}

// TestRoleSeederAdapter_RefusesADeletedOrMissingTenant proves the adapter
// seeds nothing for a tenant whose tombstone is present, or whose record is
// absent (Codex round 2 on #2075): the host seeder's two refusals.
func TestRoleSeederAdapter_RefusesADeletedOrMissingTenant(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, kvstore.KVStore)
	}{
		{"tombstone present", func(t *testing.T, shared kvstore.KVStore) {
			storeRecord(t, shared, "acme")
			if err := shared.Put(context.Background(), tenant.TombstonePrefix+"acme", []byte("deleted")); err != nil {
				t.Fatalf("Put tombstone: %v", err)
			}
		}},
		{"no record", func(*testing.T, kvstore.KVStore) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := newGuardedMemKVStore()
			tc.setup(t, shared)
			err := (roleSeederAdapter{shared: shared}).ReconcileBuiltInRoles(context.Background(), "acme")
			var gone *HostRoleSeederError
			if !errors.As(err, &gone) {
				t.Fatalf("ReconcileBuiltInRoles = %v (%T), want *HostRoleSeederError", err, err)
			}
			assertSeededNothing(t, shared, "acme")
		})
	}
}

// interruptingStore runs interrupt once, after the first guarded batch it
// applies, and counts the batches applied after that.
type interruptingStore struct {
	*guardedMemKVStore
	interrupt func()
	fired     bool
	late      int
}

func (s *interruptingStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	applied, err := s.guardedMemKVStore.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil || !applied {
		return applied, err
	}
	if s.fired {
		s.late++
		return applied, err
	}
	s.fired = true
	s.interrupt()
	return applied, err
}

// TestRoleSeederAdapter_FencesEverySeedingWrite proves every seeding write
// is guarded on the tombstone absent and the record this create committed
// (Codex round 2 on #2075): once a delete writes the tombstone, or the
// create is undone (record removed), or the record is replaced, no later
// seeding batch applies, and the seed reports the host seeder's refusal.
func TestRoleSeederAdapter_FencesEverySeedingWrite(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		hit  func(*guardedMemKVStore) error
	}{
		{"tombstone written", func(m *guardedMemKVStore) error {
			return m.Put(ctx, tenant.TombstonePrefix+"acme", []byte("deleted"))
		}},
		{"record removed", func(m *guardedMemKVStore) error {
			return m.Delete(ctx, tenant.MetadataKey("acme"))
		}},
		{"record replaced", func(m *guardedMemKVStore) error {
			return m.Put(ctx, tenant.MetadataKey("acme"), []byte("another create's record"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newGuardedMemKVStore()
			storeRecord(t, m, "acme")
			shared := &interruptingStore{guardedMemKVStore: m}
			shared.interrupt = func() {
				if err := tc.hit(m); err != nil {
					t.Errorf("interrupt: %v", err)
				}
			}
			err := (roleSeederAdapter{shared: shared}).ReconcileBuiltInRoles(ctx, "acme")
			if !shared.fired {
				t.Fatal("no seeding batch applied, so nothing was interrupted")
			}
			var gone *HostRoleSeederError
			if !errors.As(err, &gone) {
				t.Fatalf("ReconcileBuiltInRoles = %v (%T), want *HostRoleSeederError", err, err)
			}
			if shared.late != 0 {
				t.Errorf("%d seeding batches applied after the interruption", shared.late)
			}
		})
	}
}
