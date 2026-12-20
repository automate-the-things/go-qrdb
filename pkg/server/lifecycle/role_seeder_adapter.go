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
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/jeremyhahn/go-qrdb/internal/identityidx"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// roleSeederAdapter satisfies tenant.RoleSeeder for a PREFIX tenant by
// building a role.Store scoped to the SAME "{tenantID}/" namespace
// tenant.StoreResolver.sharedFor confines every other prefix-tenant IAM
// read/write to (tenant.IdentityNamespace) -- the exact namespace `roles
// list`/`roles reconcile` read from moments after tenant.CreateTenant
// returns. It cannot simply wrap the already-constructed, non-tenant-routed
// role.RoleServicer (role.NewStore(shared), unnamespaced): that instance's
// own internal tenant-scoped KEYS still live directly on the shared store's
// root, one level of confinement short of where the ROUTED role service
// (built from a StoreResolver, itself built from n.Tenant -- this very
// tenant.CreateTenant call -- which does not exist yet) will later look.
//
// It exists at this composition layer, not in pkg/tenant, because pkg/role
// already imports pkg/tenant (for ReconcileBuiltInRoles's own tenant
// scoping and for tenant.IdentityNamespace), so pkg/tenant cannot import
// pkg/role back.
type roleSeederAdapter struct {
	shared kvstore.KVStore
}

// ReconcileBuiltInRoles implements tenant.RoleSeeder.
//
// The store is wired WithIdentityIndex/WithAtomicIdentity, exactly like
// cmd/qrdbd's own boot-time role stores (bootRoleSvc/roleSvc in
// bootstrapUserRoleStores): a.shared already satisfies
// kvstore.MultiGuardedBatchKVStore (it is built via
// NewGuardedKVStoreAdapter), NewNamespacedKVStore preserves that capability
// on ns, and an identity index built over ns itself is -- by construction,
// not assumption -- the SAME physical store this role store writes to,
// which is WithAtomicIdentity's precondition.
//
// Without this, CreateRole's non-atomic fallback writes the primary record,
// the tenant index, and the name index as three SEPARATE sequential
// proposals with no identity claim at all (recordIdentity is a no-op when
// no identity index is configured). A concurrent caller racing the SAME
// built-in role under the SAME deterministic id -- a node's own
// registerBuiltInRoles, running concurrently on another replica while THIS
// CreateTenant call seeds the tenant it just created -- can then observe
// the primary record by id (CreateRole's own id-uniqueness precheck) before
// the name index exists, verify it is "already seeded" by NAME, find
// nothing, and refuse the whole first-boot run even though the role is (or
// is about to be) seeded correctly. Writing the claim and all three records
// as ONE guarded batch, as firstboot's own stores do, closes that window
// here too, so every caller that can seed a tenant's built-in roles agrees
// on the SAME atomicity guarantee.
//
// The role records live in the tenant's namespace, but the identity claims
// and their per-tenant entries live in the system tenant's, where every
// other claim lives and where DeleteTenant's RemoveTenantClaims lists them
// (Codex round 4 on #2075): an entry under the tenant's own namespace would
// survive the tenant's deletion. identityRoutedStore sends each key to its
// namespace and keeps the claim and the records in ONE guarded batch over
// the shared store, which holds both namespaces.
//
// Every write is fenced as the host role seeder's are (Codex round 2 on
// #2075): each guarded batch also requires the tenant's tombstone absent and
// its metadata record holding the bytes read here. CreateTenant calls this
// after committing the record and while it still holds the create's claim on
// the id, so the record read is this create's own. A delete that writes the
// tombstone, an undone create that removes the record, or any record
// replacing it refuses every seeding write that follows, so no claim, entry
// or role record lands after the tenant's teardown listed them.
func (a roleSeederAdapter) ReconcileBuiltInRoles(ctx context.Context, tenantID string) error {
	if a.shared == nil {
		return &kvstore.NilInnerStoreError{}
	}
	if _, ok := a.shared.(kvstore.MultiGuardedBatchKVStore); !ok {
		return errSeederStoreNotAtomic
	}
	if _, ok := a.shared.(kvstore.AtomicKVStore); !ok {
		return errSeederStoreNotAtomic
	}
	fenced, err := newTenantFencedKVStore(ctx, a.shared, tenantID)
	if err != nil {
		return err
	}
	record, err := a.shared.Get(ctx, tenant.MetadataKey(tenantID))
	if err != nil {
		return err
	}
	if err := fenced.guardRecord(record); err != nil {
		return err
	}
	err = a.reconcile(ctx, fenced, tenantID)
	// The fence's refusal arrives marked not applied and wrapped by the role
	// store; the caller gets the bare *HostRoleSeederError, as from the host
	// seeder.
	var gone *HostRoleSeederError
	if errors.As(err, &gone) {
		return gone
	}
	// The identity index read the tombstone before its claim's batch and
	// refused: nothing was written, and the tenant is gone.
	var deleted *tenant.TenantDeletedError
	if errors.As(err, &deleted) {
		return errTenantGone(tenantID)
	}
	return err
}

// reconcile seeds tenantID's built-in roles through the fenced shared store.
func (a roleSeederAdapter) reconcile(ctx context.Context, fenced kvstore.KVStore, tenantID string) error {
	store, err := newIdentityRoutedStore(fenced, tenantID)
	if err != nil {
		return err
	}
	// The tombstones live in the shared store, as the fence reads them: the
	// index refuses the tenant's claim once it is tombstoned.
	live, err := tenant.NewKVTenantService(livenessReadStore{KVStore: a.shared}, nil)
	if err != nil {
		return err
	}
	idx, err := tenant.NewIdentityIndex(store, live)
	if err != nil {
		return err
	}
	roles, err := role.NewStore(store, role.WithIdentityIndex(idx), role.WithAtomicIdentity())
	if err != nil {
		return err
	}
	_, err = roles.ReconcileBuiltInRoles(ctx, tenantID)
	return err
}

// identityRoutedStore is the role seeder's store for one tenant. A key under
// identityidx.Keyspace (a claim, a per-tenant entry, a teardown
// fence) lives in the system tenant's namespace, where the resolved identity
// index and DeleteTenant's RemoveTenantClaims read it; every other key lives
// in the tenant's namespace. A guarded batch qualifies each key with its own
// namespace and runs as ONE batch on the shared store, so the claim and the
// role records still commit together.
type identityRoutedStore struct {
	// KVStore is the tenant's namespace. It serves the index queries, which
	// name role records only.
	kvstore.KVStore
	tenantAtomic kvstore.AtomicKVStore
	system       kvstore.AtomicKVStore
	shared       kvstore.MultiGuardedBatchKVStore
	tenantPrefix string
	systemPrefix string
}

// errSeederStoreNotAtomic is returned when the shared store cannot run the
// guarded batches and compare-and-swap writes the seeder's claims need.
var errSeederStoreNotAtomic = errors.New("lifecycle: the role seeder's shared store has no guarded batch")

func newIdentityRoutedStore(shared kvstore.KVStore, tenantID string) (*identityRoutedStore, error) {
	tenantPrefix := tenant.IdentityNamespace(tenantID)
	systemPrefix := tenant.IdentityNamespace("")
	tenantNS, err := kvstore.NewNamespacedKVStore(shared, tenantPrefix)
	if err != nil {
		return nil, err
	}
	systemNS, err := kvstore.NewNamespacedKVStore(shared, systemPrefix)
	if err != nil {
		return nil, err
	}
	multi, ok := shared.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		return nil, errSeederStoreNotAtomic
	}
	tenantAtomic, ok := tenantNS.(kvstore.AtomicKVStore)
	if !ok {
		return nil, errSeederStoreNotAtomic
	}
	systemAtomic, ok := systemNS.(kvstore.AtomicKVStore)
	if !ok {
		return nil, errSeederStoreNotAtomic
	}
	return &identityRoutedStore{
		KVStore:      tenantNS,
		tenantAtomic: tenantAtomic,
		system:       systemAtomic,
		shared:       multi,
		tenantPrefix: tenantPrefix,
		systemPrefix: systemPrefix,
	}, nil
}

func isIdentityKey(key string) bool {
	return strings.HasPrefix(key, identityidx.Keyspace)
}

// spansIdentity reports whether a listing of prefix reaches into the identity
// keyspace without being confined to it ("" or "__sys:"): it must read both
// namespaces.
func spansIdentity(prefix string) bool {
	ks := identityidx.Keyspace
	return len(prefix) < len(ks) && ks[:len(prefix)] == prefix
}

func (s *identityRoutedStore) route(key string) kvstore.AtomicKVStore {
	if isIdentityKey(key) {
		return s.system
	}
	return s.tenantAtomic
}

func (s *identityRoutedStore) qualify(key string) string {
	if isIdentityKey(key) {
		return s.systemPrefix + key
	}
	return s.tenantPrefix + key
}

// Put implements kvstore.KVStore.
func (s *identityRoutedStore) Put(ctx context.Context, key string, value []byte) error {
	return s.route(key).Put(ctx, key, value)
}

// Get implements kvstore.KVStore.
func (s *identityRoutedStore) Get(ctx context.Context, key string) ([]byte, error) {
	return s.route(key).Get(ctx, key)
}

// Delete implements kvstore.KVStore.
func (s *identityRoutedStore) Delete(ctx context.Context, key string) error {
	return s.route(key).Delete(ctx, key)
}

// Exists implements kvstore.KVStore.
func (s *identityRoutedStore) Exists(ctx context.Context, key string) (bool, error) {
	return s.route(key).Exists(ctx, key)
}

// List implements kvstore.KVStore. A prefix inside the identity keyspace
// lists the system namespace; one that spans it lists the tenant's keys
// outside it and the system namespace's identity keys.
func (s *identityRoutedStore) List(ctx context.Context, prefix string) ([]string, error) {
	if isIdentityKey(prefix) {
		return s.system.List(ctx, prefix)
	}
	keys, err := s.tenantAtomic.List(ctx, prefix)
	if err != nil || !spansIdentity(prefix) {
		return keys, err
	}
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if !isIdentityKey(k) {
			out = append(out, k)
		}
	}
	identity, err := s.system.List(ctx, identityidx.Keyspace)
	if err != nil {
		return nil, err
	}
	out = append(out, identity...)
	sort.Strings(out)
	return out, nil
}

// Scan implements kvstore.KVStore, routed as List is.
func (s *identityRoutedStore) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	if isIdentityKey(prefix) {
		return s.system.Scan(ctx, prefix, fn)
	}
	if !spansIdentity(prefix) {
		return s.tenantAtomic.Scan(ctx, prefix, fn)
	}
	if err := s.tenantAtomic.Scan(ctx, prefix, func(key string, value []byte) error {
		if isIdentityKey(key) {
			return nil
		}
		return fn(key, value)
	}); err != nil {
		return err
	}
	return s.system.Scan(ctx, identityidx.Keyspace, fn)
}

// PutIfAbsent implements kvstore.AtomicKVStore.
func (s *identityRoutedStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return s.route(key).PutIfAbsent(ctx, key, value)
}

// CompareAndDelete implements kvstore.AtomicKVStore.
func (s *identityRoutedStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return s.route(key).CompareAndDelete(ctx, key, expected)
}

// CompareAndSwap implements kvstore.AtomicKVStore.
func (s *identityRoutedStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return s.route(key).CompareAndSwap(ctx, key, expected, next)
}

func (s *identityRoutedStore) qualifyWrites(writes []kvstore.KV) ([]kvstore.KV, error) {
	out := make([]kvstore.KV, len(writes))
	for i, w := range writes {
		if w.Key == "" {
			return nil, &kvstore.EmptyKeyError{Field: "write", Index: i}
		}
		w.Key = s.qualify(w.Key)
		out[i] = w
	}
	return out, nil
}

// PutAllIfUnchanged implements kvstore.GuardedBatchKVStore as one batch on
// the shared store.
func (s *identityRoutedStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	if guardKey == "" {
		return false, &kvstore.EmptyKeyError{Field: "guard", Index: 0}
	}
	qualified, err := s.qualifyWrites(writes)
	if err != nil {
		return false, err
	}
	return s.shared.PutAllIfUnchanged(ctx, s.qualify(guardKey), guardValue, qualified)
}

// PutAllIfAllUnchanged implements kvstore.MultiGuardedBatchKVStore as one
// batch on the shared store.
func (s *identityRoutedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	qualifiedGuards := make([]kvstore.Guard, len(guards))
	for i, g := range guards {
		if g.Key == "" {
			return false, &kvstore.EmptyKeyError{Field: "guard", Index: i}
		}
		qualifiedGuards[i] = kvstore.Guard{Key: s.qualify(g.Key), Value: g.Value}
	}
	qualified, err := s.qualifyWrites(writes)
	if err != nil {
		return false, err
	}
	return s.shared.PutAllIfAllUnchanged(ctx, qualifiedGuards, qualified)
}

// HasGuardedBatch reports the shared store's guarded batch.
func (s *identityRoutedStore) HasGuardedBatch() bool {
	return kvstore.HasGuardedBatch(s.shared)
}
