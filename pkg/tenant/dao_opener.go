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
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// OpenDAO opens a GenericDAO for entityType in tenantID's own store.
//
// The store is resolved through resolver on every call, so a tenant that is
// sealed or whose home cannot be reached is refused with an error matching
// ErrTenantSealed, and a deleted one with *TenantDeletedError. No other store
// ever answers for it.
//
// The entity type's tagged and compound indexes are registered with the store
// once per process, tenant and entity type; a later open of the same type
// proposes nothing. The registration is forgotten when the tenant's isolation
// type changes or the tenant is deleted, and the next open registers again. A
// registration that failed is not remembered. A store that keeps no index is
// remembered as such, and the DAO's Find scans it for the same records.
//
// NewStoreResolver's resolver reports those changes from the tenant's
// replicated record, whichever node made them. Over any other StoreResolver a
// registration is remembered for as long as Resolve returns the same store.
//
// OpenDAO checks no permission of a caller: like Resolve, it trusts tenantID.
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
	registry := daoIndexesOf(resolver)

	var (
		store       kvstore.KVStore
		incarnation storeIncarnation
		err         error
	)
	if r, ok := resolver.(*defaultStoreResolver); ok {
		store, incarnation, err = r.resolveIncarnation(ctx, tenantID)
	} else {
		store, err = resolver.Resolve(ctx, tenantID)
	}
	if err != nil {
		var deleted *TenantDeletedError
		if registry != nil && errors.As(err, &deleted) {
			registry.forget(tenantID)
		}
		return nil, fmt.Errorf("tenant: open DAO %q of tenant %q: %w", entityType, tenantID, err)
	}

	// Registering is remembered only for a store that can be told apart from
	// the next one resolved (kvstore.UsableAsMapKey).
	if registry != nil && kvstore.UsableAsMapKey(store) {
		opts = append(slices.Clip(opts), dao.WithIndexRegistrar(
			func(entityType string, indexes []kvstore.EntityIndex) error {
				return registry.register(ctx, daoStore{store, incarnation}, tenantID, entityType, indexes)
			}))
	}
	d, err := dao.New(store, entityType, newEntity, opts...)
	if err != nil {
		return nil, fmt.Errorf("tenant: open DAO %q of tenant %q: %w", entityType, tenantID, err)
	}
	return d, nil
}

// storeIncarnation tells one life of a tenant's store from the next where the
// store value cannot: a shared-store tenant resolves to the same confined
// store after its create was undone and its id reused, or after its isolation
// type changed and changed back.
type storeIncarnation struct {
	created   int64
	isolation IsolationType
	revision  uint64
}

// incarnationOf returns the incarnation info's record describes.
func incarnationOf(info *TenantInfo) storeIncarnation {
	return storeIncarnation{
		created:   info.CreatedAt.UnixNano(),
		isolation: info.EffectiveIsolationType(),
		revision:  info.IsolationRevision,
	}
}

// daoStore is the store a registration was made in.
type daoStore struct {
	store       kvstore.KVStore
	incarnation storeIncarnation
}

// foreignDAOIndexes holds the registry of each StoreResolver this package did
// not construct, for the life of the process.
var foreignDAOIndexes sync.Map // map[StoreResolver]*daoIndexRegistry

// daoIndexesOf returns resolver's registry, or nil when resolver cannot be
// told apart from another one, so nothing can be remembered for it.
func daoIndexesOf(resolver StoreResolver) *daoIndexRegistry {
	if r, ok := resolver.(*defaultStoreResolver); ok {
		return &r.daoIndexes
	}
	if !reflect.ValueOf(resolver).Comparable() {
		return nil
	}
	value, _ := foreignDAOIndexes.LoadOrStore(resolver, &daoIndexRegistry{})
	registry, ok := value.(*daoIndexRegistry)
	if !ok {
		return nil
	}
	return registry
}

// daoIndexRegistry remembers which entity types' indexes are registered in
// which tenant's store. The zero value is ready to use.
type daoIndexRegistry struct {
	mu      sync.Mutex
	tenants map[string]map[string]*daoIndexEntry // tenant id -> entity type
}

// daoIndexEntry is one entity type's registrations in one tenant. turn holds
// one token, taken for as long as the other fields are read or written, the
// registration itself included: concurrent first opens propose once.
type daoIndexEntry struct {
	turn chan struct{}
	at   daoStore
	// done maps a set of definitions to its registration's outcome: nil, or
	// the store's ErrIndexUnsupported refusal.
	done map[string]error
}

// register registers indexes with at.store unless this entity type's same
// definitions are already registered there.
func (r *daoIndexRegistry) register(ctx context.Context, at daoStore, tenantID, entityType string, indexes []kvstore.EntityIndex) error {
	entry := r.entry(tenantID, entityType)
	select {
	case entry.turn <- struct{}{}:
		defer func() { <-entry.turn }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if entry.at != at {
		entry.at, entry.done = at, make(map[string]error)
	}
	key := definitionsKey(indexes)
	if outcome, ok := entry.done[key]; ok {
		return outcome
	}
	err := at.store.RegisterEntityIndexes(entityType, indexes)
	if err == nil || errors.Is(err, kvstore.ErrIndexUnsupported) {
		entry.done[key] = err
	}
	return err
}

// entry returns the entry of entityType in tenantID, adding it when absent.
func (r *daoIndexRegistry) entry(tenantID, entityType string) *daoIndexEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	types := r.tenants[tenantID]
	if types == nil {
		types = make(map[string]*daoIndexEntry)
		if r.tenants == nil {
			r.tenants = make(map[string]map[string]*daoIndexEntry)
		}
		r.tenants[tenantID] = types
	}
	entry := types[entityType]
	if entry == nil {
		entry = &daoIndexEntry{turn: make(chan struct{}, 1)}
		types[entityType] = entry
	}
	return entry
}

// forget drops everything remembered for tenantID.
func (r *daoIndexRegistry) forget(tenantID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.tenants, tenantID)
}

// definitionsKey identifies a set of index definitions, whatever their order:
// dao.New collects them from a map.
func definitionsKey(indexes []kvstore.EntityIndex) string {
	keys := make([]string, len(indexes))
	for i := range indexes {
		keys[i] = fmt.Sprintf("%#v", indexes[i])
	}
	slices.Sort(keys)
	return strings.Join(keys, "\n")
}
