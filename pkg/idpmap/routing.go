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

package idpmap

import (
	"context"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// routingMappingService routes every operation to the store of the caller's
// tenant. The mapping keys carry no tenant ID, so this routing is what keeps
// the tenants apart. A sealed tenant fails closed with
// tenant.ErrTenantSealed, because the resolver refuses to resolve its store.
type routingMappingService struct {
	resolver tenant.StoreResolver
	opts     []Option // applied to every per-tenant store
	stores   sync.Map // map[kvstore.KVStore]*kvMappingStore
}

// NewRoutingService returns a MappingServicer that resolves the store of the
// effective tenant of each operation through resolver. opts apply to every
// per-tenant store.
func NewRoutingService(resolver tenant.StoreResolver, opts ...Option) (MappingServicer, error) {
	r, err := newRoutingService(resolver, opts...)
	if err != nil {
		return nil, err
	}
	return r, nil
}

func newRoutingService(resolver tenant.StoreResolver, opts ...Option) (*routingMappingService, error) {
	if resolver == nil {
		return nil, &StoreError{Op: "new_routing", Detail: "store resolver must not be nil"}
	}
	return &routingMappingService{resolver: resolver, opts: append([]Option(nil), opts...)}, nil
}

// storeFor returns the mapping store over tenantID's resolved store.
func (r *routingMappingService) storeFor(ctx context.Context, tenantID string) (*kvMappingStore, error) {
	kv, err := r.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	cacheable := kvstore.UsableAsMapKey(kv)
	if cacheable {
		if cached, ok := r.stores.Load(kv); ok {
			if s, ok := cached.(*kvMappingStore); ok {
				return s, nil
			}
		}
	}
	s, err := newMappingStore(kv, r.opts...)
	if err != nil {
		return nil, err
	}
	if cacheable {
		r.stores.Store(kv, s)
	}
	return s, nil
}

// effectiveStore resolves the tenant an operation acts on and its store.
func (r *routingMappingService) effectiveStore(ctx context.Context, requested, op string) (*kvMappingStore, string, error) {
	eff, err := tenant.EffectiveTenant(ctx, requested, op)
	if err != nil {
		return nil, "", err
	}
	s, err := r.storeFor(ctx, eff)
	if err != nil {
		return nil, "", err
	}
	return s, eff, nil
}

// CreateMapping creates the mapping in the effective tenant's store.
func (r *routingMappingService) CreateMapping(ctx context.Context, req *CreateMappingRequest) (*Mapping, error) {
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	s, eff, err := r.effectiveStore(ctx, req.TenantID, "create identity provider mapping")
	if err != nil {
		return nil, err
	}
	normalized := *req
	normalized.TenantID = eff
	return s.CreateMapping(ctx, &normalized)
}

// GetMapping reads the mapping from the caller's tenant's store.
func (r *routingMappingService) GetMapping(ctx context.Context, id string) (*Mapping, error) {
	s, _, err := r.effectiveStore(ctx, "", "read identity provider mapping")
	if err != nil {
		return nil, err
	}
	return s.GetMapping(ctx, id)
}

// DeleteMapping deletes the mapping from the caller's tenant's store.
func (r *routingMappingService) DeleteMapping(ctx context.Context, id string) error {
	s, _, err := r.effectiveStore(ctx, "", "delete identity provider mapping")
	if err != nil {
		return err
	}
	return s.DeleteMapping(ctx, id)
}

// ListMappings lists the effective tenant's mappings from its store.
func (r *routingMappingService) ListMappings(ctx context.Context, req *ListMappingsRequest) (*ListMappingsResponse, error) {
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	s, eff, err := r.effectiveStore(ctx, req.TenantID, "list identity provider mappings")
	if err != nil {
		return nil, err
	}
	normalized := *req
	normalized.TenantID = eff
	return s.ListMappings(ctx, &normalized)
}
