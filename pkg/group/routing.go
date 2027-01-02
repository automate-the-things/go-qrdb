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

package group

import (
	"context"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// routingGroupService routes every group operation to the store of the
// tenant that owns the group, shaped one for one on pkg/role's
// routingRoleService: a dedicated-isolation tenant's groups live inside its
// own barrier, and a sealed tenant's groups fail closed with
// tenant.ErrTenantSealed (the resolver refuses to resolve its store).
type routingGroupService struct {
	resolver tenant.StoreResolver
	opts     []Option // applied to every per-tenant kvGroupStore
	stores   sync.Map // map[kvstore.KVStore]GroupServicer
}

// NewRoutingService returns a GroupServicer that resolves each operation's
// tenant store through resolver. By-id operations work in the caller's own
// tenant, so an id of another tenant's group reports not-found;
// tenant-scoped operations use the effective tenant of the request. opts (role lookup, member revoker) apply to every
// per-tenant store.
func NewRoutingService(resolver tenant.StoreResolver, opts ...Option) (GroupServicer, error) {
	if resolver == nil {
		return nil, &StoreError{Op: "new_routing", Detail: "store resolver must not be nil"}
	}
	return &routingGroupService{
		resolver: resolver,
		opts:     append([]Option(nil), opts...),
	}, nil
}

// storeFor returns the group store over tenantID's resolved store.
func (r *routingGroupService) storeFor(ctx context.Context, tenantID string) (GroupServicer, error) {
	kv, err := r.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if !kvstore.UsableAsMapKey(kv) {
		return NewStore(kv, r.opts...)
	}
	if cached, ok := r.stores.Load(kv); ok {
		return cached.(GroupServicer), nil //nolint:errcheck // the cache only holds GroupServicer
	}
	svc, err := NewStore(kv, r.opts...)
	if err != nil {
		return nil, err
	}
	actual, _ := r.stores.LoadOrStore(kv, svc)
	return actual.(GroupServicer), nil //nolint:errcheck // the cache only holds GroupServicer
}

// checkTenantLive returns a *tenant.TenantDeletedError when tenantID has a
// deletion record: the delete of a tenant writes that record before it removes
// the tenant, and no group is created in the tenant from then on. A resolver
// that is no tenant.TombstoneChecker reports nothing. A failed read is
// returned, so the create fails.
func (r *routingGroupService) checkTenantLive(ctx context.Context, tenantID string) error {
	checker, ok := r.resolver.(tenant.TombstoneChecker)
	if !ok {
		return nil
	}
	deleted, err := checker.TenantTombstoned(ctx, tenantID)
	if err != nil {
		return err
	}
	if deleted {
		return &tenant.TenantDeletedError{TenantID: tenantID}
	}
	return nil
}

// CreateGroup creates the group in the effective tenant's store. A tenant
// that has a deletion record gets no group (checkTenantLive).
func (r *routingGroupService) CreateGroup(ctx context.Context, req *CreateGroupRequest) (*Group, error) {
	requested := ""
	if req != nil {
		requested = req.TenantID
	}
	eff, err := tenant.EffectiveTenant(ctx, requested, "create group")
	if err != nil {
		return nil, err
	}
	svc, err := r.storeFor(ctx, eff)
	if err != nil {
		return nil, err
	}
	if err := r.checkTenantLive(ctx, eff); err != nil {
		return nil, err
	}
	if req != nil {
		normalized := *req
		normalized.TenantID = eff
		req = &normalized
	}
	return svc.CreateGroup(ctx, req)
}

// GetGroup reads the group from the caller's tenant's store.
func (r *routingGroupService) GetGroup(ctx context.Context, id string) (*Group, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.GetGroup(ctx, id)
}

// GetGroupByName reads the effective tenant's group by name.
func (r *routingGroupService) GetGroupByName(ctx context.Context, tenantID, name string) (*Group, error) {
	eff, err := tenant.EffectiveTenant(ctx, tenantID, "read group by name")
	if err != nil {
		return nil, err
	}
	svc, err := r.storeFor(ctx, eff)
	if err != nil {
		return nil, err
	}
	return svc.GetGroupByName(ctx, eff, name)
}

// UpdateGroup updates the group in the caller's tenant's store.
func (r *routingGroupService) UpdateGroup(ctx context.Context, req *UpdateGroupRequest) (*Group, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.UpdateGroup(ctx, req)
}

// ClaimGroup claims the group in the caller's tenant's store.
func (r *routingGroupService) ClaimGroup(ctx context.Context, id, op string, guard func(*Group) error) (*Group, string, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, "", err
	}
	return svc.ClaimGroup(ctx, id, op, guard)
}

// ReleaseClaim releases a claim on the group in the caller's tenant's store.
func (r *routingGroupService) ReleaseClaim(ctx context.Context, id, token string) error {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return svc.ReleaseClaim(ctx, id, token)
}

// DeleteGroup deletes the group from the caller's tenant's store.
func (r *routingGroupService) DeleteGroup(ctx context.Context, id string) error {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return svc.DeleteGroup(ctx, id)
}

// ListGroups lists the effective tenant's groups from its store.
func (r *routingGroupService) ListGroups(ctx context.Context, req *ListGroupsRequest) (*ListGroupsResponse, error) {
	requested := ""
	if req != nil {
		requested = req.TenantID
	}
	eff, err := tenant.EffectiveTenant(ctx, requested, "list groups")
	if err != nil {
		return nil, err
	}
	svc, err := r.storeFor(ctx, eff)
	if err != nil {
		return nil, err
	}
	if req != nil {
		normalized := *req
		normalized.TenantID = eff
		req = &normalized
	}
	return svc.ListGroups(ctx, req)
}
