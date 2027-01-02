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

package role

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Compile-time interface check.
var _ RoleServicer = (*routingRoleService)(nil)

// routingRoleService is a RoleServicer decorator that routes each call to
// the per-tenant kvRoleStore backed by the KVStore the StoreResolver
// returns for the request's tenant. Prefix/system tenants resolve to the
// shared system KVStore CONFINED to that tenant's keyspace, so role records
// live under "{tenant}/" — the tenant alone, because identity is tenant-wide.
// The reserved "__sys:" prefix is not exempt (#41), and the tenant segments
// this store embeds in its own keys are redundant with the namespace rather
// than what enforces isolation; barrier-isolated tenants resolve to
// a KVStore backed by the tenant's own TenantBarrier, so role records are
// encrypted with the tenant DEK and stored under the tenant's namespace.
//
// SECURITY: a sealed barrier tenant surfaces tenant.ErrTenantSealed from
// the resolver and the routed call fails closed — never falling back to the
// shared store.
//
// Operations that name a role by its ID go to the store of the caller's own
// tenant. An id of another tenant's role is not found there.
type routingRoleService struct {
	resolver tenant.StoreResolver
	opts     []Option // applied to every per-tenant kvRoleStore (e.g. audit logger)
	stores   sync.Map // map[kvstore.KVStore]RoleServicer: the store every operation uses

	// atomicStores caches the system tenant's CREATE store, built with
	// WithAtomicIdentity. It is separate from stores so that only a create
	// ever pays for, or depends on, the capability probe; see createStoreFor.
	atomicStores sync.Map // map[kvstore.KVStore]RoleServicer

	// atomicCapability caches the answer to the ONE runtime probe this
	// router needs: whether the system tenant's resolved store actually
	// supports guarded batches, not merely whether its TYPE says so. It holds
	// capabilityUnknown until a probe returns a definitive answer; see
	// atomicCapable.
	atomicCapability atomic.Int32
}

// NewRoutingService wraps role services with per-tenant store routing. The
// resolver maps a tenant ID to its backing KVStore and must not be nil.
// Optional Options are applied to every per-tenant store the router builds,
// so cross-cutting concerns like audit logging reach barrier-isolated tenants.
func NewRoutingService(resolver tenant.StoreResolver, opts ...Option) (RoleServicer, error) {
	if resolver == nil {
		return nil, &StoreError{Op: "new_routing", Detail: "store resolver must not be nil"}
	}
	return &routingRoleService{resolver: resolver, opts: slices.Clone(opts)}, nil
}

// storeFor resolves the backing KVStore for tenantID and returns the
// role store bound to it, caching the store by KVStore identity. It never
// touches consensus beyond what the operation itself does: reads, lookups and
// authorization go through here, and must keep working when no leader is
// available to answer a capability probe.
func (r *routingRoleService) storeFor(ctx context.Context, tenantID string) (RoleServicer, error) {
	kv, err := r.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return r.storeForKV(kv, &r.stores, r.opts)
}

// createStoreFor is storeFor for the CREATE path: the one operation whose
// store may carry WithAtomicIdentity, and therefore the only one that probes.
// It refuses a tenant that has a deletion record (checkTenantLive).
func (r *routingRoleService) createStoreFor(ctx context.Context, tenantID string) (RoleServicer, error) {
	kv, err := r.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if err := r.checkTenantLive(ctx, tenantID); err != nil {
		return nil, err
	}
	// Only the system tenant's store is built WithAtomicIdentity, the option
	// that fails a create whose store cannot commit it as one batch. Every
	// other tenant's store commits its create as one batch where the store
	// has guarded batches (createRoleBatch), and writes in sequence where it
	// has none.
	//
	// Capability is still checked, not assumed: an embedder whose system
	// tenant store does not implement kvstore.MultiGuardedBatchKVStore
	// (a non-transactional backend) keeps the sequential path rather than
	// failing construction outright. Unlike cmd/qrdbd's single, fixed state
	// machine — where the owner ruled "fail closed, no silent fallback"
	// because one deployment either can or cannot back the guarantee at
	// all — this router serves potentially many heterogeneous per-tenant
	// backends from ONE process, and a single tenant's backend lacking the
	// capability must not make role/user creation impossible for every
	// OTHER tenant.
	//
	// The type assertion alone is NOT enough (go-qrdb#555 review, round 4):
	// pkg/server/lifecycle's guarded adapter satisfies
	// kvstore.MultiGuardedBatchKVStore whenever a non-nil TransactionServicer
	// exists, which BuildServices wires unconditionally — including for
	// "memory"/"concurrent" state machines, whose engines reject the
	// transaction at RUN TIME. Trusting the type there would enable atomic
	// identity for a state machine that cannot honour it, and the first
	// role create would hard-fail instead of falling back. atomicCapable
	// asks the state machine itself, with a genuine no-op guarded proposal,
	// and caches only a definitive answer — see its doc.
	if !tenantid.IsSystem(tenantID) {
		return r.storeForKV(kv, &r.stores, r.opts)
	}
	multi, ok := kv.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		return r.storeForKV(kv, &r.stores, r.opts)
	}
	capable, err := r.atomicCapable(ctx, multi)
	if err != nil {
		return nil, newStoreError("resolve", "guarded batch capability probe", err)
	}
	if !capable {
		return r.storeForKV(kv, &r.stores, r.opts)
	}
	return r.storeForKV(kv, &r.atomicStores, append(slices.Clone(r.opts), WithAtomicIdentity()))
}

// checkTenantLive returns a *tenant.TenantDeletedError when tenantID has a
// deletion record: the delete of a tenant writes that record before it removes
// the tenant, and no role is created in the tenant from then on. A resolver
// that is no tenant.TombstoneChecker reports nothing. A failed read is
// returned, so the create fails.
func (r *routingRoleService) checkTenantLive(ctx context.Context, tenantID string) error {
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

// storeForKV builds (or returns the one cached in cache) a role store for a
// resolved KVStore with opts.
func (r *routingRoleService) storeForKV(kv kvstore.KVStore, cache *sync.Map, opts []Option) (RoleServicer, error) {
	// Non-comparable stores skip the cache — see the equivalent note in
	// user.routingUserService.storeForKV. Using such a value as a sync.Map
	// key panics before any role operation runs.
	if !kvstore.UsableAsMapKey(kv) {
		return NewStore(kv, opts...)
	}
	if cached, ok := cache.Load(kv); ok {
		return cached.(RoleServicer), nil //nolint:errcheck // type assertion on a value this container only ever holds
	}
	svc, err := NewStore(kv, opts...)
	if err != nil {
		return nil, err
	}
	actual, _ := cache.LoadOrStore(kv, svc)
	return actual.(RoleServicer), nil //nolint:errcheck // type assertion on a value this container only ever holds
}

// Values of atomicCapability.
const (
	capabilityUnknown int32 = iota
	capabilityPresent
	capabilityAbsent
)

// atomicCapable reports whether guarded can honour the atomic identity batch,
// not merely whether its TYPE offers it. Every guarded adapter in this
// codebase satisfies kvstore.MultiGuardedBatchKVStore whenever a transaction
// plane exists — unconditionally for pkg/server/lifecycle's composition — but
// the "memory" and "concurrent" state machines refuse a transaction at apply
// time, so the type alone would enable atomic identity on a node that cannot
// honour it and the first create would fail instead of taking the sequential
// path.
//
// The probe is kvstore.ProbeGuardedBatch, and ONLY its definitive answers are
// cached, for the router's lifetime: the system tenant's resolved store and
// the state machine behind it do not change while the process runs. An
// inconclusive probe — no leader yet, a cancelled ctx — is returned as an
// error and NOT cached. Reading it as "incapable" would put the system tenant
// on the sequential path for the life of the process, silently reopening the
// multi-node first-boot race the atomic path exists to close; failing the one
// operation is the honest answer, and the condition that made the probe
// inconclusive would have failed that operation anyway.
func (r *routingRoleService) atomicCapable(ctx context.Context, guarded kvstore.MultiGuardedBatchKVStore) (bool, error) {
	if state := r.atomicCapability.Load(); state != capabilityUnknown {
		return state == capabilityPresent, nil
	}
	capable, err := kvstore.ProbeGuardedBatch(ctx, guarded)
	if err != nil {
		return false, err
	}
	state := capabilityAbsent
	if capable {
		state = capabilityPresent
	}
	r.atomicCapability.CompareAndSwap(capabilityUnknown, state)
	return capable, nil
}

// CreateRole routes on the EFFECTIVE tenant reconciled from the caller's
// authenticated identity and the request's TenantID (see
// tenant.EffectiveTenant). A normal tenant caller may only create roles in its
// own tenant; a request tenant naming a different tenant is rejected with
// *tenant.CrossTenantDeniedError. The request's TenantID is normalized to the
// effective tenant before the store call so the stored record's tenant is
// authoritative rather than attacker-controlled.
func (r *routingRoleService) CreateRole(ctx context.Context, req *CreateRoleRequest) (*Role, error) {
	requested := ""
	if req != nil {
		requested = req.TenantID
	}
	eff, err := tenant.EffectiveTenant(ctx, requested, "create role")
	if err != nil {
		return nil, err
	}
	svc, err := r.createStoreFor(ctx, eff)
	if err != nil {
		return nil, err
	}
	if req != nil {
		normalized := *req
		normalized.TenantID = eff
		req = &normalized
	}
	return svc.CreateRole(ctx, req)
}

// GetRole looks the id up in the caller's own tenant.
func (r *routingRoleService) GetRole(ctx context.Context, id string) (*Role, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.GetRole(ctx, id)
}

// GetRoleByName routes on the EFFECTIVE tenant reconciled from the caller's
// identity and the explicit tenant argument. Read of another tenant's role is
// denied for a normal tenant caller (*tenant.CrossTenantDeniedError); the
// effective tenant — never the raw argument — is passed to the store lookup.
func (r *routingRoleService) GetRoleByName(ctx context.Context, tenantID, name string) (*Role, error) {
	eff, err := tenant.EffectiveTenant(ctx, tenantID, "read role by name")
	if err != nil {
		return nil, err
	}
	svc, err := r.storeFor(ctx, eff)
	if err != nil {
		return nil, err
	}
	return svc.GetRoleByName(ctx, eff, name)
}

// RepairIndexes routes kvRoleStore.RepairIndexes to the store CreateRole
// would write r's tenant through, so the repair uses the same atomic or
// claim semantics as the create that left the indexes missing.
func (r *routingRoleService) RepairIndexes(ctx context.Context, role *Role) error {
	if role == nil {
		return &ValidationError{Field: "role", Reason: "must not be nil"}
	}
	eff, err := tenant.EffectiveTenant(ctx, role.TenantID, "repair role indexes")
	if err != nil {
		return err
	}
	svc, err := r.createStoreFor(ctx, eff)
	if err != nil {
		return err
	}
	kv, ok := svc.(*kvRoleStore)
	if !ok {
		return &StoreError{Op: "repair_indexes", Detail: "routed role store cannot repair indexes"}
	}
	normalized := *role
	normalized.TenantID = eff
	return kv.RepairIndexes(ctx, &normalized)
}

// UpdateRole looks the request's role id up in the caller's own tenant.
// UpdateRoleRequest has no tenant field, so an update cannot move a role
// between tenants.
func (r *routingRoleService) UpdateRole(ctx context.Context, req *UpdateRoleRequest) (*Role, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.UpdateRole(ctx, req)
}

// DeleteRole looks the id up in the caller's own tenant. The store removes the
// primary record last, so a not-found answer means the role is gone.
func (r *routingRoleService) DeleteRole(ctx context.Context, id string) error {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return svc.DeleteRole(ctx, id)
}

// ListRoles routes on the EFFECTIVE tenant reconciled from the caller's
// identity and the request's TenantID. A normal tenant caller may only
// enumerate its own tenant; a request tenant naming a different tenant is
// rejected with *tenant.CrossTenantDeniedError. The request's TenantID filter
// is normalized to the effective tenant before the store scan.
func (r *routingRoleService) ListRoles(ctx context.Context, req *ListRolesRequest) (*ListRolesResponse, error) {
	requested := ""
	if req != nil {
		requested = req.TenantID
	}
	eff, err := tenant.EffectiveTenant(ctx, requested, "list roles")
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
	return svc.ListRoles(ctx, req)
}

// ResolvePermissions routes on the context tenant, deliberately, and never
// on a tenant a request names.
//
// It resolves the CALLER's own role bindings during authorization. Those
// bindings were read from the caller's own user record in the caller's own
// tenant, so the roles they name belong to that tenant; resolving them
// anywhere else would let a binding that named another tenant's role import
// that role's permissions.
func (r *routingRoleService) ResolvePermissions(ctx context.Context, roleIDs []string) ([]permission.Permission, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.ResolvePermissions(ctx, roleIDs)
}
