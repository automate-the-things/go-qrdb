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

package user

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Compile-time interface check.
var _ UserServicer = (*routingUserService)(nil)
var _ CertActivator = (*routingUserService)(nil)
var _ PendingActivator = (*routingUserService)(nil)

// routingUserService is a UserServicer decorator that routes each call to
// the per-tenant kvUserStore backed by the KVStore the StoreResolver
// returns for the request's tenant. For a logical-prefix (or system) tenant
// the resolver returns the shared system KVStore CONFINED to that tenant's
// keyspace, so user records live under "{tenant}/" — the tenant alone,
// because identity is tenant-wide and a user must authenticate whichever
// database a request names. The reserved "__sys:" prefix is not exempt (#41),
// and the tenant segments this store embeds in its own keys are therefore
// redundant with the namespace rather than the thing enforcing isolation. For
// a barrier-isolated tenant the
// resolver returns a KVStore backed by the tenant's own TenantBarrier, so
// the user record is encrypted with the tenant DEK and stored under the
// tenant's "{tenantID}/" namespace — never in the shared store.
//
// SECURITY: when a barrier tenant's barrier is sealed, the resolver returns
// tenant.ErrTenantSealed and the routed call fails closed; there is no
// fallback to the shared store.
//
// Per-tenant kvUserStore instances are cached in a sync.Map keyed by the
// resolved KVStore pointer identity, so repeated calls for the same tenant
// reuse one store instance without locking on the hot path.
//
// Operations that name a user by ID act on the caller's own tenant, the
// tenant bound to the request context: an id another tenant holds is not
// found, whoever asks (docs/multi-tenancy/architecture.md, "Identity routing
// without a global index").
type routingUserService struct {
	resolver tenant.StoreResolver
	idgen    dao.IDGenerator
	opts     []Option // applied to every per-tenant kvUserStore (e.g. audit logger)
	stores   sync.Map // map[kvstore.KVStore]UserServicer: the store every operation uses

	// atomicStores caches the system tenant's CREATE store, built with
	// WithAtomicIdentity. It is separate from stores so that only a create
	// ever pays for, or depends on, the capability probe; see createStoreFor.
	atomicStores sync.Map // map[kvstore.KVStore]UserServicer

	// atomicCapability caches the answer to the ONE runtime probe this
	// router needs: whether the system tenant's resolved store actually
	// supports guarded batches, not merely whether its TYPE says so. It holds
	// capabilityUnknown until a probe returns a definitive answer; see
	// atomicCapable.
	atomicCapability atomic.Int32
}

// NewRoutingService wraps user services with per-tenant store routing. The
// resolver maps a tenant ID to its backing KVStore; idgen is the
// node-unique Snowflake source threaded into each per-tenant kvUserStore.
// Both must be non-nil. Optional Options are applied to every per-tenant
// store the router builds, so cross-cutting concerns like audit logging
// reach barrier-isolated tenants.
func NewRoutingService(resolver tenant.StoreResolver, idgen dao.IDGenerator, opts ...Option) (UserServicer, error) {
	if resolver == nil {
		return nil, &StoreError{Op: "new_routing", Detail: "store resolver must not be nil"}
	}
	if idgen == nil {
		return nil, &StoreError{Op: "new_routing", Detail: "id generator must not be nil"}
	}
	return &routingUserService{
		resolver: resolver,
		idgen:    idgen,
		opts:     slices.Clone(opts),
	}, nil
}

// PendingTTLActive implements PendingTTLGated with the gate the router's
// options install on every per-tenant store (WithPendingTTLGate).
func (r *routingUserService) PendingTTLActive() error {
	var probe kvUserStore
	for _, o := range r.opts {
		o(&probe)
	}
	return probe.PendingTTLActive()
}

// storeFor resolves the backing KVStore for tenantID and returns the
// user store bound to it, caching the store by KVStore identity. It never
// touches consensus beyond what the operation itself does: reads, lookups and
// authorization go through here, and must keep working when no leader is
// available to answer a capability probe.
func (r *routingUserService) storeFor(ctx context.Context, tenantID string) (UserServicer, error) {
	kv, err := r.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return r.storeForKV(kv, &r.stores, r.opts)
}

// createStoreFor is storeFor for the CREATE path: the one operation whose
// store may carry WithAtomicIdentity, and therefore the only one that probes.
// It refuses a tenant that has a deletion record (checkTenantLive).
func (r *routingUserService) createStoreFor(ctx context.Context, tenantID string) (UserServicer, error) {
	kv, err := r.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if err := r.checkTenantLive(ctx, tenantID); err != nil {
		return nil, err
	}
	// Only the SYSTEM tenant's create store is ever offered
	// WithAtomicIdentity — see role.routingRoleService.createStoreFor's
	// identical note; this is its pkg/user sibling. The system tenant's store
	// is where first boot races on several nodes over one deterministic
	// account; every other tenant keeps the sequential path, whose primary
	// record is itself claimed with PutIfAbsent.
	//
	// The type assertion alone is NOT enough (go-qrdb#555 review, round 4):
	// pkg/server/lifecycle's guarded adapter satisfies
	// kvstore.MultiGuardedBatchKVStore whenever a non-nil TransactionServicer
	// exists, which BuildServices wires unconditionally — including for
	// "memory"/"concurrent" state machines, whose engines reject the
	// transaction at RUN TIME. atomicCapable asks the state machine itself, with
	// a genuine no-op guarded proposal, and caches only a definitive answer — see
	// its doc.
	if !tenantid.IsSystem(tenantID) {
		return r.storeForKV(kv, &r.stores, r.opts)
	}
	multi, ok := kv.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		return r.storeForKV(kv, &r.stores, r.opts)
	}
	capable, err := r.atomicCapable(ctx, multi)
	if err != nil {
		return nil, &StoreError{Op: "resolve", Detail: "guarded batch capability probe", Err: err}
	}
	if !capable {
		return r.storeForKV(kv, &r.stores, r.opts)
	}
	return r.storeForKV(kv, &r.atomicStores, append(slices.Clone(r.opts), WithAtomicIdentity()))
}

// checkTenantLive returns a *tenant.TenantDeletedError when tenantID has a
// deletion record: the delete of a tenant writes that record before it removes
// the tenant, and no user is created in the tenant from then on. A resolver
// that is no tenant.TombstoneChecker reports nothing. A failed read is
// returned, so the create fails.
func (r *routingUserService) checkTenantLive(ctx context.Context, tenantID string) error {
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

// storeForKV builds (or returns the one cached in cache) a user store for a
// resolved KVStore with opts.
func (r *routingUserService) storeForKV(kv kvstore.KVStore, cache *sync.Map, opts []Option) (UserServicer, error) {
	// A store whose dynamic type is NOT comparable skips the cache and gets a
	// fresh service. KVStore is an interface and nothing requires its
	// implementations to be comparable, so using such a value as a sync.Map
	// key panics with "hash of unhashable type" before any user operation
	// runs. The cache is an optimization; correctness must not depend on the
	// caller's choice of representation.
	if !kvstore.UsableAsMapKey(kv) {
		return NewStore(kv, r.idgen, opts...)
	}
	if cached, ok := cache.Load(kv); ok {
		return cached.(UserServicer), nil //nolint:errcheck // type assertion on a value this container only ever holds
	}
	svc, err := NewStore(kv, r.idgen, opts...)
	if err != nil {
		return nil, err
	}
	actual, _ := cache.LoadOrStore(kv, svc)
	return actual.(UserServicer), nil //nolint:errcheck // type assertion on a value this container only ever holds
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
func (r *routingUserService) atomicCapable(ctx context.Context, guarded kvstore.MultiGuardedBatchKVStore) (bool, error) {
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

// CreateUser routes on the EFFECTIVE tenant reconciled from the caller's
// authenticated identity and the request's TenantID (see
// tenant.EffectiveTenant). Every caller, the system tenant included (there is
// no system-tenant lift), may only create users in its own tenant; a request
// tenant naming a different tenant is rejected with
// *tenant.CrossTenantDeniedError. An auth-off request runs as the system
// tenant, so it omits TenantID or names "system". The request's TenantID is normalized to the
// effective tenant before the store call so the stored record's tenant is
// authoritative rather than attacker-controlled.
func (r *routingUserService) CreateUser(ctx context.Context, req *CreateUserRequest) (*User, error) {
	requested := ""
	if req != nil {
		requested = req.TenantID
	}
	eff, err := tenant.EffectiveTenant(ctx, requested, "create user")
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
	return svc.CreateUser(ctx, req)
}

// GetUser routes on the caller's own tenant: an id another tenant holds is
// answered with *UserNotFoundError, the system tenant's callers included.
func (r *routingUserService) GetUser(ctx context.Context, id uint64) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.GetUser(ctx, id)
}

// PromoteToSystemUser routes on the caller's own tenant, exactly as GetUser
// does, and satisfies pkg/firstboot's OPTIONAL systemPromoter interface
// (reached by type assertion, not declared on UserServicer) so the
// production, routed servicer -- not just the per-tenant kvUserStore it
// wraps -- can reconcile a pre-existing bootstrap admin's System flag.
//
// Before this method existed, deps.Users.(systemPromoter) failed silently
// for the production servicer (routingUserService embedded no such method),
// so reconcileExistingAdmin's type assertion never matched in a real
// deployment and a pre-#106 admin was never promoted, no matter how many
// times first-boot's idempotent path ran.
func (r *routingUserService) PromoteToSystemUser(ctx context.Context, id uint64) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	promoter, ok := svc.(systemPromoter)
	if !ok {
		// Unreachable in production: storeFor always returns a *kvUserStore,
		// which implements this. Kept as a typed refusal rather than a panic
		// so a future storeFor backend that does not implement promotion
		// fails closed and visibly instead of crashing the caller.
		return nil, &StoreError{Op: "promote_system", Detail: "backing store does not support promotion", Err: ErrStoreNotAtomic}
	}
	return promoter.PromoteToSystemUser(ctx, id)
}

// systemPromoter is the promotion capability a routingUserService's backing
// store must implement for PromoteToSystemUser to route to it. kvUserStore
// satisfies it (system.go); it is declared here, at the routing seam that
// consumes it, rather than exported, since nothing outside this package
// calls through it directly.
type systemPromoter interface {
	PromoteToSystemUser(ctx context.Context, id uint64) (*User, error)
}

// GetUserByUsername routes on the EFFECTIVE tenant reconciled from the
// caller's identity and the explicit tenant argument. Enumeration/read of
// another tenant's users is denied for every caller, the system tenant
// included (*tenant.CrossTenantDeniedError); the effective tenant — never the raw
// argument — is passed to the store lookup.
func (r *routingUserService) GetUserByUsername(ctx context.Context, tenantID, username string) (*User, error) {
	eff, err := tenant.EffectiveTenant(ctx, tenantID, "read user by username")
	if err != nil {
		return nil, err
	}
	svc, err := r.storeFor(ctx, eff)
	if err != nil {
		return nil, err
	}
	return svc.GetUserByUsername(ctx, eff, username)
}

// GetUserByEmail routes on the EFFECTIVE tenant, exactly as GetUserByUsername
// does. The cross-tenant denial matters more here, not less: this is the login
// lookup, so routing a raw tenant argument would let a caller resolve a
// credential holder in a tenant it was never admitted to.
func (r *routingUserService) GetUserByEmail(ctx context.Context, tenantID, email string) (*User, error) {
	eff, err := tenant.EffectiveTenant(ctx, tenantID, "read user by email")
	if err != nil {
		return nil, err
	}
	svc, err := r.storeFor(ctx, eff)
	if err != nil {
		return nil, err
	}
	return svc.GetUserByEmail(ctx, eff, email)
}

// UserByCertThumbprint routes on the context tenant.
//
// The lookup key is a certificate thumbprint resolved through the tenant's
// own cert index, and the tenant is established by the presented certificate
// before this runs (pkg/auth/wiring pins the admin cert to the tenant its OU
// names).
func (r *routingUserService) UserByCertThumbprint(ctx context.Context, thumbprint string) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.UserByCertThumbprint(ctx, thumbprint)
}

// AddCertBinding routes on the caller's own tenant.
func (r *routingUserService) AddCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.AddCertBinding(ctx, userID, thumbprint, notAfterUnix)
}

// ActivateWithCertBinding routes on the caller's own tenant, as
// AddCertBinding does.
func (r *routingUserService) ActivateWithCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	activator, ok := svc.(CertActivator)
	if !ok {
		return nil, &StoreError{Op: "activate_with_cert_binding", Detail: "store", Err: ErrActivationUnsupported}
	}
	return activator.ActivateWithCertBinding(ctx, userID, thumbprint, notAfterUnix)
}

// ActivatePending routes on the caller's own tenant, as
// ActivateWithCertBinding does.
func (r *routingUserService) ActivatePending(ctx context.Context, userID uint64) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	activator, ok := svc.(PendingActivator)
	if !ok {
		return nil, &StoreError{Op: "activate_pending", Detail: "store", Err: ErrActivationUnsupported}
	}
	return activator.ActivatePending(ctx, userID)
}

// DeleteExpiredPending routes to the store of the caller's own tenant,
// under that tenant's isolation, like every other per-user operation.
func (r *routingUserService) DeleteExpiredPending(ctx context.Context, userID uint64, now time.Time) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	expirer, ok := svc.(PendingExpirer)
	if !ok {
		return nil, &StoreError{Op: "delete_expired_pending", Detail: "store", Err: ErrPendingExpiryUnsupported}
	}
	return expirer.DeleteExpiredPending(ctx, userID, now)
}

// ClaimExpiredPending routes to the store of the caller's own tenant,
// under that tenant's isolation, like DeleteExpiredPending.
func (r *routingUserService) ClaimExpiredPending(ctx context.Context, userID uint64, now time.Time) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	expirer, ok := svc.(PendingExpirer)
	if !ok {
		return nil, &StoreError{Op: "claim_expired_pending", Detail: "store", Err: ErrPendingExpiryUnsupported}
	}
	return expirer.ClaimExpiredPending(ctx, userID, now)
}

// ListExpiryClaims routes to the named tenant's store under the caller's
// isolation, exactly like ListUsers.
func (r *routingUserService) ListExpiryClaims(ctx context.Context, tenantID string) ([]uint64, error) {
	eff, err := tenant.EffectiveTenant(ctx, tenantID, "list expiry claims")
	if err != nil {
		return nil, err
	}
	svc, err := r.storeFor(ctx, eff)
	if err != nil {
		return nil, err
	}
	expirer, ok := svc.(PendingExpirer)
	if !ok {
		return nil, &StoreError{Op: "list_expiry_claims", Detail: "store", Err: ErrPendingExpiryUnsupported}
	}
	return expirer.ListExpiryClaims(ctx, eff)
}

// RemoveCertBinding routes on the caller's own tenant, exactly as
// AddCertBinding does. Withdrawal must reach the same store the enrolment
// wrote, or it would report success having removed nothing.
func (r *routingUserService) RemoveCertBinding(ctx context.Context, userID uint64, thumbprint string) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.RemoveCertBinding(ctx, userID, thumbprint)
}

// UpdateUser routes on the caller's own tenant. The request cannot move a
// user between tenants: UpdateUserRequest has no tenant field.
func (r *routingUserService) UpdateUser(ctx context.Context, req *UpdateUserRequest) (*User, error) {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return svc.UpdateUser(ctx, req)
}

// DeleteUser routes on the caller's own tenant, as every by-id method does.
func (r *routingUserService) DeleteUser(ctx context.Context, id uint64) error {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return svc.DeleteUser(ctx, id)
}

// ListUsers routes on the EFFECTIVE tenant reconciled from the caller's
// identity and the request's TenantID. Every caller, the system tenant
// included, may only enumerate its own tenant; a request tenant naming a
// different tenant is rejected with *tenant.CrossTenantDeniedError. The
// request's TenantID filter is normalized to the effective tenant before the store scan.
func (r *routingUserService) ListUsers(ctx context.Context, req *ListUsersRequest) (*ListUsersResponse, error) {
	requested := ""
	if req != nil {
		requested = req.TenantID
	}
	eff, err := tenant.EffectiveTenant(ctx, requested, "list users")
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
	return svc.ListUsers(ctx, req)
}

// EnableUser routes on the caller's own tenant.
func (r *routingUserService) EnableUser(ctx context.Context, id uint64) error {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return svc.EnableUser(ctx, id)
}

// DisableUser routes on the caller's own tenant.
func (r *routingUserService) DisableUser(ctx context.Context, id uint64) error {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return svc.DisableUser(ctx, id)
}

func (r *routingUserService) SuspendUser(ctx context.Context, id uint64) error {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return svc.SuspendUser(ctx, id)
}

func (r *routingUserService) UnsuspendUser(ctx context.Context, id uint64) error {
	svc, err := r.storeFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return svc.UnsuspendUser(ctx, id)
}
