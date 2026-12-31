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

package service

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// RoutingUserAuthFactorServiceConfig holds the dependencies for the routed
// user auth-factor service.
type RoutingUserAuthFactorServiceConfig struct {
	// Resolver maps a tenant ID to the KVStore backing that tenant's IAM
	// data. Required.
	Resolver tenant.StoreResolver

	// UserStateUpdater is threaded into every per-tenant service; see
	// UserAuthFactorServiceConfig. May be nil.
	UserStateUpdater UserStateUpdater

	// AuditLogger is threaded into every per-tenant service; see
	// UserAuthFactorServiceConfig. May be nil.
	AuditLogger audit.AuditLogger

	// LegacyStore is the UNCONFINED root store holding records written
	// before factor storage was tenant-routed. When set, the service
	// migrates them into their owning tenants before it serves anything.
	// Nil skips the migration, which is correct only where no such records
	// can exist.
	LegacyStore kvstore.KVStore

	// Logger receives the migration's outcome, including the ERROR line
	// naming each refused record. Defaults to slog.Default().
	Logger *slog.Logger
}

// routingUserAuthFactorService is a UserAuthFactorServicer decorator that
// routes each call to the per-tenant userAuthFactorService backed by the
// KVStore the StoreResolver returns for the request's tenant.
//
// It is the same shape as pkg/user's routingUserService, over the same
// resolver, because auth factors are the same class of data those services
// hold: per-tenant IAM. For a logical-prefix (or system) tenant the resolver
// returns the shared system KVStore CONFINED to "{tenant}/", so a factor's
// records live at "{tenant}/__sys:auth/...". For a dedicated-isolation tenant
// it returns a store backed by that tenant's own TenantBarrier, so the factor
// record — which carries the credential lookup material — is encrypted with
// the tenant's DEK.
//
// SECURITY. This is the whole tenant dimension of factor resolution
// (go-qrdb#393). The lookup key is "__sys:auth/lookup/{type}/{credKeyHex}"
// and carries no tenant of its own, so two tenants presenting the same
// (type, credential) address the same record in whatever store they are
// pointed at. Pointing them at DIFFERENT stores is what separates them; there
// is no second check downstream to catch a call that skips this one. When a
// barrier tenant's barrier is sealed the resolver returns
// tenant.ErrTenantSealed and the routed call fails closed — there is no
// fallback to the shared store.
//
// EVERY CALL IS ROUTED ON THE CONTEXT TENANT, whatever it names. A user id
// and a factor id are both looked up in the caller's own tenant and nowhere
// else, which is the rule pkg/user applies to a user id: another tenant's
// factor id gives auth.FactorNotFoundError, another tenant's user id has no
// factors, and an enrolment is written beside the caller's own users.
// LookupByCredentialKey names neither, and routes on the tenant the login was
// begun under.
//
// Per-tenant services are cached in a sync.Map keyed by the resolved KVStore
// identity, so repeated calls for one tenant reuse one service instance —
// which also preserves the process-local mutex that makes Add, Rotate and
// Remove atomic against each other WITHIN a tenant.
type routingUserAuthFactorService struct {
	resolver tenant.StoreResolver
	users    UserStateUpdater
	audit    audit.AuditLogger
	services sync.Map // map[kvstore.KVStore]*userAuthFactorService

	// legacy, owners, logger, migrated and migrateMu carry the one-shot
	// migration of pre-routing records; see ensureMigrated. owners is nil
	// without a legacy store: nothing else reads it.
	legacy    kvstore.KVStore
	owners    factorOwnerLookup
	logger    *slog.Logger
	migrated  atomic.Bool
	migrateMu sync.Mutex
}

// Compile-time assertions. The router must satisfy every interface the
// per-tenant service does: consumers reach ActiveFactorChecker and
// AttestationRecorder by type assertion on a UserAuthFactorServicer, and an
// assertion that silently stopped matching would turn a fail-closed security
// gate into a skipped one at the call site rather than here.
var (
	_ UserAuthFactorServicer = (*routingUserAuthFactorService)(nil)
	_ ActiveFactorChecker    = (*routingUserAuthFactorService)(nil)
	_ AttestationRecorder    = (*routingUserAuthFactorService)(nil)
	_ auth.FactorStore       = (*routingUserAuthFactorService)(nil)
)

// NewRoutingUserAuthFactorService constructs the tenant-routed M14 user
// auth-factor service. Resolver must be non-nil.
//
// When cfg.LegacyStore is set, the service migrates pre-routing records into
// their owning tenants before it serves anything — see ensureMigrated for why
// that happens at first use rather than here.
func NewRoutingUserAuthFactorService(cfg RoutingUserAuthFactorServiceConfig) (UserAuthFactorServicer, error) {
	if cfg.Resolver == nil {
		return nil, &auth.InvalidFactorError{Reason: "store resolver is required"}
	}
	var owners factorOwnerLookup
	if cfg.LegacyStore != nil {
		index, err := tenant.NewResolvedIdentityIndex(cfg.Resolver)
		if err != nil {
			return nil, &auth.InvalidFactorError{Reason: "identity index: " + err.Error()}
		}
		owners = index
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &routingUserAuthFactorService{
		resolver: cfg.Resolver,
		users:    cfg.UserStateUpdater,
		audit:    cfg.AuditLogger,
		legacy:   cfg.LegacyStore,
		owners:   owners,
		logger:   logger,
	}, nil
}

// ensureMigrated runs the legacy-record migration exactly once, before this
// service answers anything.
//
// It is LAZY, and that is a property of where the store lives rather than a
// preference. The records are read through Raft, and a composition root builds
// its services while the shard is still electing: a linearizable read at
// construction time fails with "not leader, leader unknown" on a node that is
// otherwise perfectly healthy. Running at first use puts the read at a moment
// the store can serve it.
//
// Doing it here, rather than in a second call a composition root makes, is what
// makes the ORDER unrepresentable. Migrating after the surface is already
// serving would strand every already-enrolled credential for as long as the gap
// lasted, and the resulting failure looks like a bad credential rather than a
// migration that has not run yet. No operation on this service can outrun it.
//
// Three outcomes, and only one of them is done:
//
//   - A STORE failure does not consume the attempt and IS returned. The flag
//     stays clear, so a caller that hit an unavailable shard is told so and the
//     next call tries again.
//   - A TERMINAL refusal — unindexed owner, absent owner, unreadable record —
//     consumes the attempt and is NOT returned. Every placeable record was
//     placed, the rest are named at ERROR, and re-running would only re-refuse
//     them.
//   - A TRANSIENT refusal — the owning tenant's store is not reachable from
//     here yet — does NOT consume the attempt and is NOT returned either. The
//     service serves normally, because every other tenant's records were
//     placed and none of this is their business, and the next call re-runs over
//     whatever is left in the legacy keyspace. That keyspace shrinks to the
//     refused records alone, so the repeat is a prefix scan over a handful of
//     keys rather than the original migration. It is not free: the repeat runs
//     under migrateMu, so factor calls serialise behind it for as long as a
//     tenant stays unreachable. That is the price of the resumability promised
//     above, and it is bounded by the residue rather than by the original
//     record count.
//
// The last case is the one that matters most and it is not hypothetical: a
// self-managed barrier tenant is registered SEALED at creation and a node that
// does not host a tenant's barrier has none until key delivery arrives. Marking
// the migration done through either would strand those records for the life of
// the process, and the docs above promise a resumable migration.
func (r *routingUserAuthFactorService) ensureMigrated(ctx context.Context) error {
	if r.legacy == nil || r.migrated.Load() {
		return nil
	}
	r.migrateMu.Lock()
	defer r.migrateMu.Unlock()
	if r.migrated.Load() {
		return nil
	}
	report, err := MigrateFactorsToTenants(ctx, r.legacy, r.resolver, r.owners, r.logger)
	if err != nil {
		var refused *FactorMigrationRefusedError
		if !errors.As(err, &refused) {
			return err
		}
		if report != nil && (report.Migrated > 0 || report.Pruned > 0) {
			r.logReport(report)
		}
		if refused.Transient() {
			r.logger.Warn("auth-factor migration could not reach every owning tenant; the records it could not place stay where they are and it will run again",
				slog.Int("refused", len(refused.Refusals)))
			return nil
		}
		r.logger.Error("auth-factor migration left records behind; they resolve for nobody until an operator places or removes them",
			slog.Int("refused", len(refused.Refusals)))
		r.migrated.Store(true)
		return nil
	}
	if report != nil && (report.Migrated > 0 || report.Pruned > 0) {
		r.logReport(report)
	}
	r.migrated.Store(true)
	return nil
}

// logReport records what one run placed.
func (r *routingUserAuthFactorService) logReport(report *FactorMigrationReport) {
	r.logger.Info("auth-factor records migrated into their owning tenants",
		slog.Int("migrated", report.Migrated), slog.Int("pruned", report.Pruned))
}

// serviceFor resolves the caller's tenant store and returns the per-tenant
// service bound to it.
func (r *routingUserAuthFactorService) serviceFor(ctx context.Context) (*userAuthFactorService, error) {
	if err := r.ensureMigrated(ctx); err != nil {
		return nil, err
	}
	kv, err := r.resolver.Resolve(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return r.serviceForKV(kv)
}

// serviceForKV builds (or returns a cached) per-tenant service for a resolved
// store, caching by store identity exactly as routingUserService does.
//
// A store whose dynamic type is NOT comparable skips the cache: kvstore.KVStore
// is an interface and nothing requires its implementations to be comparable,
// so using such a value as a sync.Map key panics before any factor operation
// runs. The cache is an optimization — but note that skipping it also drops
// the shared mutex, so an uncacheable store serialises mutations only within
// one call. Every store this repository resolves is comparable; the branch
// exists so a caller's representation cannot crash the process.
func (r *routingUserAuthFactorService) serviceForKV(kv kvstore.KVStore) (*userAuthFactorService, error) {
	cfg := UserAuthFactorServiceConfig{KV: kv, UserStateUpdater: r.users, AuditLogger: r.audit}
	if !kvstore.UsableAsMapKey(kv) {
		return newUserAuthFactorService(cfg)
	}
	if cached, ok := r.services.Load(kv); ok {
		return cached.(*userAuthFactorService), nil //nolint:errcheck // type assertion on a value this container only ever holds
	}
	svc, err := newUserAuthFactorService(cfg)
	if err != nil {
		return nil, err
	}
	actual, _ := r.services.LoadOrStore(kv, svc)
	return actual.(*userAuthFactorService), nil //nolint:errcheck // type assertion on a value this container only ever holds
}

// Add routes to the caller's tenant.
func (r *routingUserAuthFactorService) Add(ctx context.Context, userID uint64, factor *auth.AuthFactor) error {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return err
	}
	return svc.Add(ctx, userID, factor)
}

// AddAttested implements AttestationRecorder, routed like Add.
func (r *routingUserAuthFactorService) AddAttested(ctx context.Context, userID uint64, factor *auth.AuthFactor, attestation auth.VerifiedAttestation) error {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return err
	}
	return svc.AddAttested(ctx, userID, factor, attestation)
}

// AddConditional routes to the caller's tenant, exactly as Add does: the factor set the condition is decided on lives beside the factors
// it counts.
func (r *routingUserAuthFactorService) AddConditional(ctx context.Context, userID uint64, factor *auth.AuthFactor, cond auth.FactorAddCondition) (uint64, error) {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return 0, err
	}
	return svc.AddConditional(ctx, userID, factor, cond)
}

// FactorSetVersion routes to the caller's tenant, exactly as List does.
func (r *routingUserAuthFactorService) FactorSetVersion(ctx context.Context, userID uint64) (uint64, error) {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return 0, err
	}
	return svc.FactorSetVersion(ctx, userID)
}

// List routes to the caller's tenant. A user id belonging to another tenant
// has no factors here.
func (r *routingUserAuthFactorService) List(ctx context.Context, userID uint64) ([]*auth.AuthFactor, error) {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return nil, err
	}
	return svc.List(ctx, userID)
}

// ListStrict lists the user's factors strictly in the caller's tenant; see StrictUserAuthFactorLister. A tenant whose store cannot
// be resolved, a sealed one included (tenant.ErrTenantSealed), fails the call:
// it is never answered with an empty list or from another store.
func (r *routingUserAuthFactorService) ListStrict(ctx context.Context, userID uint64) ([]*auth.AuthFactor, error) {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return nil, err
	}
	return svc.ListStrict(ctx, userID)
}

// Get routes to the caller's tenant. A factor id belonging to another tenant
// is not found here, which is the boundary rather than a shortcoming.
func (r *routingUserAuthFactorService) Get(ctx context.Context, factorID string) (*auth.AuthFactor, error) {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return nil, err
	}
	return svc.Get(ctx, factorID)
}

// LookupByCredentialKey routes to the tenant the LOGIN was begun under. This
// is the resolution go-qrdb#393 exists to scope: the credential alone says
// nothing about which tenant is presenting it.
func (r *routingUserAuthFactorService) LookupByCredentialKey(ctx context.Context, t auth.AuthFactorType, key []byte) (*auth.AuthFactor, error) {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return nil, err
	}
	return svc.LookupByCredentialKey(ctx, t, key)
}

// Remove routes to the caller's tenant.
func (r *routingUserAuthFactorService) Remove(ctx context.Context, factorID string, force bool) error {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return err
	}
	return svc.Remove(ctx, factorID, force)
}

// Delete routes to the caller's tenant, exactly as Remove does.
func (r *routingUserAuthFactorService) Delete(ctx context.Context, factorID string, force bool) error {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return err
	}
	return svc.Delete(ctx, factorID, force)
}

// Purge routes to the tenant's factor service.
func (r *routingUserAuthFactorService) Purge(ctx context.Context, userID uint64) (int, error) {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return 0, err
	}
	return svc.Purge(ctx, userID)
}

// Rotate routes to the caller's tenant. Both the old and the new factor live
// in that one store, so the rotation cannot straddle a tenant boundary.
func (r *routingUserAuthFactorService) Rotate(ctx context.Context, oldID string, newFactor *auth.AuthFactor) error {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return err
	}
	return svc.Rotate(ctx, oldID, newFactor)
}

// RotateAttested implements AttestationRecorder, routed to the caller's tenant.
func (r *routingUserAuthFactorService) RotateAttested(ctx context.Context, oldID string, newFactor *auth.AuthFactor, attestation auth.VerifiedAttestation) error {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return err
	}
	return svc.RotateAttested(ctx, oldID, newFactor, attestation)
}

// Relabel routes to the caller's tenant.
func (r *routingUserAuthFactorService) Relabel(ctx context.Context, factorID string, label string) error {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return err
	}
	return svc.Relabel(ctx, factorID, label)
}

// MarkUsed routes to the caller's tenant.
//
// The canonical caller is auth.LoginResolver, which performs this update on a
// DETACHED context so a returning login response cannot cancel it. That
// context is derived with context.WithoutCancel, which keeps the tenant
// binding: derived with context.Background() it would carry none, resolve the
// system tenant, and silently stop recording LastUsedAt for every other
// tenant.
func (r *routingUserAuthFactorService) MarkUsed(ctx context.Context, factorID string, ts time.Time) error {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return err
	}
	return svc.MarkUsed(ctx, factorID, ts)
}

// HasActiveFactor implements ActiveFactorChecker, routed to the caller's
// tenant. It stays fail-closed through the router: a resolver error — a sealed
// barrier above all — is returned, never folded into "no active factor",
// which a security gate would read as a reason to proceed.
func (r *routingUserAuthFactorService) HasActiveFactor(ctx context.Context, userID uint64) (bool, error) {
	svc, err := r.serviceFor(ctx)
	if err != nil {
		return false, err
	}
	return svc.HasActiveFactor(ctx, userID)
}
