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

// Package rbac implements a role-based access control Authorizer that
// resolves permissions through the role service and caches the result
// for efficient repeated authorization checks.
//
// The authorizer enforces three layered rules in this order:
//
//  1. SO deny-list (FIPS 140-3 AS10.03): an identity holding the SO role is
//     denied every cryptographic operation regardless of any explicit grant —
//     the keys:* crypto verbs (sign, verify, encrypt, decrypt, wrap, unwrap,
//     derive), hardware-token key use (piv:use), and any resource whose action
//     names a cryptographic primitive, which covers permissions contributed by
//     a higher layer that this package cannot enumerate (go-quicbaas's
//     attestation:attest among them).
//  2. Permission resolution: the role service returns the union of all
//     permissions granted by the identity's roles (cached per identity).
//     If the requested permission is not in the union, the request is
//     denied.
//  3. System-tenant rule: a permission is admitted only when the
//     identity's TenantID is consistent with the permission's scope and
//     the request's target tenant. ScopeCross permissions require the
//     identity to be in the system tenant; ScopeSelf permissions admit
//     when the identity's tenant equals the target tenant or the
//     identity is in the system tenant.
//
// A permission reserved for a service principal (permission.ReserveFor) is
// refused to every other identity before any of the three, whatever role,
// binding or token scope names it. The principal itself goes through all
// three.
//
// The third rule encodes the canonical platform-admin pattern
// "Admin@system" — an Admin role grant carried
// by an identity in the structurally privileged system tenant.
//
// Scope resolution is tenant-aware when a permission.ScopeResolver is
// installed via WithScopeResolver: a caller-defined permission's scope is
// resolved in the identity's own tenant (per-tenant store -> built-in
// declaration), so two tenants may use the same permission name with
// different scopes without colliding. When no resolver is installed, the
// authorizer consults the built-in process-global scope layer
// (permission.LookupScope) directly. There is no default at the end of
// either chain: a permission with no declared scope is denied.
package rbac

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/impliedgrant"
	"github.com/jeremyhahn/go-qrdb/internal/reservedperm"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	// defaultCacheTTL is the default time-to-live for cached permission sets.
	defaultCacheTTL = 30 * time.Second

	// resolveSyncTimeout bounds the primary linearizable permission resolve
	// when a StaleRead fallback is configured for the tenant, so a transient
	// ReadIndex slowdown fails over to it in well under a second. A healthy
	// ReadIndex answers far faster.
	resolveSyncTimeout = 500 * time.Millisecond
)

// soDeniedActions is the set of resource-specific cryptographic actions
// explicitly denied to the SO role regardless of any permission grants (FIPS
// 140-3 AS10.03). It names the operations whose action verb alone does not
// identify them as cryptographic use: "verify" is ambiguous across families
// (backup:verify and objstore:verify are integrity checks over stored bytes)
// and "use" says nothing on its own, so both are pinned to their resource here.
//
// Defense-in-depth: even if an SO role is erroneously granted these
// permissions — by a hand-authored custom role named "so", or by a role store
// written by an earlier build — the authorizer rejects the request at this
// layer. This table is deliberately INDEPENDENT of the registration-time guard
// in pkg/permission (it classifies the requested resource:action itself rather
// than consulting the duty registry) so that a defect in one mechanism does not
// disable the other. TestSODenyList_AgreesWithPermissionDutyRegistry proves the
// two agree.
var soDeniedActions = map[string]map[string]struct{}{
	"keys": {
		"sign":    {},
		"encrypt": {},
		"decrypt": {},
		"verify":  {},
		"wrap":    {},
		"unwrap":  {},
		"derive":  {},
	},
	"piv": {
		// "use a PIV slot key for cryptographic operations" — keys:sign
		// reached through a smart card. The SO administers PIV slots
		// (piv:read / piv:write / piv:delete) but never uses their keys.
		"use": {},
	},
	"dek": {
		// Rewrap decrypts a ciphertext and re-encrypts it under the tenant's
		// current key: key use, like keys:wrap. dek:encrypt and dek:decrypt
		// are already caught by the resource-independent verbs below.
		"rewrap": {},
	},
	"vlog": {
		// Signing a verifiable log's head is a use of the owner's key, the
		// same duty as keys:sign.
		"sign_head": {},
	},
}

// soDeniedCryptoVerbs is the resource-independent half of the deny-list: action
// verbs that name a cryptographic primitive performed with key material in any
// resource family. It is what makes this layer complete for permissions this
// package cannot enumerate — a higher layer (go-quicbaas, go-xkms) contributes
// its own resources to the shared RBAC vocabulary, and go-quicbaas's
// attestation:attest (extend a PCR, return a signed TPM quote) must be denied
// to the SO without qrdb knowing the resource exists.
//
// The set mirrors permission.cryptoPrimitiveActions and excludes the same
// ambiguous verbs, for the same reasons: "verify" (integrity checks),
// "seal"/"unseal" (the SO's own barrier lifecycle) and "generate" (issuance and
// credential minting) are NOT cryptographic use.
var soDeniedCryptoVerbs = map[string]struct{}{
	"sign":    {},
	"encrypt": {},
	"decrypt": {},
	"wrap":    {},
	"unwrap":  {},
	"derive":  {},
	"kdf":     {},
	"mac":     {},
	"hmac":    {},
	"attest":  {},
	"quote":   {},
}

// isSODenied reports whether the given resource+action combination is a
// cryptographic operation denied to the SO role per FIPS 140-3 AS10.03. Both
// halves are O(1) map lookups: the resource-independent verb set first, then the
// resource-specific table.
func isSODenied(resource, action string) bool {
	if _, denied := soDeniedCryptoVerbs[action]; denied {
		return true
	}
	if actions, ok := soDeniedActions[resource]; ok {
		_, denied := actions[action]
		return denied
	}
	return false
}

// RBACAuthorizer implements auth.Authorizer using role-based access control.
// Permissions are resolved through the role service and cached per identity
// with a configurable TTL.
type RBACAuthorizer struct {
	roles role.RoleServicer
	cache *permissionCache

	// strictSoD enforces strict separation of duties. When true, the Owner
	// convenience role (role.RoleNameOwner) is treated as inert: its grants
	// are stripped from every identity before permission resolution. This is
	// defense-in-depth — even if a role store was bootstrapped under the
	// standard posture and assigned Owner to the admin, a strict (FIPS 140-3
	// / auth.separation_of_duties) authorizer never honors it. The five
	// canonical roles are unaffected.
	strictSoD bool

	// rolesFallback is an optional StaleRead-backed role store consulted
	// when the primary (linearizable SyncRead) role store fails to resolve
	// permissions with a transient error — e.g. the Raft ReadIndex pipeline
	// is not yet warm, or the host is draining and rejects linearizable
	// reads. Role data is replicated before servers start, so a stale read
	// is safe for authorization. This mirrors the user-store fallback in
	// pkg/auth/middleware and keeps control-plane operations (such as Drain)
	// authorizable on a draining node. Nil disables the fallback.
	//
	// The fallback serves the SYSTEM tenant only. qrdbd builds it over a
	// store confined to the system tenant's identity namespace (see
	// cmd/qrdbd's bootRoleSvc), so it cannot hold any other tenant's roles —
	// and resolvePermissionSet never consults it for another tenant: a
	// resolve that misses the primary's budget there is reported as the
	// transient failure it is, not read as "this role grants nothing".
	// Mirrors lookupUser's rule for the user-store fallback.
	//
	// The two grant-voiding controls (the SO deny-list, the strict-SoD Owner
	// strip) need no fallback at all: a system role's identifier is always
	// its canonical, deterministic derivation, which neither control needs
	// the store to compute. See roleIDsHoldSystemRole and stripOwnerRole.
	rolesFallback role.RoleServicer

	// scopes is an optional tenant-aware scope resolver. When non-nil, the
	// authorizer resolves a permission's scope in the identity's own tenant
	// (per-tenant store -> built-in declaration) so that two tenants may use
	// the same permission name with different scopes without colliding. When
	// nil, the authorizer consults only the built-in process-global scope
	// layer via permission.LookupScope. Neither chain ends in a default.
	//
	// SECURITY: when scopes is set and ResolveScope returns an error — most
	// importantly tenant.ErrTenantSealed for a sealed barrier tenant — the
	// request is denied (fail safe). The scope is never defaulted to an
	// admitting value on error.
	scopes permission.ScopeResolver

	// settle is how resolvePermissionSet waits out an election of the role
	// store's shard. A zero field reads as service.DefaultSettlePolicy's.
	settle service.SettlePolicy
}

// Option configures an RBACAuthorizer.
type Option func(*RBACAuthorizer)

// WithCacheTTL sets the time-to-live for cached permission entries.
// The default is 30 seconds.
func WithCacheTTL(ttl time.Duration) Option {
	return func(a *RBACAuthorizer) {
		a.cache = newPermissionCache(ttl)
	}
}

// WithStrictSeparation enables (true) or disables (false) strict separation
// of duties. Default is false (standard posture, Owner role honored). The
// daemon sets this to crypto/fips140.Enabled() || config separation flag.
func WithStrictSeparation(strict bool) Option {
	return func(a *RBACAuthorizer) {
		a.strictSoD = strict
	}
}

// WithRoleServiceFallback installs a StaleRead-backed role store used to
// resolve permissions when the primary linearizable read fails with a
// transient error (ReadIndex not warm, host draining). See the rolesFallback
// field for the safety rationale.
func WithRoleServiceFallback(fallback role.RoleServicer) Option {
	return func(a *RBACAuthorizer) {
		a.rolesFallback = fallback
	}
}

// WithScopeResolver installs a tenant-aware permission.ScopeResolver
// (typically a *permission.TenantScopeStore). When set, Authorize resolves
// each permission's scope in the identity's own tenant rather than from the
// process-global built-in layer, so caller-defined per-tenant permissions
// cannot collide on a shared name. A scope-resolution error fails safe
// (the request is denied). Passing nil leaves the back-compat behavior in
// place.
func WithScopeResolver(resolver permission.ScopeResolver) Option {
	return func(a *RBACAuthorizer) {
		a.scopes = resolver
	}
}

// New creates a new RBACAuthorizer backed by the given role service.
func New(roles role.RoleServicer, opts ...Option) *RBACAuthorizer {
	a := &RBACAuthorizer{
		roles: roles,
		cache: newPermissionCache(defaultCacheTTL),
	}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// holdsSystemRole reports whether identity holds the named system role of its
// own tenant, by role name or by the canonical identifier.
func (a *RBACAuthorizer) holdsSystemRole(ctx context.Context, identity *auth.Identity, roleName string) (bool, error) {
	return a.roleIDsHoldSystemRole(ctx, identity.Roles, identity.TenantID, roleName)
}

// holdsSOWithAdmin reports whether identity holds the SO role and the Admin
// role together, counting both its home-tenant Roles and its own
// RoleBindings for its home tenant (homeBoundRoleIDs). Strict separation of
// duties (docs/SPEC.md, separation-of-duties) forbids such a combined
// principal in every tenant, so Authorize refuses it outright: an account a
// standard posture named both SO and Admin stays unusable after a strict
// restart whichever tenant it lives in, without a boot-time scan of every
// tenant.
//
// The invariant is a property of the principal, not of the call: it reads
// the home-tenant bindings whatever tenant the request targets. Reading only
// the target-scoped bindings (boundRoleIDs) would see none on a request
// against another tenant, and a system identity holding Admin in Roles and
// the system SO by binding would pass there.
//
// It also returns the tenant whose SO and Admin roles are combined: the
// identity's home tenant.
func holdsSOWithAdmin(identity *auth.Identity) (bool, string) {
	// SO and Admin are the built-in roles, matched by their canonical
	// (persisted) IDs only: a tenant may give a custom role the
	// caller-supplied ID "so" or "admin", and holding it holds no built-in
	// role, so the assignment gate's combinations are not refused here.
	home := tenantid.Normalize(identity.TenantID)
	homeBound := homeBoundRoleIDs(identity)
	viaBinding := false
	isSO := hasCanonicalSystemRole(identity.Roles, identity.TenantID, role.RoleNameSO)
	if !isSO && hasCanonicalSystemRole(homeBound, home, role.RoleNameSO) {
		isSO, viaBinding = true, true
	}
	if !isSO {
		return false, ""
	}
	isAdmin := hasCanonicalSystemRole(identity.Roles, identity.TenantID, role.RoleNameAdmin)
	if !isAdmin && hasCanonicalSystemRole(homeBound, home, role.RoleNameAdmin) {
		isAdmin, viaBinding = true, true
	}
	if !isAdmin {
		return false, ""
	}
	if viaBinding {
		return true, home
	}
	return true, identity.TenantID
}

// homeBoundRoleIDs returns the RoleID of every identity.RoleBindings entry
// naming the identity's own (home) tenant, whatever tenant the current
// request targets. It serves the SO/Admin invariant only; permission
// resolution keeps boundRoleIDs, which scopes bindings to the target tenant.
func homeBoundRoleIDs(identity *auth.Identity) []string {
	home := tenantid.Normalize(identity.TenantID)
	var out []string
	for _, b := range identity.RoleBindings {
		if b.TenantID == home {
			out = append(out, b.RoleID)
		}
	}
	return out
}

// roleIDsHoldSystemRole reports whether roleIDs — all belonging to tenantID —
// includes the named system role of tenantID, by role name or by the
// canonical identifier. It is holdsSystemRole's tenant-parameterized core,
// shared with the bound-role SO check in Authorize.
//
// No store lookup is needed: a system role's identifier is always its
// canonical, deterministic derivation (pkg/role.SystemRoleID) — system roles
// are undeletable (kvRoleStore.DeleteRole refuses on System: true) and their
// name is immutable, so no system role is ever persisted under any other
// identifier.
func (a *RBACAuthorizer) roleIDsHoldSystemRole(_ context.Context, roleIDs []string, tenantID, roleName string) (bool, error) {
	canonical := role.SystemRoleID(tenantID, roleName)
	for _, r := range roleIDs {
		if r == roleName || r == canonical {
			return true, nil
		}
	}
	return false, nil
}

// hasCanonicalSystemRole reports whether roleIDs, all belonging to tenantID,
// include the named built-in role of tenantID by its canonical identifier,
// the ID the role store persists it under. Unlike roleIDsHoldSystemRole it
// never matches the bare role name, which a custom role may carry as its ID.
func hasCanonicalSystemRole(roleIDs []string, tenantID, roleName string) bool {
	canonical := role.SystemRoleID(tenantID, roleName)
	for _, r := range roleIDs {
		if r == canonical {
			return true
		}
	}
	return false
}

// boundRoleIDs returns the RoleID of every identity.RoleBindings entry whose
// TenantID equals the request's TARGET tenant — tenant.FromContext(ctx), the
// same resolution Authorize's scope rule already reads for this call — so a
// binding grants its role exactly when the request is operating against the
// tenant the binding names, and contributes nothing otherwise.
//
// It must run against the INCOMING ctx, before any of Authorize's tenant
// rebinds (the home-tenant resolve, the bound-tenant resolve, the Owner
// strip): the target tenant of THIS call and the identity's home tenant can
// differ (a system-tenant caller acting on tenant A), and rebinding first
// would silently answer with the wrong tenant.
//
// A binding may name only its holder's own tenant (user.NormalizeRoleBindings
// refuses any other at write). This enforces the same invariant on the read
// side, whatever the identity's source -- an embedded composer supplies its
// identity directly: a binding counts only when the target is the identity's
// own tenant, so a binding naming any other tenant grants nothing.
//
// Every entry this returns shares the SAME tenant (the target), which is
// what lets callers resolve them together in one tenant context rather than
// per binding.
func boundRoleIDs(ctx context.Context, identity *auth.Identity) []string {
	if len(identity.RoleBindings) == 0 {
		return nil
	}
	target := tenant.FromContext(ctx)
	if target != tenantid.Normalize(identity.TenantID) {
		return nil
	}
	var out []string
	for _, b := range identity.RoleBindings {
		if b.TenantID == target {
			out = append(out, b.RoleID)
		}
	}
	return out
}

// stripOwnerRole removes any entry of roleIDs that denotes tenantID's Owner
// role under strict separation of duties, by name or by its canonical id. It
// is effectiveRoles' former inline logic, parameterized so the SAME
// stripping applies to role ids resolved in ANY tenant: an identity's own
// Roles in its home tenant, or a RoleBinding's RoleID in the tenant the
// binding targets. Resolving the strip only in the identity's home tenant —
// the previous behavior — left a CROSS-TENANT bound Owner grant completely
// unstripped, since the tenant that actually issued it was never consulted.
//
// roleIDs is returned unchanged, with no lookup performed, whenever strict
// SoD is off or roleIDs is empty.
func (a *RBACAuthorizer) stripOwnerRole(_ context.Context, roleIDs []string, tenantID string) ([]string, error) {
	if !a.strictSoD || len(roleIDs) == 0 {
		return roleIDs, nil
	}
	canonical := role.SystemRoleID(tenantID, role.RoleNameOwner)
	out := make([]string, 0, len(roleIDs))
	for _, r := range roleIDs {
		if r == role.RoleNameOwner || r == canonical {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

// effectiveRoles returns the identity's OWN Roles with the Owner convenience
// role removed when strict separation of duties is active (see
// stripOwnerRole). It no longer folds in bound role ids — see
// resolveEffectivePermissions, which resolves an identity's home-tenant
// Roles and any tenant-scoped RoleBindings as TWO SEPARATE permission
// resolutions and unions the results, rather than one combined role-id list.
//
// Combining them into one list and resolving that list in a single tenant
// context was the shape of a real bug: routingRoleService.ResolvePermissions
// resolves every listed role id in ONE tenant (tenant.FromContext(ctx)), and
// kvRoleStore.ResolvePermissions/GetRole return an error — failing the
// ENTIRE call — for any id that does not belong to that tenant's store. A
// combined list containing both the identity's home-tenant role ids and a
// bound role id from a DIFFERENT tenant therefore failed outright whenever
// the two disagreed, denying access a valid binding alone would have
// granted.
func (a *RBACAuthorizer) effectiveRoles(ctx context.Context, identity *auth.Identity) ([]string, error) {
	return a.stripOwnerRole(ctx, identity.Roles, identity.TenantID)
}

// IsSystemTenant reports whether identity is scoped to the structurally
// privileged system tenant. A nil identity is treated as system-scoped:
// the absence of an authenticated identity means the caller is an internal,
// unauthenticated pipeline (platform boot, daemon-internal maintenance),
// which by convention executes with system-tenant privilege — mirroring
// tenant.FromContext's fallback for a context with no bound tenant. A
// non-nil identity delegates to tenantid.IsSystem, the single source of
// truth for the string-level comparison; this function does not re-derive
// that comparison itself.
//
// It lives in this package (rather than pkg/auth, where Identity is
// defined) because pkg/auth cannot import pkg/tenant without closing an
// import cycle through pkg/ceremony; pkg/auth/rbac already depends on both
// and is where the system-tenant rule this predicate encodes is enforced.
func IsSystemTenant(identity *auth.Identity) bool {
	if identity == nil {
		return true
	}
	return tenantid.IsSystem(identity.TenantID)
}

// resolveScope returns the scope governing the given permission for the
// identity's tenant. When a tenant-aware resolver is installed it is
// consulted (fail safe on error); otherwise the built-in process-global
// layer is used. The error is non-nil only when the tenant-aware resolver
// fails — in which case the caller MUST deny.
func (a *RBACAuthorizer) resolveScope(ctx context.Context, identity *auth.Identity, p permission.Permission) (permission.Scope, error) {
	if a.scopes == nil {
		return permission.LookupScope(p)
	}
	return a.scopes.ResolveScope(ctx, identity.TenantID, p)
}

// resolvePermissionSet resolves roleIDs into their union of permissions,
// via the cache when possible, with the same primary/StaleRead-fallback
// pattern Authorize has always used for a single tenant's role ids.
//
// resolveCtx must already be bound to the tenant roleIDs belong to (the
// caller resolves this; ResolvePermissions itself also reads
// tenant.FromContext(resolveCtx) via the routing role service). subject
// and cacheTenantID form the rest of the cache key alongside roleIDs; a
// caller resolving BOUND role ids passes the bound tenant here, which is
// what keeps a bound-role permission set from colliding in the cache with
// the SAME subject's home-tenant set.
func (a *RBACAuthorizer) resolvePermissionSet(resolveCtx context.Context, cacheTenantID, subject string, roleIDs []string) (map[permission.Permission]struct{}, error) {
	if permSet, ok := a.cache.get(cacheTenantID, subject, roleIDs); ok {
		return permSet, nil
	}
	// The fallback is confined to the system tenant (see rolesFallback's doc
	// comment): consulting it for any other tenant's role ids would treat its
	// "not found" as "this role grants nothing", the same bug the user-store
	// fallback had (see lookupUser). useFallback gates both the timeout
	// bound below and the fallback consult after a primary failure.
	useFallback := a.rolesFallback != nil && tenantid.IsSystem(cacheTenantID)
	// Bound the primary linearizable resolve on EVERY tenant, not only when a
	// StaleRead fallback is available for it. A SLOW (not just failed)
	// ReadIndex — cold pipeline, draining host, transient consensus latency —
	// must not block the whole request until an outer deadline the caller may
	// not have set at all; it ends in a *ResolveError wrapping
	// context.DeadlineExceeded — a retryable 503 — instead of a hang (go-qrdb
	// strict-isolation phase 0 review finding BL2, N4). The budget of each
	// attempt depends on whether anything can answer in the primary's place:
	// with a fallback, resolveSyncTimeout fails over to it within a blip, at
	// the cost of a marginally-staler read for the system tenant, which is
	// safe for replicated role data; without one, the attempt's whole bound
	// (service.SettlePolicy's Attempt). Mirrors the auth user-lookup guard,
	// lookupUser.
	//
	// An attempt that fails because the role store's shard is electing a
	// leader or moving it (service.LeadershipTransient) is retried until a
	// leader answers, resolveCtx ends, or the settle budget passes; its error
	// then stands. The user lookup in front of this resolve waits out the
	// same election (lookupUser), so without this a request authenticated
	// through it would be refused here with a 503.
	perms, err := service.SettleLeadership(resolveCtx, a.settle, func(attemptCtx context.Context) ([]permission.Permission, error) {
		return a.resolvePermissionsOnce(attemptCtx, roleIDs, useFallback)
	})
	if err != nil {
		return nil, &ResolveError{Err: err}
	}
	a.cache.set(cacheTenantID, subject, roleIDs, perms)
	permSet := make(map[permission.Permission]struct{}, len(perms))
	for _, p := range perms {
		permSet[p] = struct{}{}
	}
	return permSet, nil
}

// resolvePermissionsOnce makes one bounded primary resolve of roleIDs and,
// when useFallback is set and the primary failed transiently, one fallback
// resolve. On failure it returns the primary's error.
func (a *RBACAuthorizer) resolvePermissionsOnce(resolveCtx context.Context, roleIDs []string, useFallback bool) ([]permission.Permission, error) {
	primaryCtx := resolveCtx
	if useFallback {
		var cancel context.CancelFunc
		primaryCtx, cancel = context.WithTimeout(resolveCtx, resolveSyncTimeout)
		defer cancel()
	}
	perms, err := a.roles.ResolvePermissions(primaryCtx, roleIDs)
	if err != nil {
		// A DEFINITIVE answer from the primary (linearizable) store: the role
		// was deleted (or never existed; also the id-space RoleNotFoundError
		// the tenant-ownership check in kvRoleStore.GetRole answers with for a
		// cross-tenant id), or the request was malformed (an empty role id).
		// Neither is the transient condition the fallback exists for, and
		// retrying it there -- even for the system tenant -- could resurrect
		// a just-revoked grant from a StaleRead replica that has not caught
		// up to the deletion yet. Mirrors lookupUser's treatment of
		// UserNotFoundError: never fall back on a definitive answer, for any
		// tenant.
		var notFound *role.RoleNotFoundError
		var invalidReq *role.ValidationError
		if errors.As(err, &notFound) || errors.As(err, &invalidReq) {
			return nil, err
		}
		// Primary resolution failed or timed out for some OTHER (transient)
		// reason. Retry against the StaleRead-backed fallback when available
		// for THIS tenant — this keeps authorization working when the
		// ReadIndex pipeline is not yet warm or the host is draining (which
		// rejects linearizable reads). Role data is replicated before
		// servers start, so the stale read is safe. Mirrors the user-store
		// fallback. For any other tenant the primary's transient error
		// stands, and the caller gets the retryable failure it describes.
		if !useFallback {
			return nil, err
		}
		fperms, ferr := a.rolesFallback.ResolvePermissions(resolveCtx, roleIDs)
		if ferr != nil {
			return nil, err
		}
		perms = fperms
	}
	return perms, nil
}

// Authorize checks whether the given identity has permission to perform
// the specified action on the resource. It returns nil if the action is
// allowed, auth.ErrUnauthenticated if the identity is nil, or a
// PermissionDeniedError (wrapping auth.ErrUnauthorized) if denied.
//
// The target tenant is derived from the request context via
// tenant.FromContext(ctx). When no tenant is bound to the context, the
// request is treated as targeting the system tenant — daemon-internal
// maintenance flows execute against system by convention.
//
// Authorization decisions follow the layered rules described in the
// package doc:
//   - Reserved permissions: one marked with permission.ReserveFor is refused
//     to every identity but the service principal it is reserved for, before
//     any grant is considered. A stored role that names one gives nothing.
//   - SO deny-list (FIPS 140-3 AS10.03) takes precedence over every other
//     check, including identities holding multiple roles.
//   - Permission resolution: the requested resource:action permission must
//     be in the union of permissions granted by the identity's roles.
//   - System-tenant rule: ScopeCross permissions require
//     identity.TenantID == SystemTenantID; ScopeSelf permissions require
//     identity.TenantID == targetTenantID OR
//     identity.TenantID == SystemTenantID. The system tenant grants
//     cross-tenant scope to whatever roles its members hold. The scope is
//     resolved in the identity's own tenant when a tenant-aware resolver is
//     installed (see WithScopeResolver); a resolver error fails safe.
func (a *RBACAuthorizer) Authorize(ctx context.Context, identity *auth.Identity, resource, action string) error {
	if identity == nil {
		return auth.ErrUnauthenticated
	}

	// A holder certificate (auth.IsHolderIdentity: an officer's or
	// custodian's, marked by its profile OU) is a custody credential, not a
	// login: it reaches only the identity-gated share endpoints, which never
	// come here, and is refused every RBAC permission -- even if it carries
	// roles, or an account with the same name holds them.
	if auth.IsHolderIdentity(identity) {
		return &PermissionDeniedError{
			Resource: resource,
			Action:   action,
			Subject:  identity.Subject,
			Reason:   "share-holder certificates cannot be used to log in",
		}
	}

	// A permission reserved for a service principal is that principal's
	// alone: no role, binding, implied grant, token scope or delegation
	// gives it to another identity, so the refusal comes before any of them
	// is resolved.
	required := permission.Permission(resource + ":" + action)
	reserved, isHolder := reservedperm.Check(identity, required)
	if reserved && !isHolder {
		return &PermissionDeniedError{
			Resource: resource,
			Action:   action,
			Subject:  identity.Subject,
			Reason:   "the permission is reserved for a service principal",
		}
	}

	// Captured BEFORE any tenant rebind below: boundRoleIDs and the
	// permission resolution below both need the call's ORIGINAL target
	// tenant, and every entry boundRoleIDs returns belongs to it.
	target := tenant.FromContext(ctx)
	bound := boundRoleIDs(ctx, identity)

	// Strict separation of duties: a principal holding SO together with
	// Admin is refused every permission, in every tenant, before any grant
	// is considered (see holdsSOWithAdmin).
	if a.strictSoD {
		if combined, conflictTenant := holdsSOWithAdmin(identity); combined {
			// Carry the typed refusal so the transports report
			// SO_ROLE_CONFLICT with its tenant and the SDK's errors.As
			// check holds for a combined caller refused here.
			return &PermissionDeniedError{
				Resource: resource,
				Action:   action,
				Subject:  identity.Subject,
				Reason:   "strict separation of duties: a principal holding the SO role together with Admin is refused",
				Cause:    &auth.SORoleConflictError{TenantID: conflictTenant},
			}
		}
	}

	// SO deny-list check (FIPS 140-3 AS10.03): must precede any other
	// admission so that a malicious or erroneous grant cannot override it.
	// Checked against BOTH sources of role grants — the identity's own
	// Roles in its home tenant, and any RoleBinding scoped to this call's
	// target tenant — so a bound SO grant plus an unrelated crypto grant is
	// denied exactly as a plain SO role already is. Checking only Roles left
	// a bound SO grant free to combine with another tenant-scoped grant and
	// evade the FIPS denial entirely.
	if isSODenied(resource, action) {
		isSO, err := a.holdsSystemRole(ctx, identity, role.RoleNameSO)
		if err != nil {
			return err
		}
		if !isSO && len(bound) > 0 {
			isSO, err = a.roleIDsHoldSystemRole(ctx, bound, target, role.RoleNameSO)
			if err != nil {
				return err
			}
		}
		if isSO {
			return &PermissionDeniedError{
				Resource: resource,
				Action:   action,
				Subject:  identity.Subject,
				Reason:   "SO role explicitly denied from cryptographic operations (FIPS 140-3 AS10.03)",
			}
		}
	}

	// Resolve the identity's effective permissions. Home-tenant Roles and
	// target-tenant-scoped RoleBindings are resolved as TWO SEPARATE calls,
	// each in the tenant its role ids actually belong to, and their
	// permission sets are unioned — never combined into one role-id list
	// and resolved in a single tenant, which fails outright the moment the
	// two tenants disagree (see effectiveRoles' doc comment).
	homeRoles, err := a.effectiveRoles(ctx, identity)
	if err != nil {
		return err
	}
	homeCtx := tenant.WithTenantID(ctx, identity.TenantID)
	permSet, err := a.resolvePermissionSet(homeCtx, identity.TenantID, identity.Subject, homeRoles)
	if err != nil {
		return err
	}
	if len(bound) > 0 {
		strippedBound, serr := a.stripOwnerRole(ctx, bound, target)
		if serr != nil {
			return serr
		}
		if len(strippedBound) > 0 {
			boundCtx := tenant.WithTenantID(ctx, target)
			boundPerms, berr := a.resolvePermissionSet(boundCtx, target, identity.Subject, strippedBound)
			if berr != nil {
				return berr
			}
			merged := make(map[permission.Permission]struct{}, len(permSet)+len(boundPerms))
			for p := range permSet {
				merged[p] = struct{}{}
			}
			for p := range boundPerms {
				merged[p] = struct{}{}
			}
			permSet = merged
		}
	}

	// The grants the identity's ROLE permissions imply (internal/impliedgrant:
	// admin:capabilities to a holder of users:create). Applied here, to the
	// role-resolved set only and before the token scope below is unioned in,
	// so a delegation or platform token, which carries scope and no roles,
	// earns nothing it was not issued; and only to the exact permission
	// requested, which the ABAC layer in front of this authorizer has already
	// evaluated, so an explicit policy denial of it stays final. permSet may
	// be the cache's map: it is copied, never written.
	if implied := impliedgrant.Implied(func(p permission.Permission) bool {
		return permission.Granted(permSet, p)
	}); slices.Contains(implied, permission.Permission(resource+":"+action)) {
		merged := make(map[permission.Permission]struct{}, len(permSet)+1)
		for p := range permSet {
			merged[p] = struct{}{}
		}
		merged[permission.Permission(resource+":"+action)] = struct{}{}
		permSet = merged
	}

	// Union in the identity's pre-resolved scope permissions (platform
	// tokens whose subject has no user record — see
	// auth.Identity.ScopePermissions). Additive only: they can grant, never
	// revoke, and the SO deny-list above already had its say. The set was
	// stamped at token issuance by the same permission vocabulary, so no
	// re-mapping is needed.
	if len(identity.ScopePermissions) > 0 {
		merged := make(map[permission.Permission]struct{}, len(permSet)+len(identity.ScopePermissions))
		for p := range permSet {
			merged[p] = struct{}{}
		}
		for _, p := range identity.ScopePermissions {
			merged[permission.Permission(p)] = struct{}{}
		}
		permSet = merged
	}

	// Strict separation of duties: the SO holds the strict-only
	// SO-exclusive grants (permission.StrictSOGrants, the built-in role
	// reconcile across every tenant), which are the Admin's in the standard
	// posture. Additive, and only for the exact permission requested; the
	// scope gate below still confines a cross-scope one to the system SO.
	//
	// A positive grant matches the built-in SO by its persisted (canonical)
	// ID only, held directly or through a RoleBinding: a tenant may give a
	// custom role the caller-supplied ID "so", and holding it is not
	// holding the SO, so it must not earn an SO-exclusive grant (Codex r2
	// P1 on #1129). The deny-list above keeps the alias: denying more is
	// safe, granting more is not.
	grants := role.StrictSOGrants(a.strictSoD, identity.Roles, identity.TenantID)
	if len(grants) == 0 && len(bound) > 0 {
		grants = role.StrictSOGrants(a.strictSoD, bound, target)
	}
	if slices.Contains(grants, required) {
		merged := make(map[permission.Permission]struct{}, len(permSet)+1)
		for p := range permSet {
			merged[p] = struct{}{}
		}
		merged[required] = struct{}{}
		permSet = merged
	}

	// A wildcard does not include a reserved permission (permission.Expand),
	// so its holder has it only when given it by name.
	granted := permission.Granted(permSet, required)
	if reserved {
		_, granted = permSet[required]
	}
	if !granted {
		return &PermissionDeniedError{
			Resource: resource,
			Action:   action,
			Subject:  identity.Subject,
		}
	}

	// System-tenant rule: gate the permission by scope against the
	// identity's tenant and the request's target tenant. The scope is
	// resolved in the identity's own tenant when a tenant-aware resolver is
	// installed; a resolver error (e.g. a sealed barrier tenant) fails safe.
	targetTenantID := tenant.FromContext(ctx)
	inSystem := IsSystemTenant(identity)
	scope, scopeErr := a.resolveScope(ctx, identity, required)
	if scopeErr != nil {
		return &PermissionDeniedError{
			Resource: resource,
			Action:   action,
			Subject:  identity.Subject,
			Reason:   "scope resolution failed: " + scopeErr.Error(),
		}
	}
	switch scope {
	case permission.ScopeCross:
		if !inSystem {
			return &PermissionDeniedError{
				Resource: resource,
				Action:   action,
				Subject:  identity.Subject,
				Reason:   "cross-scope permission requires system tenant",
			}
		}
		return nil
	case permission.ScopeSelf:
		// No system-tenant lift (owner ruling, 2026-10-01: "the inSystem ||
		// arm ... is deleted under every policy" —
		// docs/multi-tenancy/architecture.md "Strict tenant isolation"). A
		// ScopeSelf permission is now identical in behavior to
		// ScopeSelfStrict; the two scopes remain distinct types pending a
		// follow-on cleanup to fold them into one.
		if identity.TenantID == targetTenantID {
			return nil
		}
		return &PermissionDeniedError{
			Resource: resource,
			Action:   action,
			Subject:  identity.Subject,
			Reason:   "self-scope permission: identity not in target tenant",
		}
	case permission.ScopeTenantOnly:
		// Strictly tenant-local: the system tenant is denied (the platform
		// operator must not hold tenant key material), and the identity's
		// tenant must equal the request's target tenant (no cross-tenant).
		// Unlike ScopeSelf, the system-tenant rule does NOT lift this.
		if inSystem {
			return &PermissionDeniedError{
				Resource: resource,
				Action:   action,
				Subject:  identity.Subject,
				Reason:   "tenant-only permission denied to system tenant",
			}
		}
		if identity.TenantID != targetTenantID {
			return &PermissionDeniedError{
				Resource: resource,
				Action:   action,
				Subject:  identity.Subject,
				Reason:   "tenant-only permission: identity not in target tenant",
			}
		}
		return nil
	case permission.ScopeSelfStrict:
		// Own tenant only, for EVERY identity. Unlike ScopeSelf the
		// system-tenant rule does not lift this, and unlike ScopeTenantOnly
		// the system tenant is not denied outright: it is confined to its own
		// tenant exactly as every other tenant is.
		if identity.TenantID == targetTenantID {
			return nil
		}
		return &PermissionDeniedError{
			Resource: resource,
			Action:   action,
			Subject:  identity.Subject,
			Reason:   "self-strict permission: identity not in target tenant (the system tenant is not lifted)",
		}
	default:
		return &PermissionDeniedError{
			Resource: resource,
			Action:   action,
			Subject:  identity.Subject,
			Reason:   "unknown permission scope",
		}
	}
}

// Invalidate removes the cached permissions for a specific identity,
// forcing a fresh resolution on the next Authorize call.
func (a *RBACAuthorizer) Invalidate(tenantID, subject string) {
	a.cache.invalidate(tenantID, subject)
}

// InvalidateAll clears all cached permission entries.
// InvalidateTenant drops every cached decision of tenantID's subjects. A
// tenant's teardown calls it (go-qrdb#1788).
func (a *RBACAuthorizer) InvalidateTenant(tenantID string) {
	a.cache.invalidateTenant(tenantID)
}

func (a *RBACAuthorizer) InvalidateAll() {
	a.cache.invalidateAll()
}
