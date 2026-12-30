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

// Package middleware provides authentication and authorization middleware
// for gRPC interceptors and REST HTTP handlers. It chains pluggable
// authenticators, enriches identities from the user store, and enforces
// permission-based authorization using map-based dispatch.
package middleware

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/initproof"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// AuthMiddleware chains authenticators and an authorizer to enforce
// access control on gRPC and REST endpoints. It optionally enriches
// identities from the user store and logs authorization decisions to
// an audit logger.
type AuthMiddleware struct {
	authenticators []auth.Authenticator

	// methods is this middleware's permitted-method vocabulary: the built-in
	// tokens plus the canonical Name() of every authenticator in its chain,
	// fixed at New. See IsAuthMethod.
	methods       map[string]struct{}
	authorizer    auth.Authorizer
	users         user.UserServicer
	groups        GroupResolver
	usersFallback user.UserServicer
	audit         audit.Logger

	// roles is the role store every authenticated identity's TenantOwner is
	// decided against, per request (role.IsTenantOwner). Without one the
	// middleware cannot decide it and refuses every request
	// (TenantOwnerUnresolvedError) rather than admit one as "not owner".
	roles role.NameResolver

	// rolesFallback is the optional StaleRead-backed role store a failed
	// TenantOwner read of the SYSTEM tenant is retried against (see
	// tenantOwner). Nil disables the retry.
	rolesFallback role.NameResolver

	// certTargets is the certificate target guard users:add_cert_binding is
	// held to (AuthorizeCertBindingTarget). Optional: without it such a write
	// is refused.
	certTargets CertTargetGuard

	// auditFailure is what authorize() does when m.audit cannot record a
	// decision. Its ZERO VALUE is audit.FailClosed, so an AuthMiddleware built
	// without WithAuditFailurePolicy refuses rather than grants -- see
	// audit.FailClosed for why the security posture is the zero value.
	//
	// It is the SAME value the security-officer gate reads (go-qrdb#445): one
	// operator lever, auth.audit_failure_policy, governs both assertions.
	auditFailure audit.FailurePolicy

	// peerAttestation, when non-nil, is the attested-caller gate
	// (go-qrdb#278): for its gated permissions, a request RBAC granted is
	// admitted only when the peer's measured state is currently acceptable.
	peerAttestation *PeerAttestationGate

	// peerStanding, when non-nil, holds which peers are without standing. Such
	// a peer may call only what openVerbs names, each up to its limit
	// (WithPeerStanding).
	peerStanding *peerstanding.Registry
	openVerbs    *ratelimit.Registry

	// bindingPolicy is the fleet-wide mTLS enrolment posture
	// (auth.mtls_binding_policy, go-qrdb#517). Its zero value is
	// auth.MTLSBindingEnrolled -- the behaviour before the setting existed.
	bindingPolicy auth.MTLSBindingPolicy

	// strictSeparation is the strict separation-of-duties posture
	// (auth.separation_of_duties, forced on under FIPS 140-3 mode). Only under
	// it is a tenant's so role granted and revoked by that tenant's SO alone
	// (authorizeSORoleChange); its zero value is the standard posture.
	strictSeparation bool

	// pendingAdmins holds the first admin each tenant was onboarded with
	// before its identity records could be written; the trust-on-first-init
	// window of a tenant barrier admits only that admin's certificate (see
	// checkFirstInitCertificate). Nil reads as "no tenant has one".
	pendingAdmins PendingTenantAdmins

	// pendingCompleter writes a tenant's pending first admin when that
	// admin's first request arrives before onboarding has (see
	// WithPendingAdminCompleter). Nil leaves the record to onboarding.
	pendingCompleter PendingAdminCompleter

	// firstAdminPins holds the first admin each tenant barrier was pinned to
	// at onboarding, which the window admits once the pending record is
	// consumed (see firstInitAdmin). Nil reads as "no barrier has one".
	firstAdminPins FirstAdminPins

	// tenants is the tenant record store every non-system identity's tenant
	// Status is read from, per request (checkTenantActive). Nil enforces no
	// tenant status.
	tenants TenantStatusReader

	// isolation resolves a target tenant's effective isolation policy for
	// AuthorizeCrossTenantRead, uncached: a cross read reaches only an
	// operator-access tenant. Nil refuses every cross read (fail closed).
	isolation IsolationPolicyReader

	// initChallenges holds the tenant barrier init nonces this node issued
	// and has not yet seen completed (BeginTenantBarrierInit). New supplies
	// one on the real clock when WithInitChallengeBook did not.
	initChallenges *initproof.Book

	// revocation gates the ON-BEHALF forwarding path, which bypasses the
	// authenticator chain entirely and therefore does not inherit the mTLS
	// authenticator's own revocation check. Nil means revocation is not
	// enforced, matching the authenticator.
	revocation auth.RevocationChecker

	// issuerVerifier gates the ON-BEHALF forwarding path the same way: it
	// bypasses the authenticator chain, so it does not inherit the mTLS
	// authenticator's own issuer-tenant binding check either. Nil means the
	// on-behalf path only checks that the peer certificate carries a
	// node-scoped SPIFFE SAN (forward.ClusterPeer) -- the posture before
	// every tenant's Key B CA was trusted on the same listener. Set this
	// whenever the composer also wires a dynamic Key B trust pool
	// (go-qrdb#560 review, B2-1): without it, a Key B leaf carrying a
	// forged node SPIFFE SAN can present an honored on-behalf assertion.
	issuerVerifier auth.IssuerVerifier

	// delegations re-verifies the delegation certificate a forwarded
	// on-behalf assertion carries (see WithDelegationVerifier). Nil refuses
	// every such assertion.
	delegations DelegationVerifier

	// limiter and limits together are go-qrdb#201's centralized rate-limit
	// enforcement: limiter is the engine (see ratelimit.Limiter), limits is
	// the single-source per-permission Policy declaration (see
	// ratelimit.Registry). Either being nil disables rate limiting entirely
	// -- the pre-#201 posture -- so an embedder that never opts in pays one
	// nil check per authorize() call and nothing else.
	limiter ratelimit.Limiter
	// limits is the registry WithRateLimitPolicies installed. It is loaded
	// atomically, as a request reads it while WithRateLimitPolicies may
	// replace it; a replacement is stored under limitsMu.
	limits atomic.Pointer[ratelimit.Registry]
	// limitsMu serializes WithRateLimitPolicies and WithRateLimiter with a
	// node's and an MCP listener's check of this middleware's method rules
	// (internal/methodrulecheck), so a registry installed while a check runs
	// is either the one it freezes or one installed after it, frozen and
	// refused if its method rules are not the ones the check allows (#2636).
	limitsMu sync.Mutex
	// methodRulesChecked is set, under limitsMu, once an MCP listener has
	// checked this middleware's method rules: from then on
	// WithRateLimitPolicies installs no registry carrying a method rule
	// (#2636).
	methodRulesChecked bool
	// methodRuleHolds counts, under limitsMu, the node starts that checked
	// this middleware's method rules and did not refuse them. While it is
	// above zero WithRateLimitPolicies installs only a registry carrying the
	// same method rules.
	methodRuleHolds int

	// zones resolves the IPv6 zone of a public call's source to the
	// interface index its bucket is keyed by (see admitPublic).
	zones zoneTable

	// publicGRPCMethods holds the gRPC full method names ("/package.Service/
	// Method") that bypass both authentication and authorization, declared by
	// ServiceModules that implement apimodule.GRPCPublicMethodLister via
	// RegisterPublicGRPCMethods. It is a *map behind an atomic.Pointer so
	// registration (server startup, and possibly re-registration from a
	// second transport sharing this same middleware instance) replaces the
	// whole set in one atomic store, and the interceptors' per-request lookup
	// stays lock-free.
	publicGRPCMethods atomic.Pointer[map[string]struct{}]

	// lookupSettle is how lookupUser and tenantOwner wait out an election
	// of the user and role stores' shard. A zero field reads as
	// service.DefaultSettlePolicy's.
	lookupSettle service.SettlePolicy
}

// authLookupSyncTimeout bounds the per-request linearizable user lookup when a
// fallback store can answer in its place. A healthy ReadIndex answers far
// faster; on a transient consensus slowdown the lookup fails over to the
// StaleRead fallback within this budget rather than stalling the request.
// Kept sub-second so a brief blip cannot cascade into multi-second
// per-request latency.
const authLookupSyncTimeout = 500 * time.Millisecond

// authFallbackTimeout bounds the StaleRead fallback lookup.
const authFallbackTimeout = 2 * time.Second

// Option configures an AuthMiddleware.
type Option func(*AuthMiddleware)

// New creates a new AuthMiddleware with the given authorizer and options.
// The authorizer is required; authenticators are added via
// WithAuthenticator options.
func New(authorizer auth.Authorizer, opts ...Option) *AuthMiddleware {
	m := &AuthMiddleware{
		authorizer: authorizer,
	}
	for _, opt := range opts {
		opt(m)
	}
	if m.initChallenges == nil {
		m.initChallenges = initproof.NewBook(nil, 0)
	}
	// Every authenticator in the chain names a method a permitted-method
	// policy may be written with ON THIS NODE. The set is this instance's, not
	// the process's: see IsAuthMethod.
	m.methods = make(map[string]struct{}, len(m.authenticators)+3)
	for _, b := range auth.BuiltinAuthMethods() {
		m.methods[b] = struct{}{}
	}
	for _, a := range m.authenticators {
		if a == nil {
			continue
		}
		if name := auth.CanonicalAuthMethod(a.Name()); name != "" {
			m.methods[name] = struct{}{}
		}
	}
	return m
}

// Authorizer returns the RBAC[+ABAC] auth.Authorizer this middleware was
// built with (New's first argument, after any Option that replaces it).
// A host embedding qrdb (sdk/go/node.Node.Authorizer) uses this to reach
// the SAME instance every transport authorizes against, rather than
// building or capturing a second one.
func (m *AuthMiddleware) Authorizer() auth.Authorizer {
	if m == nil {
		return nil
	}
	return m.authorizer
}

// IsAuthMethod reports whether name — canonicalized first — is in this
// middleware's permitted-method vocabulary: a built-in token, or the Name() of
// an authenticator in its chain (including those an embedder plugs in through
// wiring's ExtraAuthenticators or the SDK node's WithAuthenticators).
//
// It is the vocabulary the node's user store validates a policy against
// (user.WithAuthMethodVocabulary). It is scoped to this instance on purpose: a
// process running two nodes has two chains, and a method one node can
// authenticate must not become writable on the other. A nil middleware (auth
// disabled) answers for the built-in tokens only.
func (m *AuthMiddleware) IsAuthMethod(name string) bool {
	c := auth.CanonicalAuthMethod(name)
	if m == nil {
		return auth.IsBuiltinAuthMethod(c)
	}
	_, ok := m.methods[c]
	return ok
}

// AuthMethods returns this middleware's permitted-method vocabulary, sorted.
// A nil middleware returns the built-in tokens.
func (m *AuthMiddleware) AuthMethods() []string {
	if m == nil {
		return auth.BuiltinAuthMethods()
	}
	out := make([]string, 0, len(m.methods))
	for name := range m.methods {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// WithAuthenticator appends an authenticator to the chain. Authenticators
// are tried in the order they are added; the first to succeed provides
// the identity.
func WithAuthenticator(a auth.Authenticator) Option {
	return func(m *AuthMiddleware) {
		m.authenticators = append(m.authenticators, a)
	}
}

// WithUserService configures user-store enrichment. When set, the
// middleware looks up the authenticated subject in the user store to
// enrich the identity with persistent role assignments and to enforce
// the user-enabled check.
func WithUserService(u user.UserServicer) Option {
	return func(m *AuthMiddleware) {
		m.users = u
	}
}

// WithRoleResolver configures the role store TenantOwner is decided against.
// Every authenticated request reads it, uncached, so a withdrawn or granted
// Admin role takes effect on the caller's next request. It is required:
// a middleware without one refuses every authenticated request.
func WithRoleResolver(r role.NameResolver) Option {
	return func(m *AuthMiddleware) {
		m.roles = r
	}
}

// WithRoleResolverFallback configures the StaleRead-backed role store a
// failed TenantOwner read is retried against. Like WithUserServiceFallback it
// serves the system tenant only; any other tenant's failed read refuses the
// request.
func WithRoleResolverFallback(r role.NameResolver) Option {
	return func(m *AuthMiddleware) {
		m.rolesFallback = r
	}
}

// WithUserServiceFallback configures a fallback user-store for when the
// primary store is unavailable (e.g. Raft ReadIndex not yet operational
// after cluster restart). The fallback typically uses StaleRead which
// reads from the local state machine directly. This is safe because
// bootstrap ensures user/role data is replicated before servers start.
//
// The fallback serves the SYSTEM tenant only. qrdbd builds it over a store
// confined to the system tenant's identity namespace, so it cannot hold any
// other tenant's records, and lookupUser never consults it for another tenant:
// a lookup there that misses the primary's budget is reported as the transient
// failure it is, not as "no such user".
func WithUserServiceFallback(u user.UserServicer) Option {
	return func(m *AuthMiddleware) {
		m.usersFallback = u
	}
}

// WithMTLSBindingPolicy selects the fleet-wide mTLS enrolment posture
// (auth.mtls_binding_policy). Under auth.MTLSBindingRequired a certificate
// login is admitted only by presenting a certificate enrolled on the account it
// names; an account with no bindings, and a certificate naming no account, are
// refused with *CertBindingRequiredError. The default, auth.MTLSBindingEnrolled,
// enforces a binding only on accounts that have one.
//
// Selecting "required" is a lockout risk. The composer that selects it must
// also refuse to boot when the bootstrap admin could not log in under it —
// firstboot.VerifyAdminCertBinding is that check.
func WithMTLSBindingPolicy(p auth.MTLSBindingPolicy) Option {
	return func(m *AuthMiddleware) {
		m.bindingPolicy = p
	}
}

// WithStrictSeparation selects the strict separation-of-duties posture, the
// value wiring.ResolveStrictSeparation resolves for the authorizer. Under it a
// write that grants or revokes a tenant's so role is admitted only for that
// tenant's own SO; under the standard posture (false, the default)
// roles:assign and roles:unassign decide it as they decide every other role.
func WithStrictSeparation(strict bool) Option {
	return func(m *AuthMiddleware) {
		m.strictSeparation = strict
	}
}

// MTLSBindingPolicy returns the enrolment posture this middleware enforces.
// A nil middleware (auth disabled) enforces none and answers the default,
// which is auth.MTLSBindingRequired (go-qrdb#548) -- the same zero value
// m.bindingPolicy itself has when WithMTLSBindingPolicy was never applied, so
// a nil middleware cannot disagree with a real one about what "unconfigured"
// means.
func (m *AuthMiddleware) MTLSBindingPolicy() auth.MTLSBindingPolicy {
	if m == nil {
		return auth.MTLSBindingRequired
	}
	return m.bindingPolicy
}

// StrictSeparation reports whether the middleware gates so role grants and
// revokes under strict separation of duties (WithStrictSeparation). A nil
// middleware reports false, the standard posture.
func (m *AuthMiddleware) StrictSeparation() bool {
	return m != nil && m.strictSeparation
}

// WithRevocationChecker gates the on-behalf forwarding path on certificate
// revocation.
//
// It is a SEPARATE wiring point from auth.WithRevocationChecker on purpose,
// and production wiring passes the SAME checker to both: a forwarded
// assertion is verified against the forwarding node's peer certificate
// without ever running the authenticator chain, so a revoked cluster node
// would otherwise keep forwarding writes on behalf of any user it names.
func WithRevocationChecker(rc auth.RevocationChecker) Option {
	return func(m *AuthMiddleware) {
		m.revocation = rc
	}
}

// WithIssuerVerifier gates the on-behalf forwarding path on the
// issuer-tenant binding, the same way WithRevocationChecker gates it on
// revocation: authenticateOnBehalf bypasses the authenticator chain
// entirely, so it does not inherit auth.MTLSAuthenticator's own check.
// Production wiring passes the SAME *clienttrust.Pool used for
// auth.WithIssuerVerifier and for the listener's dynamic trust pool
// (pkg/clienttrust.Pool.Wire) -- see pkg/auth/wiring.BuildAuthMiddleware.
func WithIssuerVerifier(v auth.IssuerVerifier) Option {
	return func(m *AuthMiddleware) {
		m.issuerVerifier = v
	}
}

// RevocationChecker returns the checker this middleware enforces revocation
// with, or nil when revocation is not enforced.
//
// It exists so a certificate-authorization site OUTSIDE the middleware can
// enforce the same policy against the same state. The cluster key plane
// (pkg/clusterkeys) is one: its routes are on the public allowlist by design,
// so they never reach this middleware, yet they authorize a peer certificate
// and must refuse a revoked one. Handing that site this checker rather than a
// second one built from the same provider means both share one bounded-TTL
// cache, so the window in which a freshly revoked certificate still passes is
// one number for the node instead of one per plane.
//
// Nil middleware answers nil: --auth-enabled=false wires no middleware at all,
// and the whole node then enforces no revocation, which is the posture the
// operator selected.
func (m *AuthMiddleware) RevocationChecker() auth.RevocationChecker {
	if m == nil {
		return nil
	}
	return m.revocation
}

// IssuerVerifier returns the verifier WithIssuerVerifier installed: the
// listener's dynamic trust pool, which a transport binds with
// auth.WithPeerChainVerifier so auth.VerifiedPeerCertificate resolves a
// chain crypto/tls left unbuilt. Nil middleware, or none installed, answers
// nil, and only a chain crypto/tls verified then counts.
func (m *AuthMiddleware) IssuerVerifier() auth.IssuerVerifier {
	if m == nil {
		return nil
	}
	return m.issuerVerifier
}

// WithAuditLogger configures audit logging for authorization decisions.
// When set, every authorize call is recorded with its outcome, and a failure
// to record one is acted on per WithAuditFailurePolicy.
func WithAuditLogger(a audit.Logger) Option {
	return func(m *AuthMiddleware) {
		m.audit = a
	}
}

// authenticate runs the authenticator chain and returns an enriched
// identity stored in the returned context. It tries each authenticator
// in order; the first to succeed provides the base identity.
//
// When a UserServicer is configured, the identity is enriched with the
// user's persistent RoleIDs. If the user is disabled, a
// UserDisabledError is returned. If the user is not found in the store,
// the base identity is used without enrichment.
func (m *AuthMiddleware) authenticate(ctx context.Context) (context.Context, *auth.Identity, error) {
	if len(m.authenticators) == 0 {
		return ctx, nil, auth.ErrUnauthenticated
	}

	var lastErr error
	var identity *auth.Identity
	// The NAME of the authenticator that succeeded. It was previously discarded
	// the moment the loop broke, which is why the account's permitted-method
	// policy had nothing to compare against.
	var method authMethod

	for _, authn := range m.authenticators {
		id, err := authn.Authenticate(ctx)
		if err != nil {
			// A decline (isChainDecline) never overwrites an earlier method's
			// error: an mTLS revocation-lookup failure
			// (*auth.RevocationCheckError, retryable 503) must not become a
			// 401 because a later method -- the peer-credential authenticator
			// on every non-Unix request, say -- had nothing to check. Any
			// other error replaces lastErr, and a decline replaces an
			// earlier decline, so when every method declines the answer is
			// still the last decline (auth.ErrUnauthenticated).
			if lastErr == nil || !isChainDecline(err) || isChainDecline(lastErr) {
				lastErr = err
			}
			continue
		}
		identity = id
		method = chainMethod(authn)
		break
	}

	if identity == nil {
		// All authenticators failed. If the last authenticator returned
		// an AuthError (e.g., ErrUnauthenticated), return it directly
		// to preserve the original error type.
		var authErr *auth.AuthError
		if errors.As(lastErr, &authErr) {
			return ctx, nil, lastErr
		}
		return ctx, nil, &AuthChainError{Err: lastErr}
	}

	return m.finalizeIdentity(ctx, identity, method)
}

// isChainDecline reports whether err is an authenticator's decline -- "no
// credential of my kind on this request" -- rather than a verdict on a
// credential it was given: auth.ErrUnauthenticated, or auth.ErrNoPeerCertificate
// (no client certificate on the connection). authenticate never lets a decline
// replace an earlier method's error.
func isChainDecline(err error) bool {
	return errors.Is(err, auth.ErrUnauthenticated) || errors.Is(err, auth.ErrNoPeerCertificate)
}

// tenantIAMSealedMetadataKey marks an identity whose tenant's IAM store was
// unreachable at authentication time because the tenant barrier is sealed on
// this node. See finalizeIdentity (where it is stamped) and authorize (where
// every non-IdentityGated permission converts it into a retryable
// unavailable error).
const tenantIAMSealedMetadataKey = "qrdb_tenant_iam_sealed"

// IdentityIAMSealed reports whether identity was authenticated while its
// tenant's IAM store was unreachable (tenant barrier sealed, not yet
// initialized, or its key not yet delivered to this node). Handlers behind
// permission.IdentityGated routes use this to distinguish "RBAC denied this
// caller" from "RBAC could not have been evaluated at all": the tenant
// barrier status and unseal endpoints accept the tenant's own identity
// exactly in this window, because a role able to satisfy their RBAC check
// is encrypted behind the very barrier being unsealed.
func IdentityIAMSealed(identity *auth.Identity) bool {
	return identity != nil && identity.Metadata[tenantIAMSealedMetadataKey] == "true"
}

// finalizeIdentity enriches a base identity with its persistent role
// assignments from the user store, enforces the user-enabled check, the
// account's mTLS certificate enrolment (checkCertBinding) and its
// permitted-method policy (checkAuthMethod), then binds the identity and its
// tenant into the returned context.
//
// Roles (the record's RoleIDs), RoleBindings and Attributes come ONLY from
// the user record the identity binds to (SPEC authz-claim-roles): whatever
// the identity's origin carried -- an authenticator, a token's claims, a
// certificate or, critically, a forwarded on-behalf assertion -- is
// discarded before anything else. A subject with no record, a tenant whose
// IAM is sealed and a node with no user store configured all leave the
// identity with none of them: RBAC default-denies it and only the
// IdentityGated surface stays reachable. A peer credential
// (auth.MethodPeerCred) is the exception: its mapped account must resolve, so
// a missing account, or no user store at all, is refused with
// auth.ErrPeerCredentialAccountMissing (checkUnresolvedPeerCred), and a
// tenant whose IAM is sealed refuses it with the retryable sealed answer
// instead of admitting it unenriched (checkSealedPeerCred). A transient
// store failure returns StoreUnavailableError so clients retry rather than
// being denied with stale/empty roles.
func (m *AuthMiddleware) finalizeIdentity(ctx context.Context, identity *auth.Identity, method authMethod) (context.Context, *auth.Identity, error) {
	// A node-sanctioned service principal is granted to in-process callers
	// only (auth.NewServicePrincipal, reached through sdk/go/node
	// Node.ServiceContext) and never arrives through this function. Every
	// identity that does -- every transport's authenticator chain, every
	// forwarded on-behalf assertion, every capability module's fallback --
	// came from a request, so one that claims the principal is refused here,
	// before anything else reads it, whatever credential produced the claim.
	//
	// The one exception is a tenant-issued delegation the mTLS authenticator
	// verified in full (auth.DelegationOf): the tenant's own CA naming the
	// principal and the scope it may act with inside that tenant. No other
	// authenticator can produce one.
	if d, ok := auth.DelegationOf(identity); ok {
		return m.finalizeDelegated(ctx, identity, d)
	}
	if auth.IsServicePrincipal(identity) {
		return ctx, nil, &ServicePrincipalPresentedError{Subject: identity.Subject}
	}

	// Fold an absent tenant onto the system tenant HERE, on the identity
	// itself, before anything reads it. This function is the single funnel
	// every authenticated identity passes through on every transport, and it
	// is the "auth/middleware identity normalization" that
	// tenantid.IsSystem names as the reason its empty-string branch is
	// safe.
	//
	// Until #188 it normalized only the CONTEXT tenant (below), leaving
	// identity.TenantID raw — and rbac.IsSystemTenant reads the raw field,
	// not the context. An identity that authenticated with no tenant binding
	// (pkg/auth/mtls.go: a verified client certificate carrying neither a
	// SPIFFE tenant SAN nor a Subject OU yields TenantID "" with no error;
	// pkg/auth/middleware/onbehalf.go: a forwarded assertion re-carries
	// whatever tenant the origin node had, empty included) therefore reached
	// the authorization predicate unnormalized. The precondition was stated
	// in a doc comment and enforced by nothing.
	//
	// This changes no authorization OUTCOME — IsSystemTenant("") and
	// IsSystemTenant(SystemTenantID) are both true, and every store resolver
	// already maps "" to the system keyspace — which is exactly why it is a
	// defect fix and not a policy change. What it changes is that the mapping
	// "no tenant -> system" now happens once, visibly, at the boundary, and
	// the value that flows into RBAC, into the permission cache key, into the
	// scope resolver and into the audit log is the tenant that was actually
	// used. Making an absent tenant fail CLOSED instead is a separate
	// decision; it is not this one, and it does not belong in a fold.
	identity.TenantID = tenantid.Normalize(identity.TenantID)

	// Bind the context's tenant to the (already-normalized) identity tenant
	// BEFORE any lookup below: m.lookupUser calls the ROUTED user service's
	// GetUserByUsername(ctx, identity.TenantID, subject) or GetUser(ctx, id),
	// whose own
	// tenant.EffectiveTenant check now refuses a mismatch between ctx's
	// bound tenant and the tenantID it was explicitly asked to resolve
	// (the system-tenant lift was removed, owner ruling 2026-10-01) — so an
	// incoming ctx that is still unbound (folds to the system tenant) must
	// not be asked to resolve a DIFFERENT tenant's user record. Binding
	// here, once, up front, is what the un-normalized lookup used to get
	// away with only because the identity it was resolving was treated as
	// equally privileged for every tenant; it is not any more, so the
	// context must already agree with the identity by the time the lookup
	// runs. The re-bind at the bottom of this function (after enrichment)
	// is now a no-op for this value, and is kept for the branches that
	// return earlier without reaching it.
	ctx = tenant.WithTenantID(ctx, identity.TenantID)

	// A principal of a suspended or disabled tenant is refused before any
	// lookup, whatever credential it presented: holders, sealed-window
	// identities and unresolved subjects included.
	if err := m.checkTenantActive(ctx, identity.TenantID); err != nil {
		return ctx, nil, err
	}

	// Roles (the record's RoleIDs), RoleBindings and Attributes are
	// user-record state: the user store is their ONLY source (SPEC
	// authz-claim-roles). Clear whatever the authenticator carried in, before
	// anything else, so every path below -- found, not found, tenant sealed,
	// and no user store at all -- starts from none: a binding withdrawn from
	// the record, never on it, or asserted by an authenticator with no record
	// behind it cannot reach the authorizer.
	// A role list read from a token's claims is never an authorization
	// source.
	identity.Roles = nil
	identity.Groups = nil
	identity.RoleBindings = nil
	identity.Attributes = nil
	// TenantOwner likewise has one source, decideTenantOwner below; no
	// authenticator and no forwarded on-behalf assertion supplies it.
	identity.TenantOwner = false
	// A holder certificate -- an officer's or custodian's, signed by the
	// ceremony CA (auth.IsHolderIdentity) -- proves who holds a share; it is
	// never a user login. It has no user record and no cert binding to check,
	// so it is not resolved against the user store at all: a lookup could
	// only ever enrich it with the roles of an unrelated account that happens
	// to share its name ("admin"). It is ALWAYS admitted here, with no roles,
	// regardless of auth.mtls_binding_policy (go-qrdb#548): "required" names
	// an ACCOUNT's certificate enrolment, and a holder is by design never an
	// account, so the policy's rationale does not reach it -- its binding is
	// the ceremony/officer roster, checked by thumbprint at the handler layer
	// for every permission.IdentityGated verb (share claim begin/complete,
	// quorum begin/submit). decide()'s IdentityGated sentinel is what
	// actually grants those verbs; every other permission still denies a
	// holder identity exactly as before -- RBAC refuses an empty role set
	// regardless of how it got here. That includes officer registration
	// itself (seal:officer_register / tenant_barrier:officer_register /
	// databases:officer_register): enrolling a NEW holder is a real,
	// registered RBAC permission requiring an Admin or SO role grant, never
	// IdentityGated, on every transport -- a holder cert's empty role set
	// cannot reach it, so a holder can only ever complete its own enrolment
	// or claim, never register another holder. Checking the binding policy
	// here would refuse a holder legitimately claiming its own share before
	// decide() is ever reached, which is the bug this fixes.
	if auth.IsHolderIdentity(identity) {
		if err := m.decideTenantOwner(ctx, identity); err != nil {
			return ctx, nil, err
		}
		ctx = auth.WithIdentity(ctx, identity)
		return tenant.WithTenantID(ctx, identity.TenantID), identity, nil
	}

	if m.users != nil {
		u, err := m.lookupUser(ctx, identity.TenantID, accountKey(identity))
		if err != nil {
			// A dedicated-isolation tenant whose barrier is sealed (or not
			// yet initialized) cannot resolve ANY user: its IAM is encrypted
			// under the tenant DEK and the store resolver fails closed with
			// ErrTenantSealed. That is the tenant's sealed-window state, not
			// a transient outage — the identity proceeds UNENRICHED (empty
			// roles), so RBAC denies everything except the IdentityGated
			// bootstrap endpoints (tenant barrier init, officer claims),
			// which is exactly the surface a sealed tenant may reach.
			if errors.Is(err, tenant.ErrTenantSealed) {
				if rerr := checkSealedPeerCred(method, err); rerr != nil {
					return ctx, nil, rerr
				}
				if identity.Metadata == nil {
					identity.Metadata = make(map[string]string)
				}
				identity.Metadata[tenantIAMSealedMetadataKey] = "true"
				if err := m.decideTenantOwner(ctx, identity); err != nil {
					return ctx, nil, err
				}
				ctx = auth.WithIdentity(ctx, identity)
				return tenant.WithTenantID(ctx, identity.TenantID), identity, nil
			}
			// The node barrier is sealed: go-quicraft refuses every store
			// read on a node re-sealed at runtime, and qrdb's own sentinel
			// reports one that sealed between resolve and read. That is the
			// sealed state, answered as such, not a store outage.
			if errors.Is(err, seal.ErrBarrierSealed) || errors.Is(err, seal.ErrSealed) {
				return ctx, nil, &BarrierSealedError{Err: err}
			}
			// If user not found, proceed with base identity (no enrichment) --
			// unless the binding posture is "required", under which a
			// certificate naming no account is refused.
			var unf *user.UserNotFoundError
			if errors.As(err, &unf) {
				if rerr := checkUnresolvedPeerCred(method); rerr != nil {
					return ctx, nil, rerr
				}
				if rerr := checkUnresolvedCertLogin(ctx, identity, method, m.bindingPolicy); rerr != nil {
					return ctx, nil, rerr
				}
				if rerr := checkUnresolvedUserSubject(identity); rerr != nil {
					return ctx, nil, rerr
				}
			} else {
				// Transient store error (Raft not ready, timeout, etc).
				// Return 503/UNAVAILABLE so clients retry rather than
				// proceeding without roles (which would cause false 403).
				slog.Warn("auth/middleware: user store unavailable",
					"subject", identity.Subject,
					"tenant", identity.TenantID,
					"error", err,
				)
				return ctx, nil, &StoreUnavailableError{Err: err}
			}
		} else {
			// User found; check that its lifecycle state permits a login.
			// CanAuthenticate fails closed on an absent or unrecognized state.
			if !u.CanAuthenticate() {
				return ctx, nil, &UserDisabledError{
					Username:  u.Username,
					TenantID:  u.TenantID,
					Lifecycle: string(u.Lifecycle),
				}
			}
			// Enforce the account's mTLS certificate enrolment BEFORE its
			// permitted-method policy, because the two answer different
			// questions and this one comes first: "is this credential
			// yours?" precedes "may you come in this way?". A certificate
			// that names an account it is not bound to has not identified
			// anyone, so it must not be told which methods that account is
			// permitted -- which is also why the two errors classify
			// differently (401 versus 403).
			//
			// This is the layer that contains an unguarded certificate
			// issuance path. Without it the Subject CN and OU ARE the
			// authentication claim, and any path that mints a certificate
			// naming someone else mints their identity. See checkCertBinding
			// for what it does and does not enforce -- in particular that an
			// account with no enrolled bindings authenticates exactly as
			// before.
			if cerr := checkCertBinding(ctx, u, method, m.bindingPolicy); cerr != nil {
				return ctx, nil, cerr
			}

			// Enforce the account's permitted-method policy.
			//
			// User.AuthMethods says what an account MAY present. Storing it
			// without checking it here would make method withdrawal fail open:
			// a user restricted to webauthn could still walk in through the
			// mTLS authenticator, because the credential exists and nothing
			// compared it against the policy (Codex peer review, PR #198).
			//
			// Two deliberate limits, both stated rather than assumed:
			//   - An EMPTY policy states no restriction, so every account that
			//     predates the field is unaffected. That is what makes turning
			//     this on safe rather than a fleet-wide lockout.
			//   - It can only be enforced where the method is KNOWN — the
			//     authenticator chain qrdb owns. A forwarded on-behalf
			//     assertion, a capability module's session token and an
			//     embedder's bearer authenticator that declares itself
			//     unobservable carry no method qrdb can observe, so they pass
			//     unknownMethod() and
			//     qrdb does not pretend to check them. The layer that ran that
			//     ceremony is the one that must enforce the policy there.
			//
			// The distinction is carried by a FLAG, not by an empty string. An
			// authenticator that names itself "" is observed, not unobservable,
			// and conflating the two let it bypass the policy entirely.
			if perr := checkAuthMethod(u, method); perr != nil {
				return ctx, nil, perr
			}

			// The identity IS this account from here on: its Subject becomes
			// the account's immutable id, which no rename or email change
			// moves, and every reader of the Subject -- the authorizer's
			// cache, the audit actor, the rate-limit bucket -- keys on that.
			identity.BindUser(u.ID, u.Username)

			// Enrich identity with persistent role assignments. Roles,
			// RoleBindings and Attributes are overwritten from the store's
			// current state, never merged, so a withdrawal on the record
			// takes effect here.
			// Group-derived roles join the record's own: a member holds
			// every role of every group it belongs to that still resolves
			// (see effectiveRoles). Groups are records too, so roles still
			// come only from go-qrdb's own state.
			roles, gerr := m.effectiveRoles(ctx, u)
			if gerr != nil {
				return ctx, nil, gerr
			}
			identity.Roles = roles
			identity.Groups = slices.Clone(u.GroupIDs)
			identity.RoleBindings = convertRoleBindings(u.RoleBindings)

			// Attributes stays separate from Metadata (see
			// auth.Identity.Attributes): Metadata is authentication-derived,
			// Attributes is record state an administrator holding
			// roles:assign writes. Cloned so the identity never aliases the
			// record's map.
			identity.Attributes = maps.Clone(u.Attributes)
		}
	} else if rerr := checkUnresolvedPeerCred(method); rerr != nil {
		// No user store: a peer credential's mapped account cannot be
		// resolved, so the caller is refused rather than admitted unresolved.
		return ctx, nil, rerr
	} else if rerr := checkUnresolvedCertLogin(ctx, identity, method, m.bindingPolicy); rerr != nil {
		// No user store: no account can be resolved, so under the
		// "required" posture no certificate login can show an enrolment.
		return ctx, nil, rerr
	} else if rerr := checkUnresolvedUserSubject(identity); rerr != nil {
		return ctx, nil, rerr
	}

	if err := m.decideTenantOwner(ctx, identity); err != nil {
		return ctx, nil, err
	}
	ctx = auth.WithIdentity(ctx, identity)

	// Bind the canonical tenant context from the authenticated identity so
	// that tenant.FromContext(ctx) returns the authenticated tenant for every
	// downstream service on every transport. The fold happened once at the
	// top of this function, so context and identity now agree by
	// construction rather than by two separate copies of the same rule.
	ctx = tenant.WithTenantID(ctx, identity.TenantID)

	return ctx, identity, nil
}

// decideTenantOwner sets identity.TenantOwner from role.IsTenantOwner over
// the identity's final roles, bindings and tenant: the one decision point,
// read from the role store on every request, uncached, so a demotion is
// seen by the caller's next request. A role store that cannot answer, or no
// role store at all, refuses the request rather than reading "not owner".
func (m *AuthMiddleware) decideTenantOwner(ctx context.Context, identity *auth.Identity) error {
	owner, err := m.tenantOwner(ctx, identity)
	if err != nil {
		return &TenantOwnerUnresolvedError{TenantID: identity.TenantID, Err: err}
	}
	identity.TenantOwner = owner
	return nil
}

// tenantOwner reads role.IsTenantOwner from the linearizable role store and,
// for the system tenant only, retries a failed read against the StaleRead
// fallback, the same rule lookupUser and the RBAC authorizer apply: without
// it a draining node, which rejects linearizable reads, could not admit the
// operator who drains it. A sealed tenant is authoritative and never retried.
// For every other tenant the primary's error stands.
//
// An attempt that fails because the role store's shard is electing a leader
// or moving it (service.LeadershipTransient) is retried until a leader
// answers, ctx ends, or the settle budget passes; its error then stands. The
// user lookup in front of it (lookupUser) and the RBAC resolve behind it wait
// out the same election, so without this a request authenticated through
// them would be refused here with a 503 on the first ReadIndex timeout.
func (m *AuthMiddleware) tenantOwner(ctx context.Context, identity *auth.Identity) (bool, error) {
	return service.SettleLeadership(ctx, m.lookupSettle, func(attemptCtx context.Context) (bool, error) {
		return m.tenantOwnerOnce(attemptCtx, identity)
	})
}

// tenantOwnerOnce is one attempt of tenantOwner: the role store, then, for
// the system tenant only, its fallback.
func (m *AuthMiddleware) tenantOwnerOnce(ctx context.Context, identity *auth.Identity) (bool, error) {
	if m.roles == nil || m.rolesFallback == nil || !tenantid.IsSystem(identity.TenantID) {
		return role.IsTenantOwner(ctx, m.roles, identity)
	}
	primaryCtx, cancel := context.WithTimeout(ctx, authLookupSyncTimeout)
	owner, err := role.IsTenantOwner(primaryCtx, m.roles, identity)
	cancel()
	if err == nil || errors.Is(err, tenant.ErrTenantSealed) || ctx.Err() != nil {
		return owner, err
	}
	fallbackCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if owner, ferr := role.IsTenantOwner(fallbackCtx, m.rolesFallback, identity); ferr == nil {
		slog.Debug("auth/middleware: used fallback role store for tenant ownership", "tenant", identity.TenantID)
		return owner, nil
	}
	return false, err
}

// checkUnresolvedUserSubject refuses an identity that resolved to no account
// yet names one by id: its UserID is set, or its Subject has the form
// auth.UserSubject renders. Only auth.Identity.BindUser sets a user-id
// Subject, on a resolved account, so every reader keyed on the Subject takes
// one for that account; a certificate whose CN is a number, or an assertion
// for an account since deleted, must not pass for it.
func checkUnresolvedUserSubject(identity *auth.Identity) error {
	if _, ok := auth.ParseUserSubject(identity.Subject); ok || identity.UserID != 0 {
		return &UnresolvedUserSubjectError{Subject: identity.Subject, TenantID: identity.TenantID}
	}
	return nil
}

// convertRoleBindings copies a user's RoleBindings into their auth.RoleBinding
// mirror, field by field rather than through a shared type: pkg/auth cannot
// import pkg/user (pkg/user already imports pkg/auth), so auth.RoleBinding is
// this package's own copy of the same two fields.
//
// A nil or empty input returns nil rather than an empty non-nil slice, so
// finalizeIdentity's unconditional assignment (identity.RoleBindings =
// convertRoleBindings(u.RoleBindings)) correctly CLEARS the field when the
// store reports no bindings, rather than requiring a caller to special-case
// emptiness itself.
func convertRoleBindings(bindings []user.RoleBinding) []auth.RoleBinding {
	if len(bindings) == 0 {
		return nil
	}
	out := make([]auth.RoleBinding, len(bindings))
	for i, b := range bindings {
		out[i] = auth.RoleBinding{RoleID: b.RoleID, TenantID: b.TenantID}
	}
	return out
}

// userKey names the account an identity claims: by its immutable id when the
// identity carries one (auth.Identity.UserID -- a forwarded assertion of an
// identity the origin node resolved, or an authenticator that knows the
// account), otherwise by the username its credential presented (a
// certificate's CN).
type userKey struct {
	id       uint64
	username string
}

// accountKey returns the key identity claims its account by.
func accountKey(identity *auth.Identity) userKey {
	if identity.UserID != 0 {
		return userKey{id: identity.UserID}
	}
	return userKey{username: identity.Subject}
}

// get fetches the account k names from users. A lookup by id answers only for
// an account of tenantID: an id is global, and an identity of one tenant
// naming another tenant's account has named no account of its own.
func (k userKey) get(ctx context.Context, users user.UserServicer, tenantID string) (*user.User, error) {
	if k.id == 0 {
		return users.GetUserByUsername(ctx, tenantID, k.username)
	}
	u, err := users.GetUser(ctx, k.id)
	if err != nil {
		return nil, err
	}
	if tenantid.Normalize(u.TenantID) != tenantID {
		return nil, &user.UserNotFoundError{ID: k.id}
	}
	return u, nil
}

// lookupUser looks up the user key names, first trying the primary user
// store (SyncRead for linearizable reads), then falling back to the
// optional fallback store (StaleRead from local state machine) when the
// primary fails with a transient error. The fallback is safe because
// bootstrap ensures user/role data is replicated before servers start.
//
// An attempt that fails because the store's shard is electing a leader or
// moving it (service.LeadershipTransient) is retried until a leader answers,
// ctx ends, or the settle budget passes; its error then stands. Every
// transport authenticates through here, so each of them waits out an election
// rather than answering the request with a 503. Any other error is final at
// once. Each attempt is bounded by the policy's Attempt, so a read lost with a
// killed leader is re-issued to the next one instead of holding the budget.
//
// A dedicated tenant's first admin is written after the tenant create that
// issued its certificate answers (go-qrdb#1851). When this lookup finds no
// account, or one without a binding, for that certificate, the pending record
// is completed here and the account read once more: the second read is of
// the write this request just made, not a retry (completePendingAdmin). A
// record already gone when it is read is read once more too: a completion
// that consumed it after this lookup wrote the account first (go-qrdb#2425).
func (m *AuthMiddleware) lookupUser(ctx context.Context, tenantID string, key userKey) (*user.User, error) {
	lookup := func() (*user.User, error) {
		return service.SettleLeadership(ctx, m.lookupSettle, func(attemptCtx context.Context) (*user.User, error) {
			return m.lookupUserOnce(attemptCtx, tenantID, key)
		})
	}
	u, err := lookup()
	if m.completePendingAdmin(ctx, tenantID, u, err) {
		return lookup()
	}
	return u, err
}

// lookupUserOnce is one attempt of lookupUser: the user store, then, for the
// system tenant only, its fallback.
func (m *AuthMiddleware) lookupUserOnce(ctx context.Context, tenantID string, key userKey) (*user.User, error) {
	// Bound the linearizable (SyncRead) lookup tightly when a fallback can
	// answer instead, so a transient ReadIndex slowdown fails over to the
	// StaleRead fallback in well under a second instead of stalling every
	// authenticated request for seconds. A healthy ReadIndex answers in
	// microseconds; the only cost of a short budget is a marginally-staler
	// read on a blip, which is safe for auth (user/role data is replicated
	// before servers start and changes rarely). This is the key guard
	// against a brief consensus blip cascading into per-request latency that
	// trips client/connect timeouts.
	//
	// The fallback holds the system tenant only (see below). For every other
	// tenant there is nothing to fail over to, so the short budget would only
	// turn a slow read into a 503 for a correctly enrolled caller: those
	// lookups take the whole of ctx, the attempt's bound (lookupUser).
	hasFallback := m.usersFallback != nil && tenantid.IsSystem(tenantID)
	lookupCtx := ctx
	if hasFallback {
		var cancel context.CancelFunc
		lookupCtx, cancel = context.WithTimeout(ctx, authLookupSyncTimeout)
		defer cancel()
	}
	u, err := key.get(lookupCtx, m.users, tenantID)
	if err == nil {
		return u, nil
	}

	// UserNotFoundError is authoritative — don't fall back.
	var unf *user.UserNotFoundError
	if errors.As(err, &unf) {
		return nil, err
	}

	// A sealed tenant barrier is authoritative too: the tenant's IAM is
	// encrypted behind it, so the fallback store CANNOT hold the record —
	// letting it answer would mask the sealed window as a definitive
	// UserNotFound, stripping the sealed marker finalizeIdentity stamps and
	// with it both the retryable 503 and the IdentityGated barrier
	// bootstrap fallback that end the window.
	if errors.Is(err, tenant.ErrTenantSealed) {
		return nil, err
	}

	// Primary failed with a transient error; try the fallback, but ONLY for the
	// tenant it holds. The fallback is confined to the system tenant's identity
	// namespace (see WithUserServiceFallback), so for any other tenant its
	// "not found" is not an answer about that tenant at all -- and treating it
	// as authoritative turned a slow ReadIndex into a definitive 403 for a
	// correctly enrolled user. For those tenants the primary's transient error
	// stands, and the caller gets the retryable 503 it describes.
	if hasFallback {
		fallbackCtx, cancel := context.WithTimeout(ctx, authFallbackTimeout)
		u, ferr := key.get(fallbackCtx, m.usersFallback, tenantID)
		cancel()
		if ferr == nil {
			slog.Debug("auth/middleware: used fallback user store",
				"user_id", key.id, "username", key.username, "tenant", tenantID)
			return u, nil
		}
		// If fallback also returns UserNotFoundError, use that.
		if errors.As(ferr, &unf) {
			return nil, ferr
		}
	}

	// Both primary and fallback failed (or no fallback configured).
	return nil, err
}

// authorize checks whether the identity is permitted to perform the
// action on the resource, and optionally records the decision in the
// audit log.
//
// The permission.IdentityGated sentinel short-circuits the RBAC check:
// possession of an authenticated identity is the only middleware
// requirement, and the binding authorization (officer/custodian registry
// lookup, certificate-thumbprint match, nonce-signature or factor
// verification) is enforced at the handler layer. Security Officers and
// custodians are enrolled in the ceremony registry — not the RBAC user
// store, which does not yet exist during sealed-window registration — so a
// role-permission check can never authorize them. The decision is still
// audited.
func (m *AuthMiddleware) authorize(ctx context.Context, identity *auth.Identity, perm permission.Permission) error {
	// Rate limiting runs FIRST, ahead of every other branch below, including
	// IdentityGated and the tenant-IAM-sealed allowance: a caller within its
	// quota reaches exactly the same authorization outcome as before #201,
	// and a caller over it is refused before the RBAC/ABAC authorizer or the
	// audit logger's user-store-adjacent lookups do any further work on its
	// behalf. It is a no-op whenever rate limiting is not configured (see
	// checkRateLimit) or perm carries no declared Policy -- a Policy is an
	// explicit per-permission opt-in, not a default, so admin:health and
	// every other permission behave exactly as before #201 until an owner
	// declares one.
	//
	// A delegated identity's certificate is verified again first: the
	// identity is not the caller it names once that certificate is revoked
	// or past its lifetime (revalidateDelegation), and is refused, audited,
	// before any quota is spent on it.
	if identity != nil {
		if err := m.revalidateDelegation(ctx, identity); err != nil {
			if auditErr := m.auditDecision(ctx, identity, perm, err); auditErr != nil {
				return auditErr
			}
			return err
		}
		// The buckets are charged, and a refusal audited, under the
		// normalized tenant the refusal names.
		limited := rateLimitIdentity(identity)
		if err := m.checkRateLimits(ctx, limited, perm); err != nil {
			if auditErr := m.auditDecision(ctx, limited, perm, err); auditErr != nil {
				return auditErr
			}
			return err
		}
	}

	err := m.decide(ctx, identity, perm)
	if errors.Is(err, errUnauditedUnauthenticated) {
		return auth.ErrUnauthenticated
	}
	if err == nil {
		// The attested-caller gate runs only on a request the decision
		// GRANTED -- through RBAC, the IdentityGated sentinel or the sealed
		// tenant's admin:health allowance: it is a second condition on
		// admission, never a substitute for the first, and a request already
		// refused costs no verification. It is not part of decide because it
		// has side effects on a refusal (its own log line and audit record),
		// and it is a property of the caller's connection, not of the tenant a
		// request names, so AuthorizeTenantTarget's re-check does not repeat it.
		//
		// The open-verbs check comes before it for the same reasons, and
		// first because it asks no verifier. An open verb the gate also
		// guards still needs the gate's own verdict.
		err = m.checkPeerStanding(ctx, identity, perm)
		if err == nil {
			err = m.checkPeerAttestation(ctx, identity, perm)
		}
	}
	if auditErr := m.auditDecision(ctx, identity, perm, err); auditErr != nil {
		return auditErr
	}
	return err
}

// errUnauditedUnauthenticated marks decide's one outcome authorize() does not
// record: an IdentityGated request with no identity at all, refused before
// there is anything to attribute (the long-standing behaviour of that branch).
var errUnauditedUnauthenticated = errors.New("auth/middleware: unaudited unauthenticated")

// decide is the authorization decision itself -- the IdentityGated sentinel,
// the sealed-tenant-IAM answer, and the RBAC/ABAC authorizer -- with NO side
// effects: it charges no rate-limit token and writes no audit record.
// authorize() wraps it with both; AuthorizeTenantTarget wraps it with
// neither on a grant.
//
// The permission.IdentityGated sentinel short-circuits the RBAC check:
// possession of an authenticated identity is the only middleware
// requirement, and the binding authorization (officer/custodian registry
// lookup, certificate-thumbprint match, nonce-signature or factor
// verification) is enforced at the handler layer.
func (m *AuthMiddleware) decide(ctx context.Context, identity *auth.Identity, perm permission.Permission) error {
	// The tenant status gate runs at every decision, not only at
	// authentication: an identity authenticated while its tenant was active
	// -- an open SQL session, an embedded caller, a long-lived stream -- is
	// refused on its next operation once the tenant is suspended or disabled.
	// The system tenant is never gated, so its administrators keep
	// administering the tenant (see checkTenantActive).
	if identity != nil {
		if err := m.checkTenantActive(ctx, identity.TenantID); err != nil {
			return err
		}
	}
	if perm == permission.IdentityGated {
		if identity == nil {
			return errUnauditedUnauthenticated
		}
		// A delegation confers its scope and nothing else: the ceremony and
		// bootstrap verbs behind the sentinel are a holder's or an
		// administrator's, never a delegated service's.
		// Nor are they a service principal's of another tenant: only a policy
		// of the target tenant admits that one, and no policy names these verbs.
		if _, delegated := auth.DelegationOf(identity); delegated || foreignService(ctx, identity) {
			return auth.ErrUnauthorized
		}
		return nil
	}

	// An identity whose tenant IAM was unreachable because the tenant's
	// barrier is sealed on THIS node (see finalizeIdentity) can reach only
	// the IdentityGated bootstrap surface above, plus admin:health. Every
	// other permission is answered UNAVAILABLE, not denied: the sealed
	// state is transient on a follower awaiting tenant-key delivery (and
	// operator-resolvable everywhere else), so clients and polling
	// harnesses must see a retryable 503/UNAVAILABLE rather than a
	// definitive 403 computed from an empty role set the store never
	// actually served.
	//
	// Health needs no exemption here: it is a no-login verb on every
	// transport (pkg/api/publicverbs), served before authorization, so a
	// sealed tenant's SDK still opens the connection it needs to reach the
	// IdentityGated barrier status/unseal endpoints.
	if identity != nil && identity.Metadata[tenantIAMSealedMetadataKey] == "true" {
		return &StoreUnavailableError{Err: tenant.ErrTenantSealed}
	}

	if err := m.authorizer.Authorize(ctx, identity, permission.Resource(perm), permission.Action(perm)); err != nil {
		return err
	}
	// The gate above asked about the caller's own tenant. A service principal
	// admitted into another is held to that tenant's status as well, and
	// learns it only once admitted. The system tenant's principals are not
	// gated, as its administrators are not.
	if foreignService(ctx, identity) && !tenantid.IsSystem(identity.TenantID) {
		return m.checkTenantActive(ctx, tenant.FromContext(ctx))
	}
	return nil
}

// foreignService reports whether identity is a service principal acting in a
// tenant that is not its own: the one bound to ctx, which authorization
// decides against.
func foreignService(ctx context.Context, identity *auth.Identity) bool {
	return auth.IsServicePrincipal(identity) &&
		tenantid.Normalize(identity.TenantID) != tenant.FromContext(ctx)
}

// AuthorizeTenantTarget is the handler-level check for an operation whose
// request names the tenant it reads or changes -- a tenant's own record (get,
// update, quotas, entitlements, delete) -- or, against the system tenant, the
// platform-wide tenant operations (AuthorizeTenantCreate, FilterTenantList).
//
// The transport's entry check (the gRPC interceptor, the REST route
// middleware, the QUIC dispatch check, the MCP tool check) authorized the
// route's permission against the caller's OWN tenant, which says nothing about
// the tenant the request names: a tenant-local Admin passed it against itself
// and could then read, change or delete ANY tenant. This re-runs the decision
// against the named tenant, so ScopeSelf admits a tenant acting on itself and
// the system-tenant rule admits the platform operator, and nothing else.
//
// PRECONDITION: the entry check has already run for this request, which
// charged its rate-limit token and recorded its grant. This re-check therefore
// charges no token and records no grant -- doing either again would bill one
// request twice and write two records for it. A REFUSAL is recorded, because
// it is new information the entry check's grant did not carry, under the same
// audit-failure policy authorize() applies. So is the grant of a service
// principal of another tenant, whose entry record does not name this tenant.
//
// Returns auth.ErrUnauthenticated when no identity is present in ctx.
func (m *AuthMiddleware) AuthorizeTenantTarget(ctx context.Context, tenantID string, perm permission.Permission) error {
	// A nil middleware means auth is disabled: every built-in tenant route
	// admits unconditionally under that condition (there is no identity on
	// the request to confine), and a caller reaching this method through
	// the apimodule.TenantTargetAuthorizer interface -- where a nil
	// *AuthMiddleware boxed into the interface is still a non-nil call
	// target -- must see the identical behavior rather than a panic.
	if m == nil {
		return nil
	}
	identity := auth.IdentityFromContext(ctx)
	if identity == nil {
		return auth.ErrUnauthenticated
	}
	ctx = tenant.WithTenantID(ctx, tenantID)
	if err := m.revalidateDelegation(ctx, identity); err != nil {
		if auditErr := m.auditDecision(ctx, identity, perm, err); auditErr != nil {
			return auditErr
		}
		return err
	}
	err := m.decide(ctx, identity, perm)
	if err == nil {
		if foreignService(ctx, identity) {
			return m.auditDecision(ctx, identity, perm, nil)
		}
		return nil
	}
	// ScopeSelf has no system-tenant lift (owner ruling, 2026-10-01): a
	// system-tenant identity reading or deleting ANOTHER tenant's registry
	// entry through tenants:read / tenants:delete is refused exactly like
	// any other tenant-local caller now. tenants:read:cross and
	// tenants:delete:cross are the named, ScopeCross replacements
	// (pkg/permission/cross_scope.go); they do not look at the target
	// tenant at all, so probing them against the system tenant is enough.
	if cross, ok := tenantAdminCrossFallback[perm]; ok && ClassifyAuthError(err) == AuthFailureUnauthorized {
		if cerr := m.decide(tenant.WithTenantID(ctx, tenantid.System), identity, cross); cerr == nil {
			if !tenantIAMRecordCross[cross] {
				return nil
			}
			// Only a :cross holder gets here, so the refusal discloses the
			// target's policy to nobody else.
			if err = m.checkCrossReadIsolation(ctx, identity, tenantid.Normalize(tenantID), cross); err == nil {
				return nil
			}
		}
	}
	if auditErr := m.auditDecision(ctx, identity, perm, err); auditErr != nil {
		return auditErr
	}
	return err
}

// tenantAdminCrossFallback maps a tenant-admin ScopeSelf permission to the
// ScopeCross permission that lets the system tenant reach another tenant's
// registry entry through it (AuthorizeTenantTarget). tenants:update has no
// entry: it covers only a tenant's own display name (owner documentation,
// docs/multi-tenancy/engineering.md "Tenant-administration authorization"),
// and the system tenant has no cross replacement for it.
var tenantAdminCrossFallback = map[permission.Permission]permission.Permission{
	permission.TenantsRead:            permission.TenantsReadCross,
	permission.TenantsDelete:          permission.TenantsDeleteCross,
	permission.TenantsUpdate:          permission.TenantsUpdateCross,
	permission.TenantsSetRegistration: permission.TenantsSetRegistrationCross,
	permission.TenantsSetEnrollment:   permission.TenantsSetEnrollmentCross,
}

// tenantIAMRecordCross is the :cross permissions of tenantAdminCrossFallback
// that reach a record the tenant's own IAM store holds, not its registry
// entry in the system tenant. Such a record is reachable from outside the
// tenant only under an effective operator-access policy, as its users and
// roles are (checkCrossReadIsolation).
var tenantIAMRecordCross = map[permission.Permission]bool{
	permission.TenantsSetEnrollmentCross: true,
}

// targetTenantAuditKey is the metadata key under which the record of a call by
// a service principal of another tenant names the tenant it acted in.
const targetTenantAuditKey = "target_tenant"

// auditDecision records an authorization decision in the audit log when a
// logger is configured. A nil err is recorded as success, non-nil as denied.
//
// It returns a non-nil *audit.GateError -- wrapping whatever the sink
// reported, typically an *audit.WriteError -- when the record could NOT be
// written and the configured policy is audit.FailClosed. authorize() returns
// that error instead of the decision it was about to return, so the request is
// refused. Under audit.FailOpen it returns nil and the decision stands.
//
// The refusal is UNIFORM: it does not matter whether the decision being
// recorded was a grant, a denial, a rate-limit refusal or a sealed-tenant
// 503. "We answer only what we could record" is a property an auditor can
// state and a reader can check; "we answer only what we could record, except
// when we were going to refuse anyway" is four rules that will drift. The
// dangerous case is the unrecorded grant, and carving out the others buys
// nothing -- every one of them refuses the caller either way.
//
// THE AUDIT OF THE AUDIT. This refusal cannot itself be audited: the only
// sink is the one that just failed, and writing to it again would be a retry
// this feature explicitly forbids, on a sink that has already said no. So the
// event is recorded on two planes that do not depend on the audit plane --
// the qrdb_auth_audit_write_failures_total counter and an slog.Error on the
// operational log stream. During an audit outage the trail therefore has a
// GAP BY CONSTRUCTION; what the counter guarantees is that the gap is
// visible and measurable rather than silent, and the hash chain guarantees
// the gap cannot be back-filled with forged records.
func (m *AuthMiddleware) auditDecision(ctx context.Context, identity *auth.Identity, perm permission.Permission, err error) error {
	// Every use of a delegation is recorded in the delegating tenant's
	// trail, whatever the configured policy: a delegated request is refused
	// when there is no logger to record it, or when the record cannot be
	// written. FailOpen is an operator's choice about the operator's own
	// trail; it does not extend to acting on a tenant's behalf unrecorded.
	// A tenant service ceremony is held to the same rule: the node acts
	// inside a tenant on the tenant's users, so its decisions are never
	// made unrecorded either.
	delegationMeta, delegated := delegationAuditMetadata(identity)
	ceremony := auth.IsTenantServiceCeremony(identity)
	if m.audit == nil {
		if delegated {
			return &audit.GateError{Component: authorizeComponent, Err: &DelegationUnauditedError{}}
		}
		if ceremony {
			return &audit.GateError{Component: authorizeComponent, Err: &CeremonyUnauditedError{}}
		}
		return nil
	}

	// A NIL IDENTITY IS RECORDED, NOT DEREFERENCED AND NOT SKIPPED.
	//
	// authorize() admits a nil identity -- it guards on it three separate
	// times (the rate-limit check, the IdentityGated branch, the
	// tenant-IAM-sealed branch) -- and then reaches here, where reading
	// identity.Subject would panic. Every transport that calls authorize()
	// today refuses a nil identity before doing so (grpc.go:77, grpc.go:212,
	// rest.go:222, quic.go:44, mcp.go:38, AuthorizeTenant), so the panic is
	// not live on any path a request can take. It is guarded anyway: a
	// function that defends against nil three times and then dereferences is
	// one edit away from being wrong, and go-qrdb#335 is the change that makes
	// a wired audit logger the universal case rather than the configured one.
	//
	// SKIPPING the record was the other option and is the wrong one here. An
	// unattributable authorization decision is more interesting to an auditor,
	// not less, and silently not recording it is the exact failure mode this
	// issue exists to remove. anonymousActor is a sentinel rather than an
	// empty string so the record cannot be confused with an identity that
	// simply carried no subject.
	subject, tenantID := anonymousActor, ""
	if identity != nil {
		subject, tenantID = identity.Subject, identity.TenantID
	}

	result := audit.ResultSuccess
	if err != nil {
		result = audit.ResultDenied
	}

	// A tenant service ceremony decision is marked as one, so the trail tells
	// it apart from a delegated or system decision by the same principal.
	if ceremony {
		if delegationMeta == nil {
			delegationMeta = make(map[string]string, 1)
		}
		delegationMeta[auth.PrincipalKindMetadataKey] = auth.TenantServiceCeremonyKind
	}

	// A decision Admit is making names the method and the transport it was
	// called on, so the trail says which operation was refused, not only
	// which permission it is served under.
	delegationMeta = withAdmittedCallMetadata(ctx, delegationMeta)

	// The entry's tenant is the caller's own. A service principal acting in
	// another tenant has that one named beside it.
	if foreignService(ctx, identity) {
		if delegationMeta == nil {
			delegationMeta = make(map[string]string, 1)
		}
		delegationMeta[targetTenantAuditKey] = tenant.FromContext(ctx)
	}

	entry := &audit.Entry{
		Timestamp: time.Now().UTC(),
		Subject:   subject,
		TenantID:  tenantID,
		Action:    "auth.authorize",
		Resource:  perm.String(),
		Result:    result,
		Metadata:  delegationMeta,
	}

	auditErr := m.audit.Log(ctx, entry)
	if auditErr == nil {
		return nil
	}

	policy := m.auditFailure
	if delegated || ceremony {
		policy = audit.FailClosed
	}
	auditWriteFailures().With(auditFailureOutcomes[policy]).Inc()

	slog.Error("auth/middleware: audit log failed",
		"error", auditErr,
		"subject", subject,
		"tenant", tenantID,
		"permission", perm.String(),
		"policy", policy.String(),
	)

	if policy == audit.FailOpen {
		return nil
	}
	return &audit.GateError{Component: authorizeComponent, Err: auditErr}
}

// withAdmittedCallMetadata adds, to meta, the method and transport of the call
// Admit is deciding, when ctx carries one, so every record a decision writes
// (auth.authorize and auth.peer_attestation alike) names the operation and
// not only its permission (#2612). meta may be nil; the result is nil only
// when meta was nil and ctx carries no admitted call.
func withAdmittedCallMetadata(ctx context.Context, meta map[string]string) map[string]string {
	call, ok := admittedCall(ctx)
	if !ok {
		return meta
	}
	if meta == nil {
		meta = make(map[string]string, 2)
	}
	meta[admitMethodAuditKey] = call.Method
	meta[admitTransportAuditKey] = string(call.Transport)
	return meta
}

// AuditCeremonyRefusal records the refusal of method to a tenant service
// ceremony identity before the call reached authorization: a method outside
// the ceremony set, a grant the identity does not hold, a context past its
// lifetime, a tenant no longer active, or a tenant overridden after mint.
// The entry carries the ceremony marker (principal_kind
// tenant-service-ceremony), the method and the refusal's reason.
//
// It returns nil when the record was written, and otherwise the reason it
// was not (no audit logger: *CeremonyUnauditedError; a failed write: the
// write's error), each wrapped in an *audit.GateError. The call is refused
// either way; the caller joins this error to its refusal so an unrecorded
// refusal is visible.
func (m *AuthMiddleware) AuditCeremonyRefusal(ctx context.Context, identity *auth.Identity, method string, refusal error) error {
	if m == nil || m.audit == nil {
		return &audit.GateError{Component: authorizeComponent, Err: &CeremonyUnauditedError{}}
	}
	subject, tenantID := anonymousActor, ""
	if identity != nil {
		subject, tenantID = identity.Subject, identity.TenantID
	}
	meta := map[string]string{
		auth.PrincipalKindMetadataKey: auth.TenantServiceCeremonyKind,
		"method":                      method,
	}
	if refusal != nil {
		meta["reason"] = refusal.Error()
	}
	entry := &audit.Entry{
		Timestamp: time.Now().UTC(),
		Subject:   subject,
		TenantID:  tenantID,
		Action:    "auth.ceremony",
		Resource:  method,
		Result:    audit.ResultDenied,
		Metadata:  meta,
	}
	auditErr := m.audit.Log(ctx, entry)
	if auditErr == nil {
		return nil
	}
	auditWriteFailures().With(auditFailureOutcomes[audit.FailClosed]).Inc()
	slog.Error("auth/middleware: audit log of a ceremony refusal failed",
		"error", auditErr,
		"subject", subject,
		"tenant", tenantID,
		"method", method,
	)
	return &audit.GateError{Component: authorizeComponent, Err: auditErr}
}

// anonymousActor is the Subject recorded for an authorization decision that
// reached the audit log with no identity attached.
//
// It is a sentinel, not the empty string: an empty Subject already occurs
// legitimately (a first-boot bootstrap write, a certificate with no CN), and
// an auditor must be able to tell "no identity was present" from "the identity
// present had no subject". The angle brackets cannot appear in a certificate
// CN, a SPIFFE SAN or a username, so it cannot be forged by a caller naming
// itself this.
const anonymousActor = "<anonymous>"

// AuthorizeTenant authorizes the authenticated identity in ctx to perform a
// tenant-scoped operation against an explicit target tenant. It is intended
// for handlers where the true target tenant is carried in the request body
// or URL (for example the per-tenant barrier {id}) rather than implied by
// the identity's own tenant.
//
// The identity is read from the context (it must have been authenticated by
// the surrounding middleware). The target tenant is injected into the
// context so the RBAC authorizer's scope rule evaluates against the request
// target, not the ambient tenant. For a ScopeTenantOnly permission this
// denies the system tenant and any cross-tenant access; the decision is
// audited like any other authorize call.
//
// Returns auth.ErrUnauthenticated when no identity is present in ctx.
func (m *AuthMiddleware) AuthorizeTenant(ctx context.Context, targetTenantID string, perm permission.Permission) error {
	identity := auth.IdentityFromContext(ctx)
	if identity == nil {
		return auth.ErrUnauthenticated
	}
	ctx = tenant.WithTenantID(ctx, targetTenantID)
	return m.authorize(ctx, identity, perm)
}

// authMethod carries HOW a request authenticated, and — separately — whether
// that is something the caller could observe at all.
//
// The two facts must not share a representation. Encoding "unobservable" as an
// empty name let an authenticator that names itself "" be treated as
// unobservable and skip the policy check entirely, which is precisely the
// bypass the policy exists to prevent (Codex, PR #198). A flag cannot be
// produced by accident: only unknownMethod() sets it, and only the paths that
// genuinely cannot see a method call it — including an authenticator that
// says so through the typed auth.UnobservableMethodAuthenticator, never
// through its name.
type authMethod struct {
	name  string
	known bool
}

// knownMethod records a method the caller observed, whatever it is named.
func knownMethod(name string) authMethod { return authMethod{name: name, known: true} }

// unknownMethod records that the caller could not observe a method at all — a
// forwarded on-behalf assertion, a capability module's own session-token
// plane, or an embedder's authenticator that declares its tokens carry none
// (auth.UnobservableMethodAuthenticator). It is not "no method"; it is "not
// ours to know".
func unknownMethod() authMethod { return authMethod{} }

// chainMethod is the method an authenticator in the chain reports for the
// identity it just returned.
//
// KNOWN under its Name(), whatever the name turns out to be — including
// blank. The chain observed the method, so it must never be mistaken for one
// of the paths that could not: an authenticator whose Name() returns "" would
// otherwise take the unknown-method bypass and walk straight past a non-empty
// policy (Codex, PR #198).
//
// The one exception is explicit and typed: an authenticator implementing
// auth.UnobservableMethodAuthenticator and reporting true. Its tokens are
// minted by a host login ceremony that enforced the policy at issue, so
// checking them here would compare the policy against a method the token
// does not carry.
func chainMethod(authn auth.Authenticator) authMethod {
	if u, ok := authn.(auth.UnobservableMethodAuthenticator); ok && u.MethodUnobservable() {
		return unknownMethod()
	}
	return knownMethod(authn.Name())
}

// checkAuthMethod applies CheckAuthMethod to the method the authenticator
// chain observed. It adds exactly one case to CheckAuthMethod's rule: an
// UNOBSERVABLE method is permitted. Only the authenticator chain qrdb owns can
// name the method; a forwarded on-behalf assertion and a capability module's
// session token cannot, and refusing them on a policy qrdb could not evaluate
// would deny a request on no evidence. The layer that ran that ceremony is the
// one that must enforce the policy there — through CheckAuthMethod.
func checkAuthMethod(u *user.User, method authMethod) error {
	if !method.known {
		return nil
	}
	return CheckAuthMethod(u, method.name)
}

// checkUnresolvedPeerCred refuses a peer-credential login whose mapped
// account did not resolve: the account does not exist (never created, or
// deleted) or no user store is configured to resolve it. A peer credential
// names a local OS principal, not an account; the configured mapping is what
// turns it into one, so an identity whose account is absent has not
// identified anyone and is refused with auth.ErrPeerCredentialAccountMissing
// (UNAUTHENTICATED) rather than admitted unresolved, where an ABAC
// subject.authenticated allow could still grant it. Every other method keeps
// the unresolved-account rule of finalizeIdentity. An account that cannot be
// looked up because its tenant's IAM is sealed is checkSealedPeerCred's case.
func checkUnresolvedPeerCred(method authMethod) error {
	if method.known && method.name == auth.MethodPeerCred {
		return auth.ErrPeerCredentialAccountMissing
	}
	return nil
}

// checkSealedPeerCred refuses a peer-credential login whose tenant's IAM is
// sealed (sealed is the lookup's tenant.ErrTenantSealed). The mapped account
// cannot be read, so it cannot be shown to exist, be enabled or permit the
// peer-credential method; admitting the identity unenriched, as the sealed
// window admits every other method, would let a mapping to a deleted,
// disabled or mTLS-only account reach the sealed-window barrier status and
// unseal fallback. It is answered with *StoreUnavailableError wrapping the
// sealed error, the retryable sealed answer (pkg/api/errclass), never an
// admission. Every other method keeps the sealed-window behaviour.
func checkSealedPeerCred(method authMethod, sealed error) error {
	if method.known && method.name == auth.MethodPeerCred {
		return &StoreUnavailableError{Err: sealed}
	}
	return nil
}

// CheckAuthMethod enforces u's permitted-authentication-method policy
// (user.User.AuthMethods) against method, the method that actually
// authenticated the request. It returns nil when the method is permitted and
// an *AuthMethodNotPermittedError when it is not.
//
// It is THE rule, exported so a layer that runs its own login ceremony — a
// capability's PIV or WebAuthn handler, an authenticator that resolves the
// account itself — applies the same policy the middleware does instead of
// restating it. The middleware calls it for every method its own
// authenticator chain observes.
//
// It permits the request when u is nil or its policy is EMPTY. User.AuthMethods
// empty means qrdb states no restriction, so every account written before the
// field existed keeps working. Enforcing an empty list as "nothing is allowed"
// would lock out the entire fleet the moment this shipped.
//
// Everything else FAILS CLOSED, including a blank or unnormalizable method
// name: it cannot match any stored policy entry, and this is an
// authentication gate.
//
// Both sides are compared in canonical form (auth.CanonicalAuthMethod), so a
// policy stored as "webauthn" matches an authenticator named "WebAuthn".
// Normalizing only one side is how a policy silently stops matching the thing
// it was written to allow. The vocabulary is enforced when a policy is
// WRITTEN, not here, so a stored entry predating it still matches. Spell the
// method with auth.MethodMTLS, auth.MethodPIV or auth.MethodWebAuthn.
func CheckAuthMethod(u *user.User, method string) error {
	if u == nil || len(u.AuthMethods) == 0 {
		return nil
	}
	refuse := func(name string) error {
		return &AuthMethodNotPermittedError{
			Username:  u.Username,
			TenantID:  u.TenantID,
			Method:    name,
			Permitted: u.AuthMethods,
		}
	}
	name := auth.CanonicalAuthMethod(method)
	if name == "" {
		// A blank method name matches nothing. A misconfigured authenticator
		// must not become a way past the policy.
		return refuse(method)
	}
	for _, permitted := range u.AuthMethods {
		// The stored entry is compared in canonical form too, and is NOT
		// checked against the vocabulary: a policy written before the
		// vocabulary was enforced must keep admitting the method it names.
		if auth.CanonicalAuthMethod(permitted) == name {
			return nil
		}
	}
	return refuse(name)
}
