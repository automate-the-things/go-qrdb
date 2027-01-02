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

// Package wiring is the single, shared constructor for the production auth
// enforcement stack — RBAC authorizer, optional ABAC decorator, mTLS
// authenticator, and the resulting AuthMiddleware — that gates every
// permission-checked route on go-qrdb's unified multi-protocol server
// (REST, gRPC, unix, QUIC, MCP, MySQL, PostgreSQL).
//
// cmd/qrdbd/start.go and sdk/go/node.Node both call BuildAuthMiddleware so
// that a daemon-run node (qrdbd) and a node embedded by a downstream binary
// (go-xkms's xkmsd, go-quicbaas's quicbaasd via NewStandaloneNode /
// NewClusteredNode) enforce authentication and authorization identically.
// Divergent wiring between the two paths is exactly how an embedded node
// previously served every RBAC-gated route unauthenticated: cmd/qrdbd/
// start.go built and installed server.WithAuthMiddleware, sdk/go/node/
// node.go never did.
package wiring

import (
	"context"
	"crypto/fips140"
	"errors"
	"slices"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// AuthorizerConfig configures the layered authorizer construction (RBAC,
// optionally decorated with ABAC) shared by BuildAuthMiddleware and any
// caller that needs the bare auth.Authorizer without a full AuthMiddleware
// (e.g. sdk/go/node's embedded in-process transport).
type AuthorizerConfig struct {
	// Authorizer, when non-nil, is used directly instead of constructing a
	// fresh RBAC[+ABAC] stack from RoleService/ABAC*, and RoleService is
	// then NOT required. This lets a caller that already built the
	// composed authorizer (e.g. sdk/go/node, so its embedded in-process
	// transport and the network-transport AuthMiddleware share the EXACT
	// SAME authorizer instance) reuse it rather than standing up a second,
	// independently-configured one. A live ABAC policy reload on the
	// shared instance then reaches every transport, keeping qrdb the
	// single authorization decision point.
	Authorizer auth.Authorizer

	// RoleService resolves an identity's roles into their granted
	// permissions. Required unless Authorizer is set.
	RoleService role.RoleServicer

	// RoleServiceFallback is an optional StaleRead-backed role store
	// consulted when RoleService fails to resolve permissions with a
	// transient error (Raft ReadIndex not yet warm, host draining). Nil
	// disables the fallback.
	RoleServiceFallback role.RoleServicer

	// StrictSeparation enables strict separation-of-duties posture
	// (rbac.WithStrictSeparation): the Owner convenience role is voided.
	// Callers resolve it with ResolveStrictSeparation.
	StrictSeparation bool

	// ABACEnabled activates the ABAC policy decorator layered over RBAC.
	// When false and ABACPolicies is empty, the RBAC authorizer is
	// returned undecorated.
	ABACEnabled bool

	// ABACPolicyDir is a directory of YAML ABAC policy files loaded when
	// ABACEnabled is true (or ABACPolicies is non-empty). Load or compile
	// failures abort construction (fail closed).
	ABACPolicyDir string

	// ABACPolicies are caller-supplied, programmatically constructed ABAC
	// policies (e.g. sdk/go/node's WithABACPolicies option). They compose
	// with ABACPolicyDir; either being non-empty activates the decorator.
	ABACPolicies []*abac.Policy

	// ServiceResolver resolves a policy's service subjects to the service
	// principal record. Nil: no policy allow applies to a service.
	ServiceResolver abac.ServiceResolver
}

// ResolveStrictSeparation is the one resolution of the strict
// separation-of-duties posture every composer passes to the authorizer, the
// auth middleware and tenant onboarding: the operator's
// auth.separation_of_duties, forced on under FIPS 140-3 mode
// (crypto/fips140.Enabled()). Config can only raise strictness.
func ResolveStrictSeparation(configured bool) bool {
	return resolveStrictSeparation(fips140.Enabled(), configured)
}

// resolveStrictSeparation is ResolveStrictSeparation over an explicit FIPS
// mode, so the forced-on path is testable without a FIPS process.
func resolveStrictSeparation(fipsMode, configured bool) bool {
	return fipsMode || configured
}

// BuildAuthorizer constructs the canonical RBAC[+ABAC] auth.Authorizer:
// rbac.New(cfg.RoleService, ...) optionally decorated via DecorateABAC. When
// cfg.Authorizer is non-nil it is returned directly and no new RBAC/ABAC
// stack is constructed (see AuthorizerConfig.Authorizer). Otherwise
// RoleService is required; its absence returns *MissingServiceError so a
// caller that intends to enforce authorization fails loudly rather than
// silently admitting every request.
func BuildAuthorizer(cfg AuthorizerConfig) (auth.Authorizer, error) {
	authz, _, err := buildAuthorizer(cfg)
	return authz, err
}

// buildAuthorizer is BuildAuthorizer that also returns the RBAC authorizer
// it built, nil when the embedder supplied the authorizer: a tenant's
// teardown invalidates its decision cache.
func buildAuthorizer(cfg AuthorizerConfig) (auth.Authorizer, *rbac.RBACAuthorizer, error) {
	if cfg.Authorizer != nil {
		return cfg.Authorizer, nil, nil
	}
	if cfg.RoleService == nil {
		return nil, nil, &MissingServiceError{Service: "role"}
	}

	rbacOpts := []rbac.Option{rbac.WithStrictSeparation(cfg.StrictSeparation)}
	if cfg.RoleServiceFallback != nil {
		rbacOpts = append(rbacOpts, rbac.WithRoleServiceFallback(cfg.RoleServiceFallback))
	}
	rbacAuthz := rbac.New(cfg.RoleService, rbacOpts...)

	authz, err := DecorateABAC(rbacAuthz, cfg.ABACEnabled, cfg.ABACPolicyDir, cfg.ABACPolicies,
		abac.WithServiceResolver(cfg.ServiceResolver))
	return authz, rbacAuthz, err
}

// DecorateABAC wraps inner with the ABAC policy decorator (abac.Decorate)
// when enabled is true or policies is non-empty; otherwise inner is
// returned unchanged (zero overhead, no decoration). policyDir and
// policies compose: both may be supplied together. Any load or compile
// failure is returned directly from pkg/auth/abac — already a typed error
// (e.g. *abac.PolicyDirError, *abac.PolicyParseError) — so callers fail
// closed rather than running with a partially applied policy set. extra is
// passed to abac.Decorate as it is.
func DecorateABAC(inner auth.Authorizer, enabled bool, policyDir string, policies []*abac.Policy, extra ...abac.Option) (auth.Authorizer, error) {
	if !enabled && len(policies) == 0 {
		return inner, nil
	}
	opts := make([]abac.Option, 0, 2+len(extra))
	opts = append(opts, extra...)
	if policyDir != "" {
		opts = append(opts, abac.WithPolicyDir(policyDir))
	}
	if len(policies) > 0 {
		opts = append(opts, abac.WithPolicies(policies))
	}
	return abac.Decorate(inner, opts...)
}

// AuthMiddlewareConfig configures the canonical mTLS-authenticated,
// RBAC[+ABAC]-authorized AuthMiddleware shared by cmd/qrdbd and any
// embedder of an SDK node (sdk/go/node).
type AuthMiddlewareConfig struct {
	// Enabled mirrors the operator's auth.enabled configuration. When
	// false, BuildAuthMiddleware returns (nil, nil): the caller must not
	// install the middleware on any transport, running unauthenticated by
	// explicit operator choice — never as a silent default.
	Enabled bool

	// Authorizer, when non-nil, is forwarded to BuildAuthorizer and used
	// directly instead of constructing a fresh RBAC[+ABAC] stack. See
	// AuthorizerConfig.Authorizer.
	Authorizer auth.Authorizer

	// RoleService and UserService back the RBAC authorizer and the
	// identity-enrichment/enabled-check respectively. UserService is
	// always required when Enabled is true, RoleService even when Authorizer
	// is set: every authenticated request's TenantOwner is decided against
	// it. Either missing requirement returns *MissingServiceError.
	RoleService role.RoleServicer
	UserService user.UserServicer

	// RoleServiceFallback and UserServiceFallback are optional
	// StaleRead-backed stores consulted when the primary linearizable
	// store fails with a transient error. See pkg/auth/middleware and
	// pkg/auth/rbac for the fallback rationale. Nil disables the
	// respective fallback (the SDK node's lifecycle.Node carries a single
	// Role/User service, so it always passes nil here).
	RoleServiceFallback role.RoleServicer
	UserServiceFallback user.UserServicer

	// GroupResolver is the IAM group store identity binding reads the
	// roles of a user's groups from (middleware.WithGroupResolver). Nil
	// leaves identities with their direct roles only.
	GroupResolver middleware.GroupResolver

	// StrictSeparation enables strict separation-of-duties posture: the
	// authorizer's (AuthorizerConfig.StrictSeparation) and the middleware's
	// SO-exclusive so-role gate (middleware.WithStrictSeparation).
	StrictSeparation bool

	// ClusterTrustDomain, when non-empty, pins the mTLS authenticator to a
	// SPIFFE trust domain (auth.NewMTLSAuthenticatorWithTrustDomain), the
	// cluster's own, which names no tenant; empty pins none and skips the
	// cluster checks of auth.TenantFromClientCert.
	ClusterTrustDomain string

	// Tenants is the tenant store the mTLS authenticator holds a
	// certificate's tenant to (auth.WithTenantDirectory): a certificate
	// whose OU and SPIFFE trust domain name a tenant this store does not
	// have is refused. Nil means the node has no tenant service and so no
	// tenant but the system tenant: a certificate naming any other is
	// refused.
	Tenants TenantGetter

	// CertProvider, when non-nil, turns on per-request certificate-revocation
	// enforcement: the mTLS authenticator consults it on every request and
	// refuses a peer whose serial has been revoked.
	//
	// Nil means revocation is RECORDED AND DISPLAYED BUT NOT ENFORCED — a
	// revoked certificate keeps authenticating until it expires. That is the
	// only posture available to a node with no certificate authority wired,
	// and it is a field rather than an implicit default so the choice is
	// visible at the wiring site.
	CertProvider cert.CertProvider

	// IssuerVerifier, when non-nil, enables the issuer-tenant binding check
	// (auth.WithIssuerVerifier): a verified client certificate's issuing CA
	// must be the cluster CA (Key A, any tenant) or the Key B CA registered
	// for the certificate's OWN claimed tenant.
	//
	// This MUST be the SAME *clienttrust.Pool instance the composer wired
	// onto its listener TLS config (pkg/clienttrust.Pool.Wire) and passed
	// to server.WithTLS -- the pool and the binding are the same object by
	// design (go-qrdb#560 review, B2-2), so Key B is never trusted at the
	// TLS layer without this check also being enforced here and in the
	// on-behalf forwarding path (WithIssuerVerifier on the AuthMiddleware
	// itself, set below). Passing a DIFFERENT Pool, or none at all, is a
	// wiring bug: every CA in the dynamic trust pool would authenticate any
	// tenant it names, unchecked.
	IssuerVerifier auth.IssuerVerifier

	// DelegatedPrincipal names the service principal the node accepts
	// tenant-issued delegations for (auth.WithDelegatedPrincipal): a client
	// certificate a tenant's own login CA signed, naming this principal and
	// the scope it may act with inside that tenant. Empty -- the default --
	// refuses every delegation. A delegation is also refused unless
	// IssuerVerifier, CertProvider (revocation) and AuditLogger are wired:
	// each is a check it cannot be admitted without.
	DelegatedPrincipal string

	// DelegatedPrincipals, when non-nil, is the lookup that says which
	// service principals the node accepts tenant-issued delegations for
	// (auth.WithDelegatedPrincipals), asked at every verification. It takes
	// the place of DelegatedPrincipal, which is then not consulted. The same
	// other checks must be wired.
	DelegatedPrincipals auth.DelegatedPrincipals

	// ServiceCredentials, when non-nil, is where the service principal of a
	// svc workload certificate, of a client credential and of a forwarded
	// service login is found. Nil refuses the certificates and accepts no
	// client credential.
	ServiceCredentials auth.ServiceCredentials

	// PendingTenantAdmins, when non-nil, confines the trust-on-first-init
	// window of a tenant barrier (middleware.WithPendingTenantAdmins): a
	// dedicated-isolation tenant onboarded with a first admin may have its
	// barrier initialized only with that admin's certificate, and under
	// MTLSBindingPolicy "required" a tenant onboarded with none may not have
	// it initialized by any certificate. qrdb's composers pass the node's
	// lifecycle.Node.PendingAdmins -- the store tenant onboarding writes.
	PendingTenantAdmins middleware.PendingTenantAdmins

	// PendingAdminCompleter, when non-nil beside PendingTenantAdmins, lets a
	// dedicated tenant's first admin authenticate on the request right after
	// the tenant create answered, before onboarding has written its account
	// (middleware.WithPendingAdminCompleter, go-qrdb#1851). qrdb's composers
	// pass the node's *lifecycle.Node.
	PendingAdminCompleter middleware.PendingAdminCompleter

	// FirstAdminPins, when non-nil, keeps that window confined once the
	// pending record is consumed (middleware.WithFirstAdminPins): a node
	// serving the barrier that initializes after the first admin's account
	// exists admits only the certificate pinned for the barrier at
	// onboarding. qrdb's composers pass the node's lifecycle.Node.BarrierInit.
	FirstAdminPins middleware.FirstAdminPins

	// TenantStatusReader is the tenant record store the auth chain refuses a
	// principal of a suspended or disabled tenant against
	// (middleware.WithTenantStatusReader), at every authentication and
	// authorization, through a cache bounded by middleware.TenantStatusTTL.
	// qrdb's composers pass the node's tenant servicer. Nil enforces no
	// tenant status.
	TenantStatusReader middleware.TenantStatusReader

	// CertTargetGuard is the certificate target guard users:add_cert_binding
	// is held to, the same one certs:issue and certs:enroll apply
	// (lifecycle.Node.CertTargets). Nil leaves add_cert_binding failing
	// closed.
	CertTargetGuard middleware.CertTargetGuard

	// RevocationCacheTTL is how long a NOT-REVOKED answer is cached on the
	// authentication path.
	//
	// IT IS A SECURITY WINDOW: the maximum time a certificate that has just
	// been revoked continues to authenticate on a node that had already seen
	// it. Zero or less disables caching of that answer, so every request
	// consults replicated state. It has no effect when CertProvider is nil.
	//
	// A REVOKED answer is cached without expiry and is unaffected by this
	// value, because revocation in go-qrdb is a one-way door (pkg/cert).
	RevocationCacheTTL time.Duration

	// ABACEnabled, ABACPolicyDir, and ABACPolicies configure the optional
	// ABAC decorator. See AuthorizerConfig.
	ABACEnabled   bool
	ABACPolicyDir string
	ABACPolicies  []*abac.Policy

	// ServiceResolver resolves a policy's service subjects. See
	// AuthorizerConfig.
	ServiceResolver abac.ServiceResolver

	// AuditLogger, when non-nil, records every authorization decision
	// (middleware.WithAuditLogger).
	AuditLogger audit.Logger

	// AuditFailurePolicy selects what the middleware does when AuditLogger
	// cannot record a decision (middleware.WithAuditFailurePolicy).
	//
	// The ZERO VALUE is audit.FailClosed, so an embedder that never sets this
	// field gets the secure posture -- the request is refused rather than
	// granted unrecorded. Resolve an operator's configured string with
	// audit.ParseFailurePolicy at the call site, which fails the boot on an
	// unrecognised value rather than guessing a posture.
	//
	// It is the SAME value the security-officer gate reads
	// (auth.WithSOAuditFailurePolicy, rest.WithAuditFailurePolicy): go-qrdb#445
	// ruled one posture across both assertions, so an embedder that resolves
	// auth.audit_failure_policy once must pass the result to all three.
	AuditFailurePolicy audit.FailurePolicy

	// MTLSBindingPolicy is the fleet-wide mTLS enrolment posture
	// (middleware.WithMTLSBindingPolicy). The ZERO VALUE is
	// auth.MTLSBindingRequired (go-qrdb#548): FedRAMP, HIPAA and PCI DSS 4.0
	// require possession-based authentication of every account, so an
	// embedder that never sets this field gets the compliant posture.
	// Resolve the operator's auth.mtls_binding_policy with
	// auth.ParseMTLSBindingPolicy, which fails the boot on an unrecognised
	// value. Every composer in this module enrols the bootstrap admin's
	// certificate as part of first boot so the default does not lock a fresh
	// node out of itself; firstboot.VerifyAdminCertBinding is the boot-time
	// check that proves it (go-qrdb#517, go-qrdb#548).
	MTLSBindingPolicy auth.MTLSBindingPolicy

	// PeerAttestation, when non-nil, installs the attested-caller gate
	// (middleware.WithPeerAttestationGate, go-qrdb#278): for its gated
	// permissions a request is admitted only when the injected verifier
	// reports the peer on the connection as currently attested. Build it with
	// middleware.NewPeerAttestationGate, which refuses an incomplete policy.
	// Nil -- the default -- gates nothing.
	PeerAttestation *middleware.PeerAttestationGate

	// PeerStanding, when its Registry is non-nil, restricts a peer the
	// Registry holds as without standing to the permissions and methods
	// OpenVerbs names, each up to its Policy (middleware.WithPeerStanding).
	// The limits run on RateLimiter, or on the limiter built in its absence,
	// in buckets apart from those of RateLimitPolicies. A nil Registry, the
	// default, restricts no one.
	PeerStanding struct {
		Registry  *peerstanding.Registry
		OpenVerbs *ratelimit.Registry
	}

	// RateLimitPolicies declares, per permission, the request-throttling
	// Policy go-qrdb#201's centralized rate limiter enforces
	// (middleware.WithRateLimitPolicies). Nil -- the default -- declares no
	// policy for any permission, so BuildAuthMiddleware installs no limiter
	// at all: rate limiting is an explicit per-permission opt-in an embedder
	// takes by constructing a *ratelimit.Registry and calling Register on
	// it, never a default this constructor imposes.
	RateLimitPolicies *ratelimit.Registry

	// RateLimiter overrides the enforcement engine RateLimitPolicies runs
	// against. Nil, with RateLimitPolicies non-nil, constructs the
	// production ratelimit.NewTokenBucketLimiter(); an embedder that already
	// runs one shared limiter across other subsystems may supply it here
	// instead so go-qrdb#201's mechanism reuses that instance rather than
	// starting a second background reaper goroutine and a second bucket set.
	// Ignored when RateLimitPolicies and PeerStanding.Registry are both nil.
	RateLimiter ratelimit.Limiter

	// ExtraAuthenticators places embedder-supplied authenticators in the
	// chain, each at an explicit position relative to the built-in mTLS
	// authenticator: before it, after it, or in its place
	// (auth.AuthenticatorChain gives the exact order). The chain stays one
	// ordered, first-success-wins list on every transport, so the position
	// decides which credential wins for a request that presents more than one.
	// A placement with no valid position fails BuildAuthMiddleware with
	// *auth.InvalidChainPositionError, and replacing mTLS with nothing fails
	// it with *auth.EmptyAuthenticatorChainError. This is the extension seam for credential schemes qrdb deliberately
	// does not implement itself — e.g. go-quicbaas passes its OAuth 2.1
	// bearer-token validator here when embedding qrdb, per the MCP
	// authorization specification. Each authenticator resolves whatever
	// carrier it needs from the request context
	// (auth.HTTPAuthorizationFromContext for the caller's Authorization
	// value, which REST and MCP fill from the header and gRPC and Unix from
	// the "authorization" metadata). One whose tokens carry no observable
	// login method implements auth.UnobservableMethodAuthenticator.
	ExtraAuthenticators []auth.AuthenticatorPlacement

	// PeerCredentials maps local Unix accounts (the connecting process's
	// uid or gid, read from the Unix socket with SO_PEERCRED) to go-qrdb
	// accounts. It is reachable on the Unix transport only, and names an
	// account, never a role: the bound account's roles decide. When
	// non-empty, a peer-credential authenticator is installed LAST in the
	// chain; empty installs nothing.
	PeerCredentials []auth.PeerCredentialMapping

	// WrapAuthorizer, when non-nil, decorates the fully built
	// RBAC[+ABAC] authorizer with embedder-supplied authorization logic.
	// The wrapper receives the inner authorizer and returns the one the
	// middleware will use, so custom logic (OAuth scope checks, external
	// policy engines) can compose over — and defer to — the built-in
	// stack instead of replacing it (use Authorizer to replace outright).
	// Returning nil from the wrapper is a wiring bug and fails closed
	// with *MissingServiceError.
	WrapAuthorizer func(inner auth.Authorizer) auth.Authorizer
}

// revocationChecker returns the auth.RevocationChecker for the given
// certificate provider, or a nil INTERFACE when there is no provider.
//
// The nil-interface return is the point of this function. cert.NewRevocationCache
// returns a typed nil pointer for a nil provider, and a typed nil pointer stored
// in an interface is not a nil interface: the authenticator's `revocation != nil`
// guard would pass and every request would call through a nil receiver. Returning
// the interface's own nil keeps "no provider" and "enforcement off" the same
// statement.
func revocationChecker(provider cert.CertProvider, ttl time.Duration) auth.RevocationChecker {
	cache := cert.NewRevocationCache(provider, ttl)
	if cache == nil {
		return nil
	}
	return cache
}

// BuildAuthMiddleware constructs the production AuthMiddleware: an mTLS
// authenticator, the RBAC[+ABAC] authorizer built via BuildAuthorizer, and
// user-store identity enrichment — the exact stack cmd/qrdbd/start.go
// installs on every transport via server.WithAuthMiddleware.
//
// When cfg.Enabled is false, BuildAuthMiddleware returns (nil, nil): the
// caller must skip installing the middleware, matching qrdbd's own
// --auth-enabled=false posture (auth explicitly disabled by the operator).
// A method rule in cfg.RateLimitPolicies is then refused with
// *ratelimit.UnenforcedMethodRuleError, naming no listener: without the
// middleware no call would charge it. The registry is read, not frozen.
// When cfg.Enabled is true, UserService is always REQUIRED, and RoleService
// is required unless cfg.Authorizer is set: their absence returns a
// *MissingServiceError so an embedder (e.g. an SDK node whose service graph
// failed to construct one of them) fails loudly at boot instead of
// silently serving every request unauthenticated.
// TenantGetter reads a tenant's record; tenant.TenantServicer implements it.
// A tenant that does not exist is tenant.ErrTenantNotFound.
type TenantGetter interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// tenantDirectory is the auth.TenantDirectory over a TenantGetter. With no
// getter it knows no tenant.
type tenantDirectory struct {
	tenants TenantGetter
}

// Compile-time interface check.
var _ auth.TenantDirectory = tenantDirectory{}

// TenantExists reports whether tenantID has a tenant record.
func (d tenantDirectory) TenantExists(ctx context.Context, tenantID string) (bool, error) {
	if d.tenants == nil {
		return false, nil
	}
	info, err := d.tenants.GetTenant(ctx, tenantID)
	if errors.Is(err, tenant.ErrTenantNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return info != nil, nil
}

// unauthenticatedMethodRuleError returns the refusal of the first method rule,
// in name order, in policies, and nil when it declares none. The rules are
// read through ratelimit.Registry.MethodEntries, which does not freeze them:
// building the middleware starts no server, so the caller's registry stays
// open (the node fixes it when its server starts). A nil policies declares
// none.
func unauthenticatedMethodRuleError(policies *ratelimit.Registry) error {
	rules := policies.MethodEntries()
	if len(rules) == 0 {
		return nil
	}
	methods := make([]string, 0, len(rules))
	for m := range rules {
		methods = append(methods, m)
	}
	slices.Sort(methods)
	// No Transport: with authentication disabled no listener admits through
	// the middleware, so none enforces the rule.
	return &ratelimit.UnenforcedMethodRuleError{Method: methods[0]}
}

func BuildAuthMiddleware(cfg AuthMiddlewareConfig) (*middleware.AuthMiddleware, error) {
	if !cfg.Enabled {
		// No middleware runs without authentication, so a method rule the
		// caller supplied would be dropped with it and never charged: it is
		// refused, not discarded (#2632).
		if err := unauthenticatedMethodRuleError(cfg.RateLimitPolicies); err != nil {
			return nil, err
		}
		return nil, nil
	}
	// The role store is required even when an embedder supplies its own
	// Authorizer: every authenticated request's TenantOwner is decided
	// against it (role.IsTenantOwner), and an identity whose ownership cannot
	// be decided is never admitted as "not owner".
	if cfg.RoleService == nil {
		return nil, &MissingServiceError{Service: "role"}
	}
	if cfg.UserService == nil {
		return nil, &MissingServiceError{Service: "user"}
	}

	authorizer, rbacAuthz, err := buildAuthorizer(AuthorizerConfig{
		Authorizer:          cfg.Authorizer,
		RoleService:         cfg.RoleService,
		RoleServiceFallback: cfg.RoleServiceFallback,
		StrictSeparation:    cfg.StrictSeparation,
		ABACEnabled:         cfg.ABACEnabled,
		ABACPolicyDir:       cfg.ABACPolicyDir,
		ABACPolicies:        cfg.ABACPolicies,
		ServiceResolver:     cfg.ServiceResolver,
	})
	if err != nil {
		return nil, err
	}

	// mTLS is the ONE first-contact authenticator every transport shares:
	// it authenticates the admin client certificate firstboot issues and
	// binds via Subject CN, the same identifier BindAdminCert's SPKI
	// thumbprint indexes the admin user under (see pkg/firstboot). Pin
	// the operator-configured SPIFFE trust domain when set so the
	// authenticator derives the tenant from the peer certificate's
	// tenant-scoped SPIFFE SAN and rejects foreign trust domains
	// (fail-closed).
	//
	// It is also where certificate revocation is ENFORCED. cert.RevocationCache
	// is nil when no CertProvider is wired, and auth.WithRevocationChecker of a
	// nil checker leaves enforcement off — the same posture as before, reached
	// explicitly.
	revocation := revocationChecker(cfg.CertProvider, cfg.RevocationCacheTTL)
	mtlsOpts := []auth.MTLSOption{
		auth.WithRevocationChecker(revocation),
		auth.WithTenantDirectory(tenantDirectory{tenants: cfg.Tenants}),
	}
	if cfg.IssuerVerifier != nil {
		mtlsOpts = append(mtlsOpts, auth.WithIssuerVerifier(cfg.IssuerVerifier))
	}
	if cfg.DelegatedPrincipal != "" {
		mtlsOpts = append(mtlsOpts, auth.WithDelegatedPrincipal(cfg.DelegatedPrincipal))
	}
	if cfg.DelegatedPrincipals != nil {
		mtlsOpts = append(mtlsOpts, auth.WithDelegatedPrincipals(cfg.DelegatedPrincipals))
	}
	if cfg.ServiceCredentials != nil {
		mtlsOpts = append(mtlsOpts, auth.WithServiceCredentials(cfg.ServiceCredentials))
	}
	mtlsAuthenticator := auth.NewMTLSAuthenticator(mtlsOpts...)
	if cfg.ClusterTrustDomain != "" {
		mtlsAuthenticator = auth.NewMTLSAuthenticatorWithTrustDomain(cfg.ClusterTrustDomain, mtlsOpts...)
	}
	// The embedder's authenticators take the positions they asked for around
	// mTLS -- or its place -- in the one chain every transport shares.
	chain, err := auth.AuthenticatorChain(mtlsAuthenticator, cfg.ExtraAuthenticators)
	if err != nil {
		return nil, err
	}
	if cfg.ServiceCredentials != nil {
		chain = append(chain, auth.NewServiceCredentialAuthenticator(cfg.ServiceCredentials, tenantDirectory{tenants: cfg.Tenants}))
	}
	// The Unix socket's peer-credential identity goes LAST, after mTLS and
	// every embedder placement: an explicit credential (a certificate or a
	// bearer token) wins over the ambient identity of the connecting
	// process. Only the Unix transport binds a peer credential, so on every
	// other transport it declines (auth.ErrUnauthenticated), and the chain
	// never lets that decline mask an earlier method's error: an mTLS
	// revocation-lookup failure stays the retryable unavailable answer.
	if len(cfg.PeerCredentials) > 0 {
		chain = append(chain, auth.NewPeerCredentialAuthenticator(cfg.PeerCredentials))
	}

	if cfg.WrapAuthorizer != nil {
		authorizer = cfg.WrapAuthorizer(authorizer)
		if authorizer == nil {
			return nil, &MissingServiceError{Service: "wrapped authorizer"}
		}
	}

	opts := make([]middleware.Option, 0, len(chain)+12)
	for _, a := range chain {
		opts = append(opts, middleware.WithAuthenticator(a))
	}
	opts = append(opts,
		middleware.WithUserService(cfg.UserService),
		middleware.WithRoleResolver(cfg.RoleService),
		// The SAME checker on both, sharing one cache: the on-behalf
		// forwarding path never runs the authenticator chain, so it needs the
		// gate wired separately or a revoked cluster node keeps forwarding.
		middleware.WithRevocationChecker(revocation),
		// The authenticator itself, not one like it: an in-process check of
		// a certificate shares its trust pool, tenants and revocation cache.
		middleware.WithClientCertificateVerifier(mtlsAuthenticator),
		middleware.WithMTLSBindingPolicy(cfg.MTLSBindingPolicy),
		middleware.WithPeerAttestationGate(cfg.PeerAttestation),
		middleware.WithStrictSeparation(cfg.StrictSeparation),
	)
	if cfg.IssuerVerifier != nil {
		// The SAME verifier gates the on-behalf forwarding path
		// (authenticateOnBehalf), which bypasses the authenticator chain
		// entirely and so does not inherit the mTLS authenticator's own
		// check above (go-qrdb#560 review, B2-1).
		opts = append(opts, middleware.WithIssuerVerifier(cfg.IssuerVerifier))
	}
	if cfg.DelegatedPrincipal != "" || cfg.DelegatedPrincipals != nil {
		// A forwarded delegated request is verified by the same
		// authenticator a presented delegation is, on this node.
		opts = append(opts, middleware.WithDelegationVerifier(mtlsAuthenticator))
	}
	if cfg.ServiceCredentials != nil {
		opts = append(opts, middleware.WithServiceCredentials(cfg.ServiceCredentials))
	}
	if cfg.CertTargetGuard != nil {
		opts = append(opts, middleware.WithCertTargetGuard(cfg.CertTargetGuard))
	}
	if cfg.PendingTenantAdmins != nil {
		opts = append(opts, middleware.WithPendingTenantAdmins(cfg.PendingTenantAdmins))
	}
	if cfg.PendingAdminCompleter != nil {
		opts = append(opts, middleware.WithPendingAdminCompleter(cfg.PendingAdminCompleter))
	}
	if cfg.FirstAdminPins != nil {
		opts = append(opts, middleware.WithFirstAdminPins(cfg.FirstAdminPins))
	}
	if cfg.TenantStatusReader != nil {
		status := middleware.NewTenantStatusCache(cfg.TenantStatusReader, middleware.TenantStatusTTL)
		opts = append(opts, middleware.WithTenantStatusReader(status))
		// The tenant service this gate reads revokes through it: a deleted
		// tenant's credentials are refused at once (go-qrdb#1788).
		var decisions any
		if rbacAuthz != nil {
			decisions = rbacAuthz
		}
		wireCredentialTeardown(cfg.TenantStatusReader, status, decisions)
		// A cross-tenant read reaches only an operator-access tenant, decided
		// against the tenant servicer itself (uncached); without it every
		// cross read is refused.
		if r, ok := cfg.TenantStatusReader.(middleware.IsolationPolicyReader); ok {
			opts = append(opts, middleware.WithIsolationPolicyReader(r))
		}
	}
	if cfg.UserServiceFallback != nil {
		opts = append(opts, middleware.WithUserServiceFallback(cfg.UserServiceFallback))
	}
	if cfg.RoleServiceFallback != nil {
		opts = append(opts, middleware.WithRoleResolverFallback(cfg.RoleServiceFallback))
	}
	if cfg.GroupResolver != nil {
		opts = append(opts, middleware.WithGroupResolver(cfg.GroupResolver))
	}
	if cfg.AuditLogger != nil {
		opts = append(opts,
			middleware.WithAuditLogger(cfg.AuditLogger),
			// Applied only alongside a logger: the option's warning names a
			// property that a middleware with no audit logger at all never had
			// to give up, and emitting it there would train operators to
			// ignore it.
			middleware.WithAuditFailurePolicy(cfg.AuditFailurePolicy),
		)
	}
	if cfg.RateLimitPolicies != nil || cfg.PeerStanding.Registry != nil {
		limiter := cfg.RateLimiter
		if limiter == nil {
			limiter = ratelimit.NewTokenBucketLimiter()
		}
		opts = append(opts, middleware.WithRateLimiter(limiter))
	}
	if cfg.RateLimitPolicies != nil {
		opts = append(opts, middleware.WithRateLimitPolicies(cfg.RateLimitPolicies))
	}
	if cfg.PeerStanding.Registry != nil {
		opts = append(opts, middleware.WithPeerStanding(cfg.PeerStanding.Registry, cfg.PeerStanding.OpenVerbs))
	}

	return middleware.New(authorizer, opts...), nil
}
