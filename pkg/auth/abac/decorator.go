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

package abac

import (
	"context"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/internal/impliedgrant"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Option configures the Decorator returned by Decorate.
type Option func(*decoratorOptions)

// decoratorOptions collects the policy sources supplied to Decorate.
type decoratorOptions struct {
	policyDirs []string
	policies   []*Policy
	liveReload bool
	services   ServiceResolver
}

// WithPolicyDir loads every YAML policy file directly inside dir at
// construction time. The loaded policies form the initial active set; call
// Decorator.Reload (see WithLiveReload) to replace it later without
// restarting the embedding process.
func WithPolicyDir(dir string) Option {
	return func(o *decoratorOptions) { o.policyDirs = append(o.policyDirs, dir) }
}

// WithPolicies injects already-constructed policies. Intended for embedded
// hosts (xkms, quicbaas) and tests that build policies programmatically.
// The injected policies form the initial active set; call Decorator.Reload
// (see WithLiveReload) to replace it later without restarting the embedding
// process.
func WithPolicies(policies []*Policy) Option {
	return func(o *decoratorOptions) { o.policies = append(o.policies, policies...) }
}

// WithLiveReload keeps Decorate's returned *Decorator wrapper in force even
// when zero policies are configured at construction time. Without this
// option, Decorate returns the inner authorizer unchanged when no policies
// were loaded (zero overhead for unconfigured deployments) — but that bare
// inner authorizer has no Reload method, so an embedder that wants to add
// its first policy after boot (e.g. from a downstream policy CRUD store)
// must request WithLiveReload up front to guarantee a reloadable Decorator
// is always returned, regardless of the initial policy count.
func WithLiveReload() Option {
	return func(o *decoratorOptions) { o.liveReload = true }
}

// Decorate wraps the inner authorizer with ABAC policy evaluation.
//
// Semantics per request (see Decorator.Authorize):
//
//  1. Explicit DENY rule match  → deny immediately (overrides RBAC allow).
//  2. Explicit ALLOW rule match → allow immediately (grants beyond RBAC).
//  3. No rule matched           → delegate to inner (RBAC decides).
//
// When no policies are configured and WithLiveReload was not supplied,
// Decorate returns inner unchanged so an unconfigured deployment pays zero
// overhead. It returns an error when inner is nil or any configured policy
// source fails to load or compile (fail closed — a misconfigured policy set
// never boots an open enforcement path).
//
// The returned *Decorator's active policy set can be swapped at runtime via
// Reload without restarting the embedding process; see Reload and
// PolicyReloader.
func Decorate(inner auth.Authorizer, opts ...Option) (auth.Authorizer, error) {
	if inner == nil {
		return nil, &NilAuthorizerError{}
	}

	var o decoratorOptions
	for _, opt := range opts {
		opt(&o)
	}

	evaluator := NewPolicyEvaluator(o.services)
	for _, dir := range o.policyDirs {
		policies, err := LoadDir(dir)
		if err != nil {
			return nil, err
		}
		if err := evaluator.AddPolicies(policies...); err != nil {
			return nil, err
		}
	}
	if err := evaluator.AddPolicies(o.policies...); err != nil {
		return nil, err
	}

	// Zero policies loaded and no live-reload requested: pure pass-through,
	// no wrapper at all.
	if evaluator.Len() == 0 && !o.liveReload {
		return inner, nil
	}

	d := &Decorator{inner: inner, services: o.services}
	d.evaluator.Store(evaluator)
	return d, nil
}

// Decorator is an auth.Authorizer that evaluates ABAC policies before
// delegating undecided requests to an inner (RBAC) authorizer. Construct
// it with Decorate.
//
// The active policy set is held behind an atomic pointer so Authorize reads
// it lock-free and Reload swaps it in a single atomic store: concurrent
// Authorize calls either see the complete previous set or the complete new
// set, never a partially applied reload.
type Decorator struct {
	inner     auth.Authorizer
	evaluator atomic.Pointer[PolicyEvaluator]
	services  ServiceResolver
}

// Compile-time interface checks.
var (
	_ auth.Authorizer = (*Decorator)(nil)
	_ PolicyReloader  = (*Decorator)(nil)
)

// PolicyReloader is implemented by Decorator to support replacing the
// active ABAC policy set at runtime, without restarting the process that
// embeds it. It is the seam a downstream policy store (e.g. a policy CRUD
// API) drives after persisting a change, so qrdb stays the single
// authorization decision point instead of the embedder caching its own
// stale copy of the decision logic.
type PolicyReloader interface {
	// Reload replaces the active policy set. See Decorator.Reload.
	Reload(policies []*Policy) error
}

// Reload compiles and validates policies into a new policy set and, only on
// success, atomically swaps it in as the set Authorize evaluates against.
// Compilation/validation runs entirely against the new set before the swap,
// so a failed Reload leaves the previously active policy set fully in
// force — Authorize never observes a partially applied reload. The error
// returned is whatever pkg/auth/abac's compiler produced (e.g.
// *CompilationFailedError, *InvalidPolicyError), already a typed error.
//
// Reload is safe for concurrent use with Authorize and with other Reload
// calls: the swap is a single atomic pointer store, and Authorize loads the
// pointer once per call, so readers never take a lock and never see a
// half-built policy set.
func (d *Decorator) Reload(policies []*Policy) error {
	next := NewPolicyEvaluator(d.services)
	if err := next.AddPolicies(policies...); err != nil {
		return err
	}
	d.evaluator.Store(next)
	return nil
}

// Authorize evaluates the request against the ABAC policies of the target
// tenant (from tenant.FromContext) plus the reserved system tenant's
// platform-wide policies, then applies the hybrid decision:
//
//   - explicit deny  → *PolicyDeniedError (wraps auth.ErrUnauthorized)
//   - explicit allow → nil; for a delegated identity only in the delegating
//     tenant and within its scope and its principal's own grants, outside
//     which the inner authorizer decides
//   - no match       → delegate to the inner authorizer
//
// The check subject is built from the identity: Subject/TenantID/Roles map
// directly, and Authenticated is true only for a non-nil identity. A nil
// identity produces an empty subject that matches no policy, so
// unauthenticated requests always fall through to the inner authorizer's
// own handling. The target tenant is exposed to condition expressions as
// request.tenant.
//
// The owner of the object the operation acts on, when the embedder's store
// put one on ctx with auth.WithResourceOwner, is exposed as resource.owner
// (request key ResourceOwnerContextKey) and drives the built-in boolean
// subject.owns_resource: true only when the identity has a bound account
// (UserID != 0) and that owner is non-empty and equals
// auth.UserSubject(UserID), false otherwise (fail closed). A certificate
// holder or service identity, whose Subject is a name, never owns an object.
//
// The subject carries two attribute namespaces that are never merged:
// identity.Metadata (authentication-derived — certificate fields, token
// claims, the middleware's own sentinels) becomes subject.Attributes, and
// identity.Attributes (the user record's attributes, which an administrator
// holding roles:assign writes) becomes subject.UserAttributes. A policy
// reaches the second only through the user_attrs namespace
// (subject.user_attrs.<key>, or a match key carrying UserAttributePrefix), so
// a user-record attribute named "organization" or "dns_san" can never satisfy
// a policy written against the authenticated value of that name — whether or
// not the authenticator set it.
func (d *Decorator) Authorize(ctx context.Context, identity *auth.Identity, resource, action string) error {
	target := tenant.FromContext(ctx)

	subject := Subject{Authenticated: identity != nil}
	if identity != nil {
		// The ID is the Subject, a resolved account's immutable user id; the
		// Name is the account name, which a rename changes.
		subject.ID = identity.Subject
		// UserID is the bound account (0 for a holder or service identity);
		// subject.owns_resource reads it, not ID.
		subject.UserID = identity.UserID
		subject.Name = identity.AccountName()
		subject.TenantID = identity.TenantID
		subject.Roles = identity.Roles
		subject.Groups = identity.Groups
		subject.Attributes = stringMapToAttributes(identity.Metadata)
		subject.UserAttributes = stringMapToAttributes(identity.Attributes)
	}

	req := &CheckRequest{
		Subject:  subject,
		Action:   action,
		Resource: resource,
		Context:  map[string]interface{}{"tenant": target},
	}
	// The object owner the embedder's store put on ctx (server-side, never
	// from a caller-written field) is resource.owner and drives
	// subject.owns_resource.
	if owner, ok := auth.ResourceOwnerFromContext(ctx); ok {
		req.Context[ResourceOwnerContextKey] = owner
	}

	// Evaluate the target tenant's policies plus the system tenant's
	// platform-wide guardrails. When the target IS the system tenant the
	// two sets coincide and are evaluated once.
	tenants := []string{target}
	if !tenantid.IsSystem(target) {
		tenants = append(tenants, tenantid.System)
	}

	resp, err := d.evaluator.Load().EvaluateTenants(ctx, req, tenants)
	if err != nil {
		// Fail closed: an evaluation failure must never grant access or
		// silently bypass the policy layer.
		return &EvaluationError{Err: err}
	}

	switch {
	case resp.Allowed && withinDelegation(identity, target, resource, action):
		return nil
	case resp.Allowed:
		// The operation is outside the delegation: its tenant, its scope or
		// the principal's own grants. No policy widens it: the inner
		// authorizer answers without the policy, and refuses it.
		return d.inner.Authorize(ctx, identity, resource, action)
	case resp.MatchedPolicy != "":
		return &PolicyDeniedError{
			Policy:   resp.MatchedPolicy,
			Rule:     resp.MatchedRule,
			Subject:  subject.ID,
			Resource: resource,
			Action:   action,
			TenantID: target,
		}
	default:
		allowed, err := d.allowsImplying(ctx, identity, req, tenants)
		if err != nil {
			return err
		}
		if allowed {
			return nil
		}
		return d.inner.Authorize(ctx, identity, resource, action)
	}
}

// allowsImplying reports whether a policy explicitly allows the identity a
// permission that implies the requested one (internal/impliedgrant:
// users:create implies admin:capabilities). An ABAC allow authorizes
// users:create without adding it to the identity's RBAC permission set, so
// the inner authorizer, which extends only role grants, would refuse the
// capability report to a provisioner whose creates only a policy admits, and
// the Go SDK would then refuse its pending-user TTL. It is asked only when no
// policy matched the requested permission itself, so an explicit denial of it
// stays final. A delegated identity or one carrying pre-resolved token scope
// earns nothing through it: its authority is the scope it was issued, which
// the inner authorizer applies, never widened by an implication. A failed
// evaluation fails closed.
func (d *Decorator) allowsImplying(ctx context.Context, identity *auth.Identity, req *CheckRequest, tenants []string) (bool, error) {
	if identity == nil || len(identity.ScopePermissions) > 0 {
		return false, nil
	}
	if _, delegated := auth.DelegationOf(identity); delegated {
		return false, nil
	}
	for _, by := range impliedgrant.Implying(permission.Permission(req.Resource + ":" + req.Action)) {
		byReq := *req
		byReq.Resource = permission.Resource(by)
		byReq.Action = permission.Action(by)
		resp, err := d.evaluator.Load().EvaluateTenants(ctx, &byReq, tenants)
		if err != nil {
			return false, &EvaluationError{Err: err}
		}
		if resp.Allowed {
			return true, nil
		}
	}
	return false, nil
}

// stringMapToAttributes copies m into the interface-valued map an ABAC
// Subject carries, returning nil for an empty m so an absent namespace stays
// absent rather than becoming an empty map.
func stringMapToAttributes(m map[string]string) map[string]interface{} {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]interface{}, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// withinDelegation reports whether a policy's allow may answer for identity in
// target: always for one that holds no delegation. For one that does, only in
// the tenant that issued the delegation, and only for an operation its
// effective permissions hold: the entries of the scope the principal itself is
// granted, read now, as the auth middleware computes them for the identity.
func withinDelegation(identity *auth.Identity, target, resource, action string) bool {
	d, delegated := auth.DelegationOf(identity)
	if !delegated {
		return true
	}
	if tenantid.Normalize(identity.TenantID) != tenantid.Normalize(target) {
		return false
	}
	held := make(map[permission.Permission]struct{}, len(d.Scope))
	for _, s := range d.Scope {
		if p := permission.Permission(s); permission.HasRoleGrant(d.Principal, p) {
			held[p] = struct{}{}
		}
	}
	return permission.Granted(held, permission.Permission(resource+":"+action))
}
