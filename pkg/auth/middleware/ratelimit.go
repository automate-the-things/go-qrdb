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

package middleware

import (
	"context"
	"maps"

	"github.com/jeremyhahn/go-qrdb/internal/methodrulecheck"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// WithRateLimiter installs the enforcement engine behind every transport's
// authorize() call (go-qrdb#201). Nil -- the default when this option is
// never applied -- runs no rate-limit check at all: zero behavior change for
// an embedder that does not opt in, and zero cost beyond one nil comparison
// per authorize() call for one that installs a limiter but declares no
// policies via WithRateLimitPolicies.
//
// ratelimit.NewTokenBucketLimiter is the production implementation; tests
// and embedders needing different semantics may supply any ratelimit.Limiter.
//
// Once a node has accepted m's method rules, or an MCP listener has checked
// them, applying a nil limiter panics while there are any: the node or the
// listener would go on serving with rules nothing enforces.
func WithRateLimiter(l ratelimit.Limiter) Option {
	return func(m *AuthMiddleware) {
		m.limitsMu.Lock()
		defer m.limitsMu.Unlock()
		if l == nil && (m.methodRulesChecked || m.methodRuleHolds > 0) && len(m.limits.Load().MethodEntries()) > 0 {
			panic("ratelimit: the rate limiter was removed from a middleware whose method rules a node or an MCP listener checked")
		}
		m.limiter = l
	}
}

// WithRateLimitPolicies installs the single-source per-permission Policy
// declarations (ratelimit.Registry) that WithRateLimiter enforces. A
// permission with no registered Policy is unlimited -- see ratelimit.Registry
// for why that is opt-in rather than default-deny.
//
// Applied again to a middleware already in use, it replaces the whole
// registry, for the requests that follow. What a replacement may do depends
// on who has checked m's method rules (ratelimit.Registry.RegisterMethod):
//
//   - Nobody: anything.
//   - A node, as it starts: the replacement may change the permission
//     policies, but must carry exactly the method rules the node checked. One
//     that drops, changes or adds a method rule panics, and the checked
//     registry stays. The rules stay fixed for the life of m: a node that
//     accepted them and then stopped, or failed to start for another reason,
//     does not free them, and every node sharing m checks and enforces the
//     same ones. Only a node whose own check refuses the rules leaves m open
//     to corrected ones. Other rules take a new middleware.
//   - An MCP listener: the replacement must carry no method rule, not even one
//     the listener checked; one that does panics, and the checked registry
//     stays. The listener enforces the rules it checked as it was built, and a
//     server built on m, which an embedder may already hold, cannot be refused
//     after the fact: mcp-go hands it a notification before any check runs
//     (#2636). A replacement with no method rule ends the checked ones.
//   - Both, as on a node that serves MCP through m: both conditions hold. If
//     the node checked a method rule, no replacement meets both, so every one
//     panics and the checked registry stays. If it checked none, the
//     replacement may change the permission policies and must carry no method
//     rule.
//
// Once either has checked them, a replacement's method rules are frozen as it
// is installed (ratelimit.Registry.FreezeMethods), so none is added to it
// later; it panics where RegisterMethod on a frozen registry does.
func WithRateLimitPolicies(policies *ratelimit.Registry) Option {
	return func(m *AuthMiddleware) {
		m.limitsMu.Lock()
		defer m.limitsMu.Unlock()
		if m.methodRulesChecked || m.methodRuleHolds > 0 {
			rules := policies.FreezeMethods()
			if m.methodRulesChecked && len(rules) > 0 {
				panic("ratelimit: a registry with a method rule replaced the one an MCP listener already checked on this middleware")
			}
			if m.methodRuleHolds > 0 && !maps.Equal(rules, m.limits.Load().MethodEntries()) {
				panic("ratelimit: a registry with other method rules replaced the one a node already checked on this middleware")
			}
		}
		m.limits.Store(policies)
	}
}

// markMethodRulesChecked marks m's method rules checked, freezes the registry
// it holds and returns that registry and whether m has a limiter to enforce
// it, in one step under limitsMu: no registry WithRateLimitPolicies installs
// can fall between the freeze and the mark (#2636), and WithRateLimiter does
// not remove a limiter reported here from under a method rule.
func markMethodRulesChecked(m *AuthMiddleware) (limits *ratelimit.Registry, limited bool) {
	m.limitsMu.Lock()
	defer m.limitsMu.Unlock()
	m.methodRulesChecked = true
	limits = m.limits.Load()
	limits.FreezeMethods()
	return limits, m.limiter != nil
}

// holdMethodRules freezes the method rules of the registry m holds and pins
// them, in one step under limitsMu: until release is called,
// WithRateLimitPolicies installs only a registry carrying the same method
// rules, and WithRateLimiter does not remove the limiter from under them. It
// returns the rules and whether m has a limiter to enforce them. Holds are
// counted, so a node that refuses the rules releases its own hold and never
// that of another node sharing m. release is called at most once.
func holdMethodRules(m *AuthMiddleware) (rules map[string]ratelimit.Policy, limited bool, release func()) {
	m.limitsMu.Lock()
	defer m.limitsMu.Unlock()
	m.methodRuleHolds++
	return m.limits.Load().FreezeMethods(), m.limiter != nil, func() {
		m.limitsMu.Lock()
		defer m.limitsMu.Unlock()
		m.methodRuleHolds--
	}
}

func init() {
	methodrulecheck.SetHold(func(mw any) (map[string]ratelimit.Policy, bool, func()) {
		m, ok := mw.(*AuthMiddleware)
		if !ok || m == nil {
			return nil, false, func() {}
		}
		return holdMethodRules(m)
	})
	methodrulecheck.SetMarkChecked(func(mw any) (*ratelimit.Registry, bool) {
		m, ok := mw.(*AuthMiddleware)
		if !ok || m == nil {
			return nil, false
		}
		return markMethodRulesChecked(m)
	})
}

// rateLimitKey scopes one token bucket to one caller's use of one
// permission. Both TenantID and Subject are part of the key -- not Subject
// alone -- because two tenants may legitimately share a subject name (the
// same username enrolled independently in two tenants is not the same
// caller), and Permission is part of it so that one caller's heavy use of
// one operation cannot exhaust a quota that another operation would still
// have been happy to grant it.
//
// The NUL separator cannot appear in a TenantID, Subject, or
// permission.Permission (all are constrained to printable identifier
// characters elsewhere in the stack), so it cannot be forged by a crafted
// subject name colliding two distinct triples into the same bucket.
func rateLimitKey(identity *auth.Identity, perm permission.Permission) string {
	// The tenant is normalized: an empty TenantID IS the system tenant, and
	// keying on the raw value would give one system-tenant caller two
	// buckets -- "" and tenantid.System -- to alternate between.
	return tenantid.Normalize(identity.TenantID) + "\x00" + identity.Subject + "\x00" + perm.String()
}

// checkRateLimit enforces the Policy declared for perm, if any, against
// identity's own bucket. It is a no-op whenever rate limiting is not wired
// (m.limiter or m.limits is nil) or perm carries no declared Policy.
//
// Callers must have already established that identity is non-nil; authorize
// -- the only caller -- does so before invoking this method.
// rateLimitIdentity returns identity with its tenant normalized, as every
// rate-limit bucket is keyed: authorize charges the buckets and audits a
// refusal with it, so the refusal and its audit record name one tenant, and
// an empty tenant is the system tenant in both (#2632). identity is copied,
// never modified, and returned as is when its tenant is already normalized.
func rateLimitIdentity(identity *auth.Identity) *auth.Identity {
	tenantID := tenantid.Normalize(identity.TenantID)
	if tenantID == identity.TenantID {
		return identity
	}
	normalized := *identity
	normalized.TenantID = tenantID
	return &normalized
}

func (m *AuthMiddleware) checkRateLimit(identity *auth.Identity, perm permission.Permission) error {
	limits := m.limits.Load()
	if m.limiter == nil || limits == nil {
		return nil
	}
	policy, ok := limits.Lookup(perm)
	if !ok {
		return nil
	}
	if allowed, retryAfter := m.limiter.Allow(rateLimitKey(identity, perm), policy); !allowed {
		return &RateLimitedError{
			Permission: perm,
			Subject:    identity.Subject,
			TenantID:   tenantid.Normalize(identity.TenantID),
			RetryAfter: retryAfter,
		}
	}
	return nil
}

// RateLimitPolicies returns the rules WithRateLimitPolicies installed, or nil.
// The server's start check does not read them here: it holds the method rules
// it checks, so that no replacement comes between the check and admission.
func (m *AuthMiddleware) RateLimitPolicies() *ratelimit.Registry {
	if m == nil {
		return nil
	}
	return m.limits.Load()
}

// methodRateLimitKey scopes one token bucket to one caller's use of one
// method, with the tenant normalized as in rateLimitKey. A full method name
// starts with "/", which no permission does, so a method bucket never shares
// a key with a permission bucket.
func methodRateLimitKey(tenantID, subject, fullMethod string) string {
	return tenantid.Normalize(tenantID) + "\x00" + subject + "\x00" + fullMethod
}

// checkMethodRateLimit enforces the rule declared for fullMethod, if any,
// against the bucket of (tenantID, subject). It is a no-op whenever rate
// limiting is not wired, fullMethod is empty or no rule names it. A refusal
// names the normalized tenant its bucket is keyed by, so an empty tenantID is
// reported as the system tenant, as its audit record is (#2632).
func (m *AuthMiddleware) checkMethodRateLimit(tenantID, subject, fullMethod string, perm permission.Permission) error {
	limits := m.limits.Load()
	if m.limiter == nil || limits == nil || fullMethod == "" {
		return nil
	}
	policy, ok := limits.LookupMethod(fullMethod)
	if !ok {
		return nil
	}
	tenantID = tenantid.Normalize(tenantID)
	if allowed, retryAfter := m.limiter.Allow(methodRateLimitKey(tenantID, subject, fullMethod), policy); !allowed {
		return &RateLimitedError{
			Permission: perm,
			Method:     fullMethod,
			Subject:    subject,
			TenantID:   tenantID,
			RetryAfter: retryAfter,
		}
	}
	return nil
}

// checkRateLimits charges the call's method bucket first, when Admit is
// deciding a call whose method a rule names, and then perm's bucket: a
// method rule and a permission rule both apply, and both must pass
// (plan 2357).
func (m *AuthMiddleware) checkRateLimits(ctx context.Context, identity *auth.Identity, perm permission.Permission) error {
	if call, ok := admittedCall(ctx); ok {
		if err := m.checkMethodRateLimit(identity.TenantID, identity.Subject, call.Method, perm); err != nil {
			return err
		}
	}
	return m.checkRateLimit(identity, perm)
}

// CheckLoginRateLimit enforces perm's declared Policy against a login
// attempt's CLAIMED principal, before any authenticator chain has run and so
// before there is a real auth.Identity to key checkRateLimit against. It is
// the one seam a pre-authentication login ceremony (the embedded
// transport's BeginLogin/FinishLogin, sdk/go/transport/embedded/login.go)
// uses to reach the SAME rate-limit engine and the SAME per-(tenant,
// subject, permission) bucket authorize()'s checkRateLimit enforces for an
// authenticated caller -- there is no second limiter and no second key
// scheme, only a second place identity comes from.
//
// principal must be the RESOLVED account a login attempt is against (e.g.
// auth.Principal.Username), never a caller-supplied hint: a hint is
// attacker-controlled before any proof is checked, so keying on it would
// let an attacker pick a fresh, unthrottled bucket for every guess by
// varying the hint while still targeting the same account. tenantID is
// normalized the same way every other tenant value is
// (tenantid.Normalize), so "" and the system tenant's canonical id share
// one bucket.
//
// A nil receiver, no limiter, no declared policies, or no Policy registered
// for perm is a no-op, exactly like checkRateLimit.
//
// A refusal is audited -- the same compliance property authorize() gives
// every other decision (go-qrdb#335): a login rate-limit refusal is itself
// a security-relevant event (credential-stuffing, a compromised account
// being hammered), and leaving it unrecorded was the one authorize()-style
// decision in this package with no audit trail at all. The nil-identity
// guard mirrors authorize()'s own: identity is never nil here (it is
// constructed two lines above), but auditDecision's contract is checked at
// its call site, not assumed.
func (m *AuthMiddleware) CheckLoginRateLimit(ctx context.Context, tenantID, principal string, perm permission.Permission) error {
	if m == nil {
		return nil
	}
	identity := &auth.Identity{Subject: principal, TenantID: tenantid.Normalize(tenantID)}
	err := m.checkRateLimit(identity, perm)
	if err == nil {
		return nil
	}
	if auditErr := m.auditDecision(ctx, identity, perm, err); auditErr != nil {
		return auditErr
	}
	return err
}
