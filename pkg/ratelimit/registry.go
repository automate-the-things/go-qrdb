// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ratelimit

import (
	"math"
	"strings"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// Registry is the single source of truth for which permission carries a
// Policy, declared once -- mirroring pkg/permission's own global registry
// (every permission exists exactly once) and pkg/auth/middleware's
// per-transport permission registries (every route/method/tool declares its
// permission exactly once, at its registration site).
//
// Keying by permission.Permission rather than by route, gRPC method, or MCP
// tool name is deliberate: several names across REST, gRPC, unix, QUIC and
// MCP already resolve to the same permission (pkg/auth/middleware's own
// registries are what resolve a transport-specific name down to one), and a
// Policy declared per name would need declaring again, identically, for
// every transport that exposes the same operation -- exactly the
// duplication go-qrdb#201 exists to remove. A Policy declared once per
// permission is enforced identically wherever that permission is checked,
// with no second declaration to drift out of step with the first.
//
// An unregistered permission is UNLIMITED, not denied. Rate limiting is a
// capacity control an operation's owner opts into when it actually needs
// one; it is not a security boundary, so its absence must never read as
// authorization's default-deny.
//
// A rule may also name one method, by its full gRPC method name
// ("/package.Service/Method"), through RegisterMethod. A method rule and a
// permission rule may both apply to one call, and both must pass (plan 2357).
// A method rule may name only a module method: the node refuses to start on
// one that names a method no module serves (*UnknownMethodError) or a
// built-in operation (*BuiltinMethodRuleError).
type Registry struct {
	mu       sync.RWMutex
	policies map[permission.Permission]Policy
	methods  map[string]Policy
	// methodsFrozen is set by FreezeMethods: the method rules the node
	// validated at start are the only ones admission ever reads.
	methodsFrozen bool
}

// valid reports whether p can be enforced: a finite positive refill rate and
// a positive burst. A NaN rate fails every comparison, so it is refused by
// name: a token bucket refilled by NaN never refuses a call (#2612).
func (p Policy) valid() bool {
	return p.RatePerSecond > 0 && !math.IsInf(p.RatePerSecond, 0) && p.Burst > 0
}

// NewRegistry returns an empty policy registry: no permission is throttled
// until Register is called.
func NewRegistry() *Registry {
	return &Registry{policies: make(map[permission.Permission]Policy), methods: make(map[string]Policy)}
}

// Register declares that perm is throttled under policy. It panics on an
// empty permission, an invalid policy (RatePerSecond or Burst <= 0), or a
// duplicate registration for the same permission: all three are
// construction-time bugs, and registering a limit an operation's owner did
// not intend to enforce (or silently overwriting one that already was
// declared) is a defect that must fail loudly at startup rather than change
// behavior for every caller of that permission from then on.
func (r *Registry) Register(perm permission.Permission, policy Policy) {
	if perm == "" {
		panic("ratelimit: cannot register a policy for an empty permission")
	}
	if !policy.valid() {
		panic("ratelimit: policy for " + perm.String() + " must have a finite positive rate and a positive burst")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.policies[perm]; dup {
		panic("ratelimit: duplicate policy registration for " + perm.String())
	}
	r.policies[perm] = policy
}

// Lookup resolves the Policy declared for perm. ok is false when no Policy
// is registered, meaning perm is unlimited. A nil Registry declares nothing
// for any permission, so it always answers unlimited -- the "rate limiting
// not configured" posture, matching a nil Limiter.
func (r *Registry) Lookup(perm permission.Permission) (policy Policy, ok bool) {
	if r == nil {
		return Policy{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	policy, ok = r.policies[perm]
	return policy, ok
}

// Entries returns a copy of the registered permission -> policy map, for
// tests and startup introspection.
func (r *Registry) Entries() map[permission.Permission]Policy {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[permission.Permission]Policy, len(r.policies))
	for p, policy := range r.policies {
		out[p] = policy
	}
	return out
}

// RegisterMethod declares that the method named fullMethod, in the form
// "/package.Service/Method", is throttled under policy, in a bucket of its
// own per caller. It panics, as Register does, on a malformed method name, an
// invalid policy, a duplicate registration for the same method, or a
// registration after FreezeMethods. Whether a module serves the method is
// checked when the node starts.
func (r *Registry) RegisterMethod(fullMethod string, policy Policy) {
	if !validFullMethod(fullMethod) {
		panic("ratelimit: method rule " + fullMethod + " is not a full method name \"/package.Service/Method\"")
	}
	if !policy.valid() {
		panic("ratelimit: policy for " + fullMethod + " must have a finite positive rate and a positive burst")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.methodsFrozen {
		panic("ratelimit: method rule " + fullMethod + " registered after the node validated its method rules at start")
	}
	if _, dup := r.methods[fullMethod]; dup {
		panic("ratelimit: duplicate policy registration for " + fullMethod)
	}
	if r.methods == nil {
		r.methods = make(map[string]Policy)
	}
	r.methods[fullMethod] = policy
}

// LookupMethod resolves the Policy declared for the method fullMethod. ok is
// false when no method rule names it. A nil Registry declares nothing.
func (r *Registry) LookupMethod(fullMethod string) (policy Policy, ok bool) {
	if r == nil {
		return Policy{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	policy, ok = r.methods[fullMethod]
	return policy, ok
}

// MethodEntries returns a copy of the registered method -> policy map, for
// the node's start-time check and for tests.
func (r *Registry) MethodEntries() map[string]Policy {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]Policy, len(r.methods))
	for m, policy := range r.methods {
		out[m] = policy
	}
	return out
}

// FreezeMethods fixes the method rules and returns a copy of them, in one
// step: the node validates exactly the rules admission will read, and a
// RegisterMethod after it panics, so no method rule can join the registry
// unvalidated once the node starts (#2612). It may be called more than
// once; each call returns the same rules. A nil Registry returns nil.
func (r *Registry) FreezeMethods() map[string]Policy {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.methodsFrozen = true
	out := make(map[string]Policy, len(r.methods))
	for m, policy := range r.methods {
		out[m] = policy
	}
	return out
}

// validFullMethod reports whether name has the form "/package.Service/Method":
// a leading slash, a non-empty service name and a non-empty method name, and
// no further slash.
func validFullMethod(name string) bool {
	rest, ok := strings.CutPrefix(name, "/")
	if !ok {
		return false
	}
	service, method, ok := strings.Cut(rest, "/")
	return ok && service != "" && method != "" && !strings.Contains(method, "/")
}

// UnknownMethodError is the node's refusal to start on a method rule that
// names a method no module serves. A misspelled limit is never silently
// absent.
type UnknownMethodError struct {
	// Method is the full method name the rule names.
	Method string
}

// Error names the method.
func (e *UnknownMethodError) Error() string {
	return "ratelimit: method rule names " + e.Method + ", which no module serves"
}

// BuiltinMethodRuleError is the node's refusal to start on a method rule that
// names a built-in operation. A built-in has its own REST, QUIC and MCP
// names, so a rule on its gRPC method name would throttle it on gRPC only; a
// rule on its permission throttles it the same on every transport, and is
// the one to declare.
type BuiltinMethodRuleError struct {
	// Method is the full method name the rule names.
	Method string
	// Permission is the permission whose rule throttles the built-in on
	// every transport, the name a rule for it takes. For a public built-in
	// it is the permission whose bucket the transports charge by source
	// address, not the method's identity:public option. It is empty when
	// ServiceThrottled is set.
	Permission permission.Permission
	// ServiceThrottled reports a public built-in that throttles itself
	// inside its service (invitation redemption): no rate-limit rule
	// applies to it.
	ServiceThrottled bool
}

// Error names the method and the permission to rule on instead, or says the
// operation's service throttles it.
func (e *BuiltinMethodRuleError) Error() string {
	msg := "ratelimit: method rule names the built-in operation " + e.Method
	if e.ServiceThrottled || e.Permission == "" {
		return msg + ", which its own service throttles; no rate-limit rule applies to it"
	}
	return msg + "; declare the rule on its permission " + e.Permission.String() + " instead"
}

// UnenforcedMethodRuleError is the node's refusal to start on a method rule
// while one of its enabled listeners does not admit calls through the
// method-keyed pipeline: the rule would be accepted and then ignored by every
// call on that listener (#2612). A listener enforces method rules once its
// adapter admits through AuthMiddleware.Admit (plan 2357, slices 3 to 6).
type UnenforcedMethodRuleError struct {
	// Method is the full method name the rule names.
	Method string
	// Transport names the enabled listener that would not enforce it.
	Transport string
}

// Error names the method and the listener.
func (e *UnenforcedMethodRuleError) Error() string {
	return "ratelimit: method rule names " + e.Method + ", but the enabled " + e.Transport +
		" listener does not enforce method rules yet; declare the rule on the method's permission or disable the listener"
}

// UnauthenticatedMethodRuleError is the node's refusal to start on a method
// rule while request authentication is disabled: no call is admitted through
// the auth middleware, so no call would ever charge the rule's bucket, and a
// misspelled rule would start the node as readily as a correct one (#2632).
type UnauthenticatedMethodRuleError struct {
	// Method is the full method name the rule names.
	Method string
}

// Error names the method.
func (e *UnauthenticatedMethodRuleError) Error() string {
	return "ratelimit: method rule names " + e.Method +
		", but request authentication is disabled, so no call is admitted through the rate limiter; enable authentication or remove the rule"
}
