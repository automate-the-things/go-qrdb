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
	"maps"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/methodrulecheck"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestWithRateLimitPolicies_AfterMethodRuleCheck: before an MCP listener
// marks a middleware checked, a registry carrying a method rule is installed
// as any other. Once marked, such a registry panics and the checked one
// stays; a rule-free registry is still installed, frozen as it is, so no
// rule can be registered on it afterwards (#2636).
func TestWithRateLimitPolicies_AfterMethodRuleCheck(t *testing.T) {
	const method = "/acme.widgets.v1.WidgetService/GetWidget"
	ruled := func() *ratelimit.Registry {
		r := ratelimit.NewRegistry()
		r.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
		return r
	}

	unchecked := New(&auth.NoopAuthorizer{})
	before := ruled()
	WithRateLimitPolicies(before)(unchecked)
	if unchecked.RateLimitPolicies() != before {
		t.Fatal("an unchecked middleware did not install a registry carrying a method rule")
	}

	checkedLimits := ratelimit.NewRegistry()
	mw := New(&auth.NoopAuthorizer{}, WithRateLimitPolicies(checkedLimits))
	if got, limited := methodrulecheck.MarkChecked(mw); got != checkedLimits || limited {
		t.Fatal("MarkChecked did not return the registry it checked and that there is no limiter")
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("a registry carrying a method rule was installed on a checked middleware")
			}
		}()
		WithRateLimitPolicies(ruled())(mw)
	}()
	if mw.RateLimitPolicies() != checkedLimits {
		t.Fatal("the refused registry replaced the checked one")
	}

	ruleFree := ratelimit.NewRegistry()
	WithRateLimitPolicies(ruleFree)(mw)
	if mw.RateLimitPolicies() != ruleFree {
		t.Fatal("a rule-free registry was not installed on a checked middleware")
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("a rule was registered on the rule-free registry installed after the check")
			}
		}()
		ruleFree.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	}()

	if got, limited := methodrulecheck.MarkChecked((*AuthMiddleware)(nil)); got != nil || limited {
		t.Fatal("MarkChecked of a nil middleware returned a registry or a limiter")
	}
	if got, limited := methodrulecheck.MarkChecked("not a middleware"); got != nil || limited {
		t.Fatal("MarkChecked of a value that is no middleware returned a registry or a limiter")
	}
}

// TestWithRateLimitPolicies_RacesWithMarkChecked: replacing the registry
// while an MCP listener marks the middleware and requests read it is
// synchronized (the race detector fails the test otherwise), and every
// registry MarkChecked returns is one that was installed, frozen against a
// later rule (#2636).
func TestWithRateLimitPolicies_RacesWithMarkChecked(t *testing.T) {
	const method = "/acme.widgets.v1.WidgetService/GetWidget"
	mw := New(&auth.NoopAuthorizer{}, WithRateLimitPolicies(ratelimit.NewRegistry()))
	installed := make([]*ratelimit.Registry, 64)
	for i := range installed {
		installed[i] = ratelimit.NewRegistry()
	}
	snapshots := make([]*ratelimit.Registry, len(installed))
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for _, r := range installed {
			WithRateLimitPolicies(r)(mw)
		}
	}()
	go func() {
		defer wg.Done()
		for i := range snapshots {
			snapshots[i], _ = methodrulecheck.MarkChecked(mw)
		}
	}()
	go func() {
		defer wg.Done()
		for range installed {
			_ = mw.RateLimitPolicies()
		}
	}()
	wg.Wait()

	for i, snap := range snapshots {
		if snap == nil {
			t.Fatalf("MarkChecked call %d returned no registry", i)
		}
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("the registry MarkChecked call %d returned accepted a method rule", i)
				}
			}()
			snap.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
		}()
	}
}

// panics reports whether f panics.
func panics(f func()) (panicked bool) {
	defer func() { panicked = recover() != nil }()
	f()
	return false
}

// TestHold_PinsMethodRules: while a node holds a middleware's method rules, a
// replacement registry must carry the same ones and the limiter cannot be
// removed. Holds are counted, so one release does not end another's hold, and
// the last frees the middleware. A mark by an MCP listener still admits no
// method rule beside a hold.
func TestHold_PinsMethodRules(t *testing.T) {
	const method = "/acme.widgets.v1.WidgetService/GetWidget"
	policy := ratelimit.Policy{RatePerSecond: 1, Burst: 1}
	ruled := func(p ratelimit.Policy) *ratelimit.Registry {
		r := ratelimit.NewRegistry()
		r.RegisterMethod(method, p)
		return r
	}
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mw := New(&auth.NoopAuthorizer{}, WithRateLimiter(limiter), WithRateLimitPolicies(ruled(policy)))

	rules, limited, releaseFirst := methodrulecheck.Hold(mw)
	if len(rules) != 1 || rules[method] != policy || !limited {
		t.Fatalf("Hold = %v, %v, want the one rule and a limiter", rules, limited)
	}
	_, _, releaseSecond := methodrulecheck.Hold(mw)
	releaseSecond()

	for name, next := range map[string]*ratelimit.Registry{
		"nil":     nil,
		"dropped": ratelimit.NewRegistry(),
		"changed": ruled(ratelimit.Policy{RatePerSecond: 2, Burst: 1}),
	} {
		if !panics(func() { WithRateLimitPolicies(next)(mw) }) {
			t.Fatalf("%s: a registry with other method rules was installed on a held middleware", name)
		}
	}
	if !panics(func() { WithRateLimiter(nil)(mw) }) {
		t.Fatal("the limiter was removed from a middleware with held method rules")
	}
	same := ruled(policy)
	WithRateLimitPolicies(same)(mw)
	if mw.RateLimitPolicies() != same {
		t.Fatal("a registry with the held method rules was not installed")
	}
	if !panics(func() { same.RegisterMethod(method+"s", policy) }) {
		t.Fatal("a rule was registered on the registry installed on a held middleware")
	}

	if (*AuthMiddleware)(nil).RateLimitPolicies() != nil {
		t.Fatal("a nil middleware reports rate-limit policies")
	}

	releaseFirst()
	WithRateLimitPolicies(ratelimit.NewRegistry())(mw)
	WithRateLimiter(nil)(mw)
	if _, limited, release := methodrulecheck.Hold(mw); limited {
		t.Fatal("Hold reports a limiter on a middleware with none")
	} else {
		release()
	}

	marked := New(&auth.NoopAuthorizer{}, WithRateLimitPolicies(ruled(policy)))
	methodrulecheck.Hold(marked)
	methodrulecheck.MarkChecked(marked)
	if !panics(func() { WithRateLimitPolicies(ruled(policy))(marked) }) {
		t.Fatal("a registry with a method rule was installed on a middleware an MCP listener checked")
	}

	for _, mw := range []any{(*AuthMiddleware)(nil), "not a middleware"} {
		rules, limited, release := methodrulecheck.Hold(mw)
		release()
		if rules != nil || limited {
			t.Fatalf("Hold(%v) = %v, %v, want no rules and no limiter", mw, rules, limited)
		}
	}
}

// TestWithRateLimiter_AfterMethodRuleCheck: once an MCP listener has checked a
// middleware's method rule, the limiter that enforces it cannot be removed,
// though another may replace it. With no method rule checked, or once a
// registry without one replaced it, the limiter can be removed.
func TestWithRateLimiter_AfterMethodRuleCheck(t *testing.T) {
	newLimiter := func() ratelimit.Limiter {
		l := ratelimit.NewTokenBucketLimiter()
		t.Cleanup(func() { _ = l.Close() })
		return l
	}
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod("/acme.widgets.v1.WidgetService/GetWidget", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	limiter := newLimiter()
	mw := New(&auth.NoopAuthorizer{}, WithRateLimiter(limiter), WithRateLimitPolicies(policies))
	if _, limited := methodrulecheck.MarkChecked(mw); !limited {
		t.Fatal("MarkChecked reports no limiter on a middleware with one")
	}
	if !panics(func() { WithRateLimiter(nil)(mw) }) {
		t.Fatal("the limiter was removed from a middleware whose method rule an MCP listener checked")
	}
	if mw.limiter != limiter {
		t.Fatal("the refused removal changed the limiter")
	}
	next := newLimiter()
	WithRateLimiter(next)(mw)
	if mw.limiter != next {
		t.Fatal("another limiter was not installed on a checked middleware")
	}
	WithRateLimitPolicies(ratelimit.NewRegistry())(mw)
	WithRateLimiter(nil)(mw)

	ruleFree := New(&auth.NoopAuthorizer{}, WithRateLimiter(newLimiter()), WithRateLimitPolicies(ratelimit.NewRegistry()))
	methodrulecheck.MarkChecked(ruleFree)
	WithRateLimiter(nil)(ruleFree)
	if mw.limiter != nil || ruleFree.limiter != nil {
		t.Fatal("the limiter was not removed from a middleware with no method rule")
	}
}

// TestWithRateLimitPolicies_HeldAndMarked: on a middleware both a node and an
// MCP listener checked, a replacement must meet the condition of each. With a
// method rule checked none does, so every one panics and the checked registry
// stays; with none checked, a registry with no method rule is installed.
func TestWithRateLimitPolicies_HeldAndMarked(t *testing.T) {
	const method = "/acme.widgets.v1.WidgetService/GetWidget"
	policy := ratelimit.Policy{RatePerSecond: 1, Burst: 1}
	ruled := func() *ratelimit.Registry {
		r := ratelimit.NewRegistry()
		r.RegisterMethod(method, policy)
		return r
	}
	check := func(limits *ratelimit.Registry) *AuthMiddleware {
		mw := New(&auth.NoopAuthorizer{}, WithRateLimitPolicies(limits))
		methodrulecheck.Hold(mw)
		methodrulecheck.MarkChecked(mw)
		return mw
	}

	checked := ruled()
	mw := check(checked)
	for name, next := range map[string]*ratelimit.Registry{
		"nil":            nil,
		"no method rule": ratelimit.NewRegistry(),
		"the same rule":  ruled(),
	} {
		if !panics(func() { WithRateLimitPolicies(next)(mw) }) {
			t.Fatalf("%s: a registry replaced the method rules a node and an MCP listener checked", name)
		}
		if mw.RateLimitPolicies() != checked {
			t.Fatalf("%s: the refused registry replaced the checked one", name)
		}
	}

	mw = check(ratelimit.NewRegistry())
	if !panics(func() { WithRateLimitPolicies(ruled())(mw) }) {
		t.Fatal("a method rule was added after a node and an MCP listener checked none")
	}
	next := ratelimit.NewRegistry()
	WithRateLimitPolicies(next)(mw)
	if mw.RateLimitPolicies() != next {
		t.Fatal("a registry with no method rule was not installed where none was checked")
	}
}

// TestHold_RacesWithReplacement: whichever of a replacement and a hold comes
// first, the rules the hold returned to be checked are the rules admission
// reads afterwards.
func TestHold_RacesWithReplacement(t *testing.T) {
	const checked, other = "/acme.v1.S/Checked", "/acme.v1.S/Other"
	policy := ratelimit.Policy{RatePerSecond: 1, Burst: 1}
	for range 500 {
		first, second := ratelimit.NewRegistry(), ratelimit.NewRegistry()
		first.RegisterMethod(checked, policy)
		second.RegisterMethod(other, policy)
		mw := New(&auth.NoopAuthorizer{}, WithRateLimitPolicies(first))
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			<-start
			panics(func() { WithRateLimitPolicies(second)(mw) })
		})
		var rules map[string]ratelimit.Policy
		wg.Go(func() {
			<-start
			rules, _, _ = methodrulecheck.Hold(mw)
		})
		close(start)
		wg.Wait()
		if got := mw.RateLimitPolicies().MethodEntries(); !maps.Equal(got, rules) {
			t.Fatalf("admission reads %v, the check was given %v", got, rules)
		}
	}
}
