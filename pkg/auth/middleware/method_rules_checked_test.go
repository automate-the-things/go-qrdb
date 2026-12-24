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
	if got := methodrulecheck.MarkChecked(mw); got != checkedLimits {
		t.Fatal("MarkChecked did not return the registry it checked")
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

	if got := methodrulecheck.MarkChecked((*AuthMiddleware)(nil)); got != nil {
		t.Fatal("MarkChecked of a nil middleware returned a registry")
	}
	if got := methodrulecheck.MarkChecked("not a middleware"); got != nil {
		t.Fatal("MarkChecked of a value that is no middleware returned a registry")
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
			snapshots[i] = methodrulecheck.MarkChecked(mw)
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
