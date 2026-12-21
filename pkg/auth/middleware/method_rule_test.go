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

package middleware

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const otherTestMethod = "/acme.widgets.v1.WidgetService/ListWidgets"

// oneCall is a policy that grants one call and refills too slowly to grant a
// second within a test.
var oneCall = ratelimit.Policy{RatePerSecond: 0.001, Burst: 1}

// methodLimited is a middleware with a token-bucket limiter and the given
// rules, whose authorizer grants everything, built with any further options
// (a recording audit logger, say).
func methodLimited(t *testing.T, policies *ratelimit.Registry, opts ...Option) *AuthMiddleware {
	t.Helper()
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	return newTestMiddleware(&mockAuthorizer{}, append([]Option{WithRateLimiter(limiter), WithRateLimitPolicies(policies)}, opts...)...)
}

func requireMethodRateLimited(t *testing.T, err error, method string) {
	t.Helper()
	var rl *RateLimitedError
	if !errors.As(err, &rl) {
		t.Fatalf("err = %T(%v), want *RateLimitedError", err, err)
	}
	if rl.Method != method {
		t.Fatalf("RateLimitedError.Method = %q, want %q", rl.Method, method)
	}
}

// TestMethodRule_OwnBucketPerMethod: a rule naming one method throttles that
// method only, in a bucket of its own, though another method is served under
// the same permission. Two methods each with a one-call rule under the same
// permission give the same caller exactly one call of each: neither spends
// the other's bucket (#2632). A public call is held to the rule by its
// source.
func TestMethodRule_OwnBucketPerMethod(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(admitTestMethod, oneCall)
	policies.RegisterMethod(otherTestMethod, oneCall)
	m := methodLimited(t, policies)
	ctx := aliceContext()
	limited := Call{Method: admitTestMethod, Transport: TransportGRPC, Permission: permission.KVGet}
	other := Call{Method: otherTestMethod, Transport: TransportGRPC, Permission: permission.KVGet}

	if err := m.Admit(ctx, limited); err != nil {
		t.Fatalf("first call of the ruled method refused: %v", err)
	}
	requireMethodRateLimited(t, m.Admit(ctx, limited), admitTestMethod)
	if err := m.Admit(ctx, other); err != nil {
		t.Fatalf("first call of the other ruled method refused after the first method's bucket was spent: %v", err)
	}
	requireMethodRateLimited(t, m.Admit(ctx, other), otherTestMethod)

	public := Call{Method: admitTestMethod, Transport: TransportQUIC, Public: true, Source: "192.0.2.7:1000"}
	if err := m.Admit(context.Background(), public); err != nil {
		t.Fatalf("first public call of the ruled method refused: %v", err)
	}
	public.Source = "192.0.2.7:1001"
	requireMethodRateLimited(t, m.Admit(context.Background(), public), admitTestMethod)
}

// TestMethodRule_PublicRefusalNamesSystemTenant: a public call refused by a
// method rule names the system tenant its bucket is keyed by, and the
// refusal writes exactly one denial, under that tenant, for the call's source
// host; the admitted call writes none (#2632).
func TestMethodRule_PublicRefusalNamesSystemTenant(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(admitTestMethod, oneCall)
	logger := &mockAuditLogger{}
	m := methodLimited(t, policies, WithAuditLogger(logger))
	public := Call{Method: admitTestMethod, Transport: TransportQUIC, Public: true, Source: "192.0.2.9:1000"}
	if err := m.Admit(context.Background(), public); err != nil {
		t.Fatalf("first public call refused: %v", err)
	}
	err := m.Admit(context.Background(), public)
	requireMethodRateLimited(t, err, admitTestMethod)
	var rl *RateLimitedError
	_ = errors.As(err, &rl)
	if rl.TenantID != tenantid.System {
		t.Fatalf("RateLimitedError.TenantID = %q, want %q", rl.TenantID, tenantid.System)
	}
	if !strings.Contains(rl.Error(), tenantid.System) {
		t.Fatalf("refusal %q does not name the %s tenant", rl.Error(), tenantid.System)
	}
	if len(logger.entries) != 1 {
		t.Fatalf("audit entries = %d, want exactly 1: the refusal's denial", len(logger.entries))
	}
	denial := logger.entries[0]
	if denial.Result != audit.ResultDenied || denial.TenantID != tenantid.System || denial.Subject != "192.0.2.9" {
		t.Fatalf("refusal audited as %s in tenant %q for %q, want %s in tenant %q for %q",
			denial.Result, denial.TenantID, denial.Subject, audit.ResultDenied, tenantid.System, "192.0.2.9")
	}
}

// TestRateLimit_EmptyTenantRefusalAuditsSystemTenant: an authenticated caller
// whose identity carries an empty tenant, refused by a method rule or by a
// permission rule, is told the system tenant refused it, and the audit
// record of the refusal names the same tenant, so a query of the system
// tenant's trail finds it (#2632). The caller's identity is not modified.
func TestRateLimit_EmptyTenantRefusalAuditsSystemTenant(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method string
		rules  func(*ratelimit.Registry)
	}{
		{"method rule", admitTestMethod, func(r *ratelimit.Registry) { r.RegisterMethod(admitTestMethod, oneCall) }},
		{"permission rule", "", func(r *ratelimit.Registry) { r.Register(permission.KVGet, oneCall) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policies := ratelimit.NewRegistry()
			tc.rules(policies)
			limiter := ratelimit.NewTokenBucketLimiter()
			t.Cleanup(func() { _ = limiter.Close() })
			logger := &mockAuditLogger{}
			m := newTestMiddleware(&mockAuthorizer{}, WithRateLimiter(limiter), WithRateLimitPolicies(policies), WithAuditLogger(logger))
			identity := &auth.Identity{Subject: "alice"}
			ctx := auth.WithIdentity(context.Background(), identity)
			call := Call{Method: admitTestMethod, Transport: TransportGRPC, Permission: permission.KVGet}

			if err := m.Admit(ctx, call); err != nil {
				t.Fatalf("first call refused: %v", err)
			}
			err := m.Admit(ctx, call)
			requireMethodRateLimited(t, err, tc.method)
			var rl *RateLimitedError
			_ = errors.As(err, &rl)
			if rl.TenantID != tenantid.System {
				t.Fatalf("RateLimitedError.TenantID = %q, want %q", rl.TenantID, tenantid.System)
			}
			if len(logger.entries) != 2 {
				t.Fatalf("audit entries = %d, want 2", len(logger.entries))
			}
			refusal := logger.entries[1]
			if refusal.Result != audit.ResultDenied || refusal.TenantID != rl.TenantID {
				t.Fatalf("refusal audited as %s in tenant %q, want %s in tenant %q", refusal.Result, refusal.TenantID, audit.ResultDenied, rl.TenantID)
			}
			if identity.TenantID != "" {
				t.Fatalf("caller's identity tenant changed to %q", identity.TenantID)
			}
		})
	}
}

// TestMethodRule_AndPermissionRuleBothApply: with a rule on the method and a
// rule on its permission, a call must pass both. The method's bucket is
// charged first, so once it is spent the permission's bucket is not charged.
func TestMethodRule_AndPermissionRuleBothApply(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(admitTestMethod, oneCall)
	policies.Register(permission.KVGet, ratelimit.Policy{RatePerSecond: 0.001, Burst: 2})
	m := methodLimited(t, policies)
	ctx := aliceContext()
	limited := Call{Method: admitTestMethod, Transport: TransportGRPC, Permission: permission.KVGet}
	other := Call{Method: otherTestMethod, Transport: TransportGRPC, Permission: permission.KVGet}

	if err := m.Admit(ctx, limited); err != nil {
		t.Fatalf("first call refused: %v", err)
	}
	// The method's bucket is spent: refused on the method, not the permission.
	requireMethodRateLimited(t, m.Admit(ctx, limited), admitTestMethod)
	// The permission's bucket had two calls, one spent by the first call and
	// none by the refused one: one is left for another method.
	if err := m.Admit(ctx, other); err != nil {
		t.Fatalf("second call under the permission refused: %v", err)
	}
	requireMethodRateLimited(t, m.Admit(ctx, other), "")
}

// TestMethodRule_TwoTenantsSameSubject: the same subject in two tenants is
// two callers, each with its own bucket for the method.
func TestMethodRule_TwoTenantsSameSubject(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(admitTestMethod, oneCall)
	m := methodLimited(t, policies)
	call := Call{Method: admitTestMethod, Transport: TransportGRPC, Permission: permission.KVGet}
	acme := aliceContext()
	globex := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice", TenantID: "globex"})

	if err := m.Admit(acme, call); err != nil {
		t.Fatalf("alice in acme refused: %v", err)
	}
	if err := m.Admit(globex, call); err != nil {
		t.Fatalf("alice in globex refused after alice in acme spent her bucket: %v", err)
	}
	requireMethodRateLimited(t, m.Admit(acme, call), admitTestMethod)
	requireMethodRateLimited(t, m.Admit(globex, call), admitTestMethod)
}
