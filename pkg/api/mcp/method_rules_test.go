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

package mcp

import (
	"errors"
	"net"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestStart_RefusesMethodRuleOnItsMiddleware: Start refuses a method rule on
// the middleware the listener admits through, naming the first rule in order
// and the MCP listener, before it binds, and freezes the rules; a middleware
// with permission rules alone, or none, passes the check (#2632).
func TestStart_RefusesMethodRuleOnItsMiddleware(t *testing.T) {
	if err := unenforcedMethodRuleError(nil); err != nil {
		t.Fatalf("no middleware: %v", err)
	}
	policies := ratelimit.NewRegistry()
	if err := unenforcedMethodRuleError(authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))); err != nil {
		t.Fatalf("no method rule: %v", err)
	}
	policies = ratelimit.NewRegistry()
	policies.RegisterMethod("/acme.v1.Widgets/Put", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	policies.RegisterMethod("/acme.v1.Widgets/Get", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	srv := NewServer(nil, nil, addr, WithListener(ln), WithAuthMiddleware(mw))
	err = srv.Start()
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Method != "/acme.v1.Widgets/Get" || e.Transport != string(authmw.TransportMCP) {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming /acme.v1.Widgets/Get on mcp", err, err)
	}
	again, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listener not released after the refusal: %v", err)
	}
	_ = again.Close()
	defer func() {
		if recover() == nil {
			t.Fatal("RegisterMethod after the refused Start did not panic: the rules were not frozen")
		}
	}()
	policies.RegisterMethod("/acme.v1.Widgets/List", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
}

// TestCheckMethodRules_ReadsTheMiddlewareTheOptionsInstall: CheckMethodRules
// checks the middleware the last WithAuthMiddleware among the options
// supplies, as NewServer installs it, and passes with none (#2632).
func TestCheckMethodRules_ReadsTheMiddlewareTheOptionsInstall(t *testing.T) {
	if err := CheckMethodRules(); err != nil {
		t.Fatalf("no options: %v", err)
	}
	plain := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod("/acme.v1.Widgets/Get", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	ruled := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))

	if err := CheckMethodRules(WithAuthMiddleware(ruled), WithAuthMiddleware(plain)); err != nil {
		t.Fatalf("a later option replaced the ruled middleware, yet: %v", err)
	}
	err := CheckMethodRules(WithAuthMiddleware(plain), WithAuthMiddleware(ruled))
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Method != "/acme.v1.Widgets/Get" || e.Transport != string(authmw.TransportMCP) {
		t.Fatalf("CheckMethodRules = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming /acme.v1.Widgets/Get on mcp", err, err)
	}
}
