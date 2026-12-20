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

package server_test

import (
	"errors"
	"net"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
)

// TestNewMCPServer_RefusesMethodRule: a standalone MCP listener started with
// a middleware carrying a method rate-limit rule refuses to start, naming the
// rule and the MCP listener, and releases its listener: MCP never charges a
// method rule, so the rule would be accepted and ignored (#2632).
func TestNewMCPServer_RefusesMethodRule(t *testing.T) {
	const method = "/acme.widgets.v1.WidgetService/GetWidget"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	serverTLS, _ := mcpTestTLS(t)
	srv := sdkserver.NewMCPServer(nil, nil, addr,
		sdkserver.WithMCPServerListener(ln),
		sdkserver.WithMCPServerTLS(serverTLS),
		sdkserver.WithMCPServerAuthMiddleware(mw))
	err = srv.Start()
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Method != method || e.Transport != string(authmw.TransportMCP) {
		srv.Stop()
		t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming %s on mcp", err, err, method)
	}
	again, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listener not released after the refusal: %v", err)
	}
	_ = again.Close()
}
