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
