// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !integration

package node

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// methodRuleHealthModule serves the standard gRPC health service, so a
// method rule on Health/Check names a method a module serves.
type methodRuleHealthModule struct {
	apimodule.BaseModule
}

func (methodRuleHealthModule) Name() string { return "health" }

func (methodRuleHealthModule) RegisterGRPC(reg grpc.ServiceRegistrar) {
	healthpb.RegisterHealthServer(reg, health.NewServer())
}

// PublicGRPCMethods declares the health methods public: they carry no
// (qrdb.v1.permission) option, and MCP refuses a module whose methods have
// neither.
func (methodRuleHealthModule) PublicGRPCMethods() []string {
	return []string{healthpb.Health_Check_FullMethodName, healthpb.Health_List_FullMethodName}
}

// tokenBucketReapers counts the live goroutines reaping a
// ratelimit.TokenBucketLimiter's idle buckets: one per limiter not closed.
func tokenBucketReapers() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), "ratelimit.(*TokenBucketLimiter).reap(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// TestNewStandaloneNode_MCPMethodRuleRefusalStopsRateLimiter: a node with
// authentication on whose boot is refused because its MCP listener cannot
// enforce a method rule stops the token bucket it built for its rules, so
// the refused boot leaves no reaper goroutine running for the life of the
// process (#2632).
func TestNewStandaloneNode_MCPMethodRuleRefusalStopsRateLimiter(t *testing.T) {
	cfg := newTenantIsolationConfig(t)
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
	cfg.Protocols.MCP = true
	cfg.Server.Host = "127.0.0.1"
	cfg.MCP.Port = freeTCPPort(t)

	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(healthpb.Health_Check_FullMethodName, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	before := tokenBucketReapers()
	n, err := NewStandaloneNode(context.Background(), cfg,
		[]server.ServerOption{server.WithModule(methodRuleHealthModule{})},
		WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *ratelimit.UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "NewStandaloneNode = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	require.Equal(t, string(authmw.TransportMCP), e.Transport)
	require.Nil(t, n)

	require.Eventually(t, func() bool { return tokenBucketReapers() <= before }, 5*time.Second, 50*time.Millisecond,
		"the refused boot left a token bucket reaper running: %d before, %d after", before, tokenBucketReapers())
}

// TestNewStandaloneNode_CloseStopsRateLimiter: a node with authentication on,
// rate-limit rules and no WithRateLimiter builds its own token bucket. The
// test charges the configured AdminStatus rule through the node's own auth
// middleware -- the path every request takes -- and sees the second call
// throttled; the bucket that charged it runs a reaper (the reaper starts at
// the first charge, so a limiter that never charged runs none). Close stops
// that bucket, so no reaper outlives the node: a second bucket the middleware
// built for itself would charge the requests and keep running (#2632).
func TestNewStandaloneNode_CloseStopsRateLimiter(t *testing.T) {
	cfg := newTenantIsolationConfig(t)
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
	cfg.Protocols.MCP = false
	cfg.Server.Host = "127.0.0.1"

	policies := ratelimit.NewRegistry()
	policies.Register(permission.AdminStatus, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	before := tokenBucketReapers()
	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	require.NoError(t, err)
	require.NotNil(t, n)
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = n.Close()
		}
	})
	require.NotNil(t, n.ownedRateLimiter, "the node built no token bucket of its own for its rules")
	require.LessOrEqual(t, tokenBucketReapers(), before, "the node's token bucket runs a reaper before it charged any request")

	mw := n.AuthMiddleware()
	require.NotNil(t, mw, "the node with authentication on has no auth middleware")
	charged := tokenBucketReapers()
	ctx := context.Background()
	require.NoError(t, mw.CheckLoginRateLimit(ctx, tenantid.System, "rf2640g-close-test", permission.AdminStatus),
		"the node's middleware refused the first AdminStatus request")
	var limited *authmw.RateLimitedError
	err = mw.CheckLoginRateLimit(ctx, tenantid.System, "rf2640g-close-test", permission.AdminStatus)
	require.True(t, errors.As(err, &limited), "second AdminStatus request = %T(%v), want *middleware.RateLimitedError", err, err)
	require.Eventually(t, func() bool { return tokenBucketReapers() > charged }, 5*time.Second, 10*time.Millisecond,
		"the started node's token bucket runs no reaper after it charged a request")

	require.NoError(t, n.Close())
	closed = true
	require.Nil(t, n.ownedRateLimiter, "Close left the node holding its token bucket")
	require.Eventually(t, func() bool { return tokenBucketReapers() <= before }, 5*time.Second, 50*time.Millisecond,
		"Close left the token bucket reaper running: %d before, %d after", before, tokenBucketReapers())
}
