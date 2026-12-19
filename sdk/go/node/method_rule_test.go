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
	"fmt"
	"net"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// TestNewStandaloneNode_MethodRuleRefusedWithoutAuthentication: an SDK node
// with authentication disabled refuses a method rule, even a misspelled one,
// instead of starting with the rule silently dropped (#2632).
func TestNewStandaloneNode_MethodRuleRefusedWithoutAuthentication(t *testing.T) {
	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST = true
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.AdminPort = freeTCPPort(t)

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnauthenticatedMethodRuleError
	require.True(t, errors.As(err, &e), "NewStandaloneNode = %T(%v), want *UnauthenticatedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Nil(t, n)
}

// TestNewStandaloneNode_AuthDisabledFreezesMethodRules: an SDK node with
// authentication disabled boots with an empty method-rule registry, and a
// method rule the embedder registers on that registry afterwards panics: no
// middleware runs, so the running node would charge it nothing (#2632).
func TestNewStandaloneNode_AuthDisabledFreezesMethodRules(t *testing.T) {
	policies := ratelimit.NewRegistry()

	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	// No listener: the node boots without TLS material, and the rules are
	// frozen by the build, not by a transport.
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.Panics(t, func() {
		policies.RegisterMethod("/acme.widgets.v1.WidgetService/GetWidget", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	}, "RegisterMethod on a running auth-disabled node did not panic: the method rules were left writable")
}

// operatorUnsealStandaloneConfig is an auth-disabled standalone config whose
// barrier waits for an operator: the passphrase strategy with no
// WithSealPassphrase, so NewStandaloneNode returns the node pending unseal.
func operatorUnsealStandaloneConfig(t *testing.T) *qrdbconfig.Config {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "passphrase"
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false
	return cfg
}

// TestNewStandaloneNode_OperatorUnsealMethodRuleRefusedWithoutAuthentication:
// a standalone node that would wait for operator unseal refuses a method rule
// while authentication is disabled before it returns, as an auto-unsealed one
// does: the unseal-time wiring that refuses it otherwise would run only after
// ServeSealedWindow had started the node's listeners (#2636).
func TestNewStandaloneNode_OperatorUnsealMethodRuleRefusedWithoutAuthentication(t *testing.T) {
	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	n, err := NewStandaloneNode(context.Background(), operatorUnsealStandaloneConfig(t), nil, WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnauthenticatedMethodRuleError
	require.True(t, errors.As(err, &e), "NewStandaloneNode = %T(%v), want *UnauthenticatedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Nil(t, n)
}

// TestNewStandaloneNode_OperatorUnsealAuthDisabledFreezesMethodRules: an
// auth-disabled standalone node returned pending operator unseal has already
// frozen its method rules, so a rule registered while it waits panics
// instead of joining after the check (#2636).
func TestNewStandaloneNode_OperatorUnsealAuthDisabledFreezesMethodRules(t *testing.T) {
	policies := ratelimit.NewRegistry()
	n, err := NewStandaloneNode(context.Background(), operatorUnsealStandaloneConfig(t), nil, WithRateLimitPolicies(policies))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.True(t, n.IsSealed(), "the node did not wait for operator unseal; the test no longer covers the pending path")
	require.Panics(t, func() {
		policies.RegisterMethod("/acme.widgets.v1.WidgetService/GetWidget", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	}, "RegisterMethod on an auth-disabled node pending unseal did not panic: the method rules were left writable")
}

// TestNewClusteredNode_OperatorUnsealMethodRuleRefusedWithoutAuthentication:
// a clustered node that would wait for operator unseal refuses a method rule
// while authentication is disabled before it returns (#2636).
func TestNewClusteredNode_OperatorUnsealMethodRuleRefusedWithoutAuthentication(t *testing.T) {
	ca := newOperatorCA(t)
	raftPorts, err := qrdbdharness.ReserveUDPPorts(1)
	require.NoError(t, err)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[0])
	certPEM, keyPEM := ca.nodeIdentity(t, raftAddr)
	provider, err := cakey.NewStaticProvider(ca.key, ca.cert)
	require.NoError(t, err)

	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Raft.ReplicaID = 1
	cfg.Raft.RaftAddress = raftAddr
	cfg.Raft.ListenAddress = raftAddr
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "passphrase"
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false

	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	n, err := NewClusteredNode(context.Background(), cfg, map[uint64]string{1: raftAddr}, nil,
		WithRaftMTLS(&RaftMTLSConfig{CACert: ca.certPEM, Cert: certPEM, Key: keyPEM}),
		WithClusterCAKeyProvider(provider),
		WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnauthenticatedMethodRuleError
	require.True(t, errors.As(err, &e), "NewClusteredNode = %T(%v), want *UnauthenticatedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Nil(t, n)
}

// TestNewClusteredNode_MethodRuleRefusalStopsClusterJoin: a clustered node
// whose boot is refused on a method rule after its cluster join listener
// started stops that listener, so its port is free for a corrected retry in
// the same process (#2632).
func TestNewClusteredNode_MethodRuleRefusalStopsClusterJoin(t *testing.T) {
	ca := newOperatorCA(t)
	raftPorts, err := qrdbdharness.ReserveUDPPorts(1)
	require.NoError(t, err)
	joinPort, err := qrdbdharness.ReserveTCPPort()
	require.NoError(t, err)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[0])
	certPEM, keyPEM := ca.nodeIdentity(t, raftAddr)
	provider, err := cakey.NewStaticProvider(ca.key, ca.cert)
	require.NoError(t, err)

	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Raft.ReplicaID = 1
	cfg.Raft.RaftAddress = raftAddr
	cfg.Raft.ListenAddress = raftAddr
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false
	cfg.ClusterJoin.Enabled = true
	cfg.ClusterJoin.ListenHost = "127.0.0.1"
	cfg.ClusterJoin.ListenPort = joinPort

	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	n, err := NewClusteredNode(context.Background(), cfg, map[uint64]string{1: raftAddr}, nil,
		WithRaftMTLS(&RaftMTLSConfig{CACert: ca.certPEM, Cert: certPEM, Key: keyPEM}),
		WithClusterCAKeyProvider(provider),
		WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnknownMethodError
	require.True(t, errors.As(err, &e), "NewClusteredNode = %T(%v), want *UnknownMethodError", err, err)
	require.Nil(t, n)

	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(joinPort)))
	require.NoError(t, err, "the refused boot left its cluster join listener on port %d", joinPort)
	_ = ln.Close()
}

// limiterReaperOrigin is the stack line every reap goroutine a
// TokenBucketLimiter starts carries from the moment it exists.
const limiterReaperOrigin = "created by github.com/jeremyhahn/go-qrdb/pkg/ratelimit.NewTokenBucketLimiter"

// limiterReapers counts the live reap goroutines of token-bucket limiters.
func limiterReapers() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), limiterReaperOrigin)
		}
		buf = make([]byte, 2*len(buf))
	}
}

// TestNewStandaloneNode_MethodRuleRefusalClosesLimiter: a standalone node
// with node-level rate-limit policies and no WithRateLimiter builds the
// limiter itself, and a boot refused on a misspelt method rule closes it, so
// no reap goroutine outlives the refused boot (#2632).
func TestNewStandaloneNode_MethodRuleRefusalClosesLimiter(t *testing.T) {
	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false

	before := limiterReapers()
	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnknownMethodError
	require.True(t, errors.As(err, &e), "NewStandaloneNode = %T(%v), want *UnknownMethodError", err, err)
	require.Nil(t, n)

	// A closed limiter's reaper has returned when Close does; this covers
	// only the goroutine leaving the scheduler after that.
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := limiterReapers()
		if got <= before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d limiter reap goroutines after the refused boot, want %d: the limiter the node built was never closed", got, before)
		}
		runtime.Gosched()
	}
}

// TestNewStandaloneNode_AuthDisabledBuildsNoLimiter: an auth-disabled node
// with rate-limit policies and no WithRateLimiter builds no limiter: no
// middleware runs, so its reap goroutine would serve nothing (#2636).
func TestNewStandaloneNode_AuthDisabledBuildsNoLimiter(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(ratelimit.NewRegistry()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.Nil(t, n.ownedRateLimiter, "the auth-disabled node built a limiter nothing charges")
}

// waitLimiterReapers waits until limiterReapers is want, failing with what
// after five seconds. A closed limiter's reaper has returned when Close does;
// the wait covers only the goroutine leaving the scheduler after that.
func waitLimiterReapers(t *testing.T, want int, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := limiterReapers()
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d limiter reap goroutines %s, want %d", got, what, want)
		}
		runtime.Gosched()
	}
}

// authenticatedLimiterConfig is an auth-enabled standalone config with no
// listener, so the node builds its own limiter when no WithRateLimiter is
// supplied.
func authenticatedLimiterConfig(t *testing.T) *qrdbconfig.Config {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false
	return cfg
}

// TestNewStandaloneNode_OwnedLimiterClosedOnTeardownAndClose: the limiter an
// authenticated node builds itself is closed when its data plane is torn
// down, a rebuild builds one in its place, and Close closes that one, so no
// reap goroutine outlives the graph it served (#2636).
func TestNewStandaloneNode_OwnedLimiterClosedOnTeardownAndClose(t *testing.T) {
	before := limiterReapers()
	n, err := NewStandaloneNode(context.Background(), authenticatedLimiterConfig(t), nil,
		WithRateLimitPolicies(ratelimit.NewRegistry()))
	require.NoError(t, err)
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = n.Close()
		}
	})
	require.NotNil(t, n.ownedRateLimiter, "the authenticated node built no limiter; the test no longer covers the owned one")
	// The node's own limiter is one of the reapers the boot started; the
	// data plane owns every one of them.
	booted := limiterReapers()
	require.Greater(t, booted, before, "the boot started no limiter reaper")

	pending := n.retainedStandalone
	require.NotNil(t, pending, "the booted node retained no boot to rebuild from")
	n.teardownDataPlane()
	waitLimiterReapers(t, before, "after the data plane was torn down")

	require.NoError(t, n.completeStandaloneBoot(context.Background(), pending))
	require.NotNil(t, n.ownedRateLimiter, "the rebuild built no limiter")
	waitLimiterReapers(t, booted, "after the data plane was rebuilt")

	closed = true
	require.NoError(t, n.Close())
	waitLimiterReapers(t, before, "after Close")
}

// TestNewStandaloneNode_CallerLimiterOutlivesClose: a limiter the caller
// supplies through WithRateLimiter is the caller's: Close leaves its reap
// goroutine running (#2636).
func TestNewStandaloneNode_CallerLimiterOutlivesClose(t *testing.T) {
	before := limiterReapers()
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	n, err := NewStandaloneNode(context.Background(), authenticatedLimiterConfig(t), nil,
		WithRateLimiter(limiter), WithRateLimitPolicies(ratelimit.NewRegistry()))
	require.NoError(t, err)
	require.Nil(t, n.ownedRateLimiter, "the node built a limiter of its own beside the caller's")
	require.NoError(t, n.Close())

	// Close returns only once a limiter it closes has stopped reaping; give
	// the goroutine the same time to leave the scheduler as above.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := limiterReapers(); got != before+1 {
			t.Fatalf("%d limiter reap goroutines after Close, want %d: Close stopped the caller's limiter", got, before+1)
		}
		runtime.Gosched()
	}
	require.NoError(t, limiter.Close())
	waitLimiterReapers(t, before, "after the caller closed its limiter")
}
