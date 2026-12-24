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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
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
	var e *ratelimit.UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "NewStandaloneNode = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Empty(t, e.Transport, "with authentication off no listener enforces a method rule")
	require.Nil(t, n)
}

// TestNewStandaloneNode_UnauthenticatedFreezesMethodRules: an SDK node with
// authentication disabled and no method rule starts, and its method rules
// are then fixed: a RegisterMethod on its registry panics rather than being
// accepted and never charged (#2632).
func TestNewStandaloneNode_UnauthenticatedFreezesMethodRules(t *testing.T) {
	policies := ratelimit.NewRegistry()

	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.AdminPort = freeTCPPort(t)

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	require.NoError(t, err)
	require.NotNil(t, n)
	t.Cleanup(func() { _ = n.Close() })

	require.Panics(t, func() {
		policies.RegisterMethod("/acme.widgets.v1.WidgetService/GetWidget", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	}, "RegisterMethod after an unauthenticated node started must panic")
	require.Empty(t, policies.MethodEntries(), "a rule registered after start joined the registry")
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

	n, err := NewStandaloneNode(context.Background(), sealedStandaloneConfig(t, t.TempDir()), nil, WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "NewStandaloneNode = %T(%v), want *UnenforcedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Empty(t, e.Transport, "with authentication off no listener enforces a method rule")
	require.Nil(t, n)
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
	var e *UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "NewClusteredNode = %T(%v), want *UnenforcedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Empty(t, e.Transport, "with authentication off no listener enforces a method rule")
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

// TestNewStandaloneNode_MethodRuleRefusalClosesLimiter: a standalone node
// with node-level rate-limit policies and no WithRateLimiter builds the
// limiter itself, and a boot refused on a misspelt method rule closes it, so
// no reap goroutine outlives the refused boot (#2632). A module charges the
// limiter through the node's middleware before the refusal, so the limiter
// runs its reaper and a refused boot that left it open would show (#2636).
func TestNewStandaloneNode_MethodRuleRefusalClosesLimiter(t *testing.T) {
	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	policies.Register(permission.AdminStatus, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false

	before := tokenBucketReapers()
	mod := &chargeOnRegisterModule{before: before}
	n, err := NewStandaloneNode(context.Background(), cfg,
		[]server.ServerOption{server.WithModule(mod)}, WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnknownMethodError
	require.True(t, errors.As(err, &e), "NewStandaloneNode = %T(%v), want *UnknownMethodError", err, err)
	require.Nil(t, n)
	require.NoError(t, mod.chargeErr, "the module's request was not charged through the node's middleware")
	require.True(t, mod.reaperStarted, "the charged limiter started no reaper, so the cleanup under test closes nothing")

	// A closed limiter's reaper has returned when Close does; this covers
	// only the goroutine leaving the scheduler after that.
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := tokenBucketReapers()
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

// waitLimiterReapers waits until tokenBucketReapers is want, failing with what
// after five seconds. A closed limiter's reaper has returned when Close does;
// the wait covers only the goroutine leaving the scheduler after that.
func waitLimiterReapers(t *testing.T, want int, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := tokenBucketReapers()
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
	before := tokenBucketReapers()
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
	// A limiter reaps from its first charge on; charge the node's own one as
	// a request would, so its reaper runs. The data plane owns it.
	n.ownedRateLimiter.Allow("k", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	// Allow starts the reaper on its own goroutine: wait, bounded, for it to
	// show rather than read the count once (#2636).
	booted := before + 1
	waitLimiterReapers(t, booted, "after the boot's limiter charged")

	pending := n.retainedStandalone
	require.NotNil(t, pending, "the booted node retained no boot to rebuild from")
	n.teardownDataPlane()
	waitLimiterReapers(t, before, "after the data plane was torn down")

	require.NoError(t, n.completeStandaloneBoot(context.Background(), pending))
	require.NotNil(t, n.ownedRateLimiter, "the rebuild built no limiter")
	n.ownedRateLimiter.Allow("k", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	waitLimiterReapers(t, booted, "after the data plane was rebuilt")

	closed = true
	require.NoError(t, n.Close())
	waitLimiterReapers(t, before, "after Close")
}

// TestNewStandaloneNode_CallerLimiterOutlivesClose: a limiter the caller
// supplies through WithRateLimiter is the caller's: Close leaves its reap
// goroutine running (#2636).
func TestNewStandaloneNode_CallerLimiterOutlivesClose(t *testing.T) {
	before := tokenBucketReapers()
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	// A limiter reaps from its first charge on: charge it so a Close that
	// stopped it would show, and wait, bounded, for its reaper to run before
	// the node exists, so the count below is the caller's reaper and nothing
	// still starting.
	limiter.Allow("k", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	waitLimiterReapers(t, before+1, "after the caller's limiter charged")
	n, err := NewStandaloneNode(context.Background(), authenticatedLimiterConfig(t), nil,
		WithRateLimiter(limiter), WithRateLimitPolicies(ratelimit.NewRegistry()))
	require.NoError(t, err)
	require.Nil(t, n.ownedRateLimiter, "the node built a limiter of its own beside the caller's")
	require.NoError(t, n.Close())

	// Close returns only once a limiter it closes has stopped reaping, so one
	// count after it shows whether it stopped the caller's.
	require.Equal(t, before+1, tokenBucketReapers(), "limiter reap goroutines after Close: Close stopped the caller's limiter")
	require.NoError(t, limiter.Close())
	waitLimiterReapers(t, before, "after the caller closed its limiter")
}

// TestNewClusteredNode_SealDisabledRefusesMethodRuleBeforeRaftHost: a
// clustered node with sealing and authentication off builds its Raft host in
// the constructor, and refuses a method rule before that host binds its
// transport. The members name a second replica, which is never started, so
// the host would bind its port (one member builds it without a transport);
// that port is held here, so a constructor that reached the host would fail
// on the bind, or wait for the peer, instead of reporting the refusal
// (#2632).
func TestNewClusteredNode_SealDisabledRefusesMethodRuleBeforeRaftHost(t *testing.T) {
	ca := newOperatorCA(t)
	raftPorts, err := qrdbdharness.ReserveUDPPorts(2)
	require.NoError(t, err)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[0])
	peerAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[1])
	certPEM, keyPEM := ca.nodeIdentity(t, raftAddr)
	peerCertPEM, _ := ca.nodeIdentity(t, peerAddr)
	peerIdentity, err := MemberIdentityFromPEM(peerCertPEM)
	require.NoError(t, err)

	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Seal.Enabled = false
	cfg.Raft.DataDir = t.TempDir()
	cfg.Raft.ReplicaID = 1
	cfg.Raft.RaftAddress = raftAddr
	cfg.Raft.ListenAddress = raftAddr
	cfg.Raft.MemberIdentities = "2=" + peerIdentity
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false, false

	const rule = "/acme.widgets.v1.WidgetService/GetWidget"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(rule, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	raftHeld, err := net.ListenPacket("udp", raftAddr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = raftHeld.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	n, err := NewClusteredNode(ctx, cfg, map[uint64]string{1: raftAddr, 2: peerAddr}, nil,
		WithRaftMTLS(&RaftMTLSConfig{CACert: ca.certPEM, Cert: certPEM, Key: keyPEM}),
		WithRateLimitPolicies(policies))
	if n != nil {
		t.Cleanup(func() { _ = n.Close() })
	}
	var e *UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "NewClusteredNode = %T(%v), want *UnenforcedMethodRuleError", err, err)
	require.Equal(t, rule, e.Method)
	require.Empty(t, e.Transport, "with authentication off no listener enforces a method rule")
	require.Nil(t, n)
}

// TestServeSealedWindow_RefusesMethodRuleBeforeListening: a rule an embedder
// registers on a sealed node, after the node was built and before its
// sealed-window listener starts, is refused with authentication off before
// that listener binds: ServeSealedWindow returns the refusal, not the
// cancellation it would report once its listener had been up (#2632).
func TestServeSealedWindow_RefusesMethodRuleBeforeListening(t *testing.T) {
	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	cfg := sealedStandaloneConfig(t, t.TempDir())

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	require.NoError(t, err)
	require.True(t, n.IsSealed())
	t.Cleanup(func() { _ = n.Close() })

	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // a listener that started would return SealedWindowCanceledError
	err = ServeSealedWindow(ctx, n)
	var e *ratelimit.UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "ServeSealedWindow = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Empty(t, e.Transport)
	require.True(t, n.IsSealed())
}

// TestServeSealedWindow_RefusalReleasesListeners: the sockets a caller hands
// ServeSealedWindow (WithRESTListener, WithGRPCListener) are released when
// the method-rule refusal stops it before its listener starts: the caller
// can bind the same addresses again at once. They are not the node's own
// sockets, so Node.Close would never close them (#2632).
func TestServeSealedWindow_RefusalReleasesListeners(t *testing.T) {
	policies := ratelimit.NewRegistry()
	cfg := sealedStandaloneConfig(t, t.TempDir())

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	require.NoError(t, err)
	require.True(t, n.IsSealed())
	t.Cleanup(func() { _ = n.Close() })

	policies.RegisterMethod("/acme.widgets.v1.WidgetService/GetWidget", ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	restLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = restLn.Close() })
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = grpcLn.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = ServeSealedWindow(ctx, n, server.WithRESTListener(restLn), server.WithGRPCListener(grpcLn))
	var e *ratelimit.UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "ServeSealedWindow = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)

	for name, addr := range map[string]string{"REST": restLn.Addr().String(), "gRPC": grpcLn.Addr().String()} {
		ln, err := net.Listen("tcp", addr)
		require.NoError(t, err, "the refused sealed window left the %s socket on %s bound", name, addr)
		_ = ln.Close()
	}
}

// TestServeSealedWindow_AuthenticatedRefusesMethodRuleBeforeListening pins
// the refusal with authentication enabled: the sealed-window listener is
// built without the node's policy registry, so a rule would go unchecked
// while the window is open. A rule on a module method is refused, naming the
// REST listener, before that listener's socket is taken, and the socket is
// released (#2632).
func TestServeSealedWindow_AuthenticatedRefusesMethodRuleBeforeListening(t *testing.T) {
	const widget = "/acme.widgets.v1.WidgetService/GetWidget"
	policies := ratelimit.NewRegistry()
	cfg := sealedStandaloneConfig(t, t.TempDir())
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
	cfg.Protocols.REST = true

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	require.NoError(t, err)
	require.True(t, n.IsSealed())
	t.Cleanup(func() { _ = n.Close() })

	policies.RegisterMethod(widget, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	restLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = restLn.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // a listener that started would return SealedWindowCanceledError
	err = ServeSealedWindow(ctx, n, server.WithRESTListener(restLn), server.WithTLS(selfSignedTLSConfig(t)))
	var e *ratelimit.UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "ServeSealedWindow = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	require.Equal(t, widget, e.Method)
	require.Equal(t, "rest", e.Transport)
	require.True(t, n.IsSealed())

	ln, err := net.Listen("tcp", restLn.Addr().String())
	require.NoError(t, err, "the refused sealed window left the REST socket on %s bound", restLn.Addr())
	_ = ln.Close()
}

// TestServeSealedWindow_AuthenticatedRefusesBuiltinMethodRule: with
// authentication enabled a rule on a built-in seal operation the window
// serves (BarrierStatus) is refused as the server's start refuses it, with
// *ratelimit.BuiltinMethodRuleError naming the permission that applies
// instead -- not with a transport refusal whose remedy, disabling a
// listener, cannot make a built-in rule valid. It is refused before any
// listener binds, ahead of a module rule that sorts first, and the socket the
// caller handed over is released (plan 2357, #2632).
func TestServeSealedWindow_AuthenticatedRefusesBuiltinMethodRule(t *testing.T) {
	const barrierStatus = "/qrdb.v1.QRDBService/BarrierStatus"
	policies := ratelimit.NewRegistry()
	cfg := sealedStandaloneConfig(t, t.TempDir())
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
	cfg.Protocols.REST = true

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	require.NoError(t, err)
	require.True(t, n.IsSealed())
	t.Cleanup(func() { _ = n.Close() })

	policies.RegisterMethod("/acme.widgets.v1.WidgetService/GetWidget", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	policies.RegisterMethod(barrierStatus, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	restLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = restLn.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // a listener that started would return SealedWindowCanceledError
	err = ServeSealedWindow(ctx, n, server.WithRESTListener(restLn), server.WithTLS(selfSignedTLSConfig(t)))
	var e *ratelimit.BuiltinMethodRuleError
	require.True(t, errors.As(err, &e), "ServeSealedWindow = %T(%v), want *ratelimit.BuiltinMethodRuleError", err, err)
	require.Equal(t, barrierStatus, e.Method)
	require.True(t, e.Permission != "" || e.ServiceThrottled, "the refusal names neither the permission nor the service throttle that applies: %+v", e)
	require.True(t, n.IsSealed())

	ln, err := net.Listen("tcp", restLn.Addr().String())
	require.NoError(t, err, "the refused sealed window left the REST socket on %s bound", restLn.Addr())
	_ = ln.Close()
}

// selfSignedTLSConfig returns a server TLS config with a fresh self-signed
// certificate for 127.0.0.1, so a test's REST listener can start.
func selfSignedTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	return tlstest.Listener(t, nil, tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	})
}

// TestUnseal_StandaloneRefusesRuleRegisteredBeforeStart: a sealed standalone
// node with authentication off is built with an empty registry, so nothing
// is refused at construction; a rule an embedder registers after that, and
// before the node's server starts, is refused at Unseal with
// *UnenforcedMethodRuleError naming that method. The REST port is held here,
// so a boot that reached the listener would fail on the bind instead: a
// final check that froze the registry and ignored the rules it found would
// not pass (#2695).
func TestUnseal_StandaloneRefusesRuleRegisteredBeforeStart(t *testing.T) {
	const late = "/acme.widgets.v1.WidgetService/ListWidgets"
	policies := ratelimit.NewRegistry()
	cfg := sealedStandaloneConfig(t, t.TempDir())
	cfg.Protocols.REST = true
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.AdminPort = freeTCPPort(t)

	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithRateLimitPolicies(policies))
	require.NoError(t, err)
	require.True(t, n.IsSealed())
	t.Cleanup(func() { _ = n.Close() })

	policies.RegisterMethod(late, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	restHeld, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.Server.AdminPort)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = restHeld.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err = n.Unseal(ctx, seal.MustCredentials(ctx, []byte("standalone-method-rule")))
	var e *UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "Unseal = %T(%v), want *UnenforcedMethodRuleError", err, err)
	require.Equal(t, late, e.Method)
	require.Empty(t, e.Transport)
	require.Panics(t, func() {
		policies.RegisterMethod("/acme.widgets.v1.WidgetService/GetWidget", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	}, "the refused start fixed the method rules")
}

// TestUnseal_ClusteredRefusesMethodRuleBeforeRaftHost: a sealed clustered
// node with authentication off refuses, at Unseal, a rule registered after
// the node was built, before it binds its Raft host transport or its cluster
// join listener. Both ports are held here, so a boot that reached either
// fails on the bind instead of reporting the refusal. The initial members
// name a second replica, which is never started: with one member the Raft
// host would be built without a transport and never bind its port, so
// holding that port could not tell a premature Raft start (#2632).
func TestUnseal_ClusteredRefusesMethodRuleBeforeRaftHost(t *testing.T) {
	ca := newOperatorCA(t)
	raftPorts, err := qrdbdharness.ReserveUDPPorts(2)
	require.NoError(t, err)
	joinPort, err := qrdbdharness.ReserveTCPPort()
	require.NoError(t, err)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[0])
	certPEM, keyPEM := ca.nodeIdentity(t, raftAddr)
	provider, err := cakey.NewStaticProvider(ca.key, ca.cert)
	require.NoError(t, err)

	peerAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[1])
	peerCertPEM, _ := ca.nodeIdentity(t, peerAddr)
	peerIdentity, err := MemberIdentityFromPEM(peerCertPEM)
	require.NoError(t, err)

	cfg := sealedStandaloneConfig(t, t.TempDir())
	cfg.Raft.ReplicaID = 1
	cfg.Raft.RaftAddress = raftAddr
	cfg.Raft.ListenAddress = raftAddr
	cfg.Raft.MemberIdentities = "2=" + peerIdentity
	cfg.ClusterJoin.Enabled = true
	cfg.ClusterJoin.ListenHost = "127.0.0.1"
	cfg.ClusterJoin.ListenPort = joinPort

	const misspelt = "/acme.widgets.v1.WidgetService/GetWidgt"
	policies := ratelimit.NewRegistry()
	n, err := NewClusteredNode(context.Background(), cfg, map[uint64]string{1: raftAddr, 2: peerAddr}, nil,
		WithRaftMTLS(&RaftMTLSConfig{CACert: ca.certPEM, Cert: certPEM, Key: keyPEM}),
		WithClusterCAKeyProvider(provider),
		WithRateLimitPolicies(policies))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.True(t, n.IsSealed())

	policies.RegisterMethod(misspelt, ratelimit.Policy{RatePerSecond: 1, Burst: 1})

	raftHeld, err := net.ListenPacket("udp", raftAddr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = raftHeld.Close() })
	joinHeld, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(joinPort)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = joinHeld.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err = n.Unseal(ctx, seal.MustCredentials(ctx, []byte("clustered-method-rule")))
	var e *ratelimit.UnenforcedMethodRuleError
	require.True(t, errors.As(err, &e), "Unseal = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	require.Equal(t, misspelt, e.Method)
	require.Empty(t, e.Transport)
	require.True(t, n.IsSealed(), "a refused Unseal leaves the node sealed")
}
