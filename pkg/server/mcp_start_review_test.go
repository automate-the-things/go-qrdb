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

package server

import (
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// startRecovering runs srv.Start and turns a panic into an error, so a test
// reports it instead of dying.
func startRecovering(srv *Server) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("Start panicked: %v", r)
		}
	}()
	return srv.Start()
}

// requireAddrsFree fails the test unless every TCP address in addrs binds
// again: nothing still listens on any of them.
func requireAddrsFree(t *testing.T, addrs []string) {
	t.Helper()
	for _, addr := range addrs {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Errorf("MCP address %s still held after Stop: %v", addr, err)
			continue
		}
		_ = ln.Close()
	}
}

// TestStart_RetryAfterMethodRuleRefusalRefusesClosedMCPOptionListener: an
// MCP-only server whose WithMCPServerOptions option hands the MCP server a
// listener and, on the first Start, middleware with a method rule. The
// refusal closes that listener. The retried Start, whose option now supplies
// middleware without the rule and the same listener, refuses with
// *PreboundSocketError rather than report success on the closed socket, which
// MCPAddr would then advertise (#2640 review).
func TestStart_RetryAfterMethodRuleRefusalRefusesClosedMCPOptionListener(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(healthpb.Health_Check_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	ruled := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))
	corrected := authmw.New(allowAll{})

	mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = mcpLn.Close() })
	builds := 0
	middleware := mcpapi.ServerOption(func(m *mcpapi.Server) {
		builds++
		mw := corrected
		if builds == 1 {
			mw = ruled
		}
		mcpapi.WithAuthMiddleware(mw)(m)
	})

	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithAuthMiddleware(authmw.New(allowAll{})),
		WithModule(healthModule{}),
		WithMCPServerOptions(mcpapi.WithListener(mcpLn), middleware))

	var refusal *ratelimit.UnenforcedMethodRuleError
	if err := srv.Start(); !errors.As(err, &refusal) {
		srv.Stop()
		t.Fatalf("first Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	}
	err = srv.Start()
	if err == nil {
		addr := srv.MCPAddr()
		stopWithin(t, srv, 30*time.Second)
		t.Fatalf("retried Start on the MCP listener the refusal closed = nil (MCPAddr %q), want *PreboundSocketError", addr)
	}
	var e *PreboundSocketError
	if !errors.As(err, &e) || e.Protocol != "mcp" {
		t.Fatalf("retried Start = %T(%v), want *PreboundSocketError for mcp", err, err)
	}
	if builds != 2 {
		t.Fatalf("the MCP option was applied %d times, want twice: the retry never built its MCP server", builds)
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr after the refused retry = %q, want \"\"", addr)
	}
}

// sliceListener is a net.Listener of a value type that is not comparable: it
// holds a slice, so == between two of them panics.
type sliceListener struct {
	net.Listener
	tags []string
}

// TestStart_RetryRefusesClosedNonComparableMCPListener: an MCP-only server
// handed, through WithMCPServerOptions, a listener whose dynamic type is a
// value type holding a slice. A Start whose module fails closes it in its
// rollback; the retried Start on the same listener refuses with
// *PreboundSocketError, and does not panic comparing it with the listener
// recorded as closed (#2640 review).
func TestStart_RetryRefusesClosedNonComparableMCPListener(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = inner.Close() })
	ln := sliceListener{Listener: inner, tags: []string{"embedder"}}
	errModule := errors.New("module start failed")
	calls := 0
	mod := &startHookModule{start: func() error {
		calls++
		if calls == 1 {
			return errModule
		}
		return nil
	}}
	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithModule(mod),
		WithMCPServerOptions(mcpapi.WithListener(ln)))

	if err := srv.Start(); !errors.Is(err, errModule) {
		srv.Stop()
		t.Fatalf("first Start = %v, want the module's start error", err)
	}
	err = startRecovering(srv)
	if err == nil {
		stopWithin(t, srv, 30*time.Second)
		t.Fatal("retried Start on the closed listener = nil, want *PreboundSocketError")
	}
	var e *PreboundSocketError
	if !errors.As(err, &e) || e.Protocol != "mcp" {
		t.Fatalf("retried Start = %T(%v), want *PreboundSocketError for mcp", err, err)
	}
	if calls != 1 {
		t.Fatalf("the module started %d times, want once", calls)
	}
}

// TestSameListener: listeners are told apart without ==, by pointer for a
// pointer-shaped listener and by value otherwise, so a non-comparable value
// wrapper matches itself and not a wrapper around another socket.
func TestSameListener(t *testing.T) {
	a, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	wa := sliceListener{Listener: a, tags: []string{"x"}}
	wb := sliceListener{Listener: b, tags: []string{"x"}}
	for _, tc := range []struct {
		name string
		x, y net.Listener
		want bool
	}{
		{"same pointer", a, a, true},
		{"different pointers", a, b, false},
		{"same value wrapper", wa, wa, true},
		{"value wrappers on two sockets", wa, wb, false},
		{"wrapper and its socket", wa, a, false},
		{"nil", nil, a, false},
	} {
		if got := sameListener(tc.x, tc.y); got != tc.want {
			t.Errorf("%s: sameListener = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestStart_SecondStartWhileMCPServesRefusedAndStopReleasesEveryAddress: on
// an MCP-only server with the MCP port 0, a second Start while the first
// Start's MCP server serves returns *mcp.StartError and binds nothing: the
// first server stays the one MCPAddr reports, and Stop releases every
// address bound during the test. Without the refusal the second Start would
// bind a second port and replace the only handle to the first server, whose
// listener Stop would never close (#2640 review). After Stop, a Start runs
// MCP again.
func TestStart_SecondStartWhileMCPServesRefusedAndStopReleasesEveryAddress(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	cfg.MCP.Port = 0
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	first := srv.MCPAddr()
	bound := []string{first}

	err := srv.Start()
	if addr := srv.MCPAddr(); addr != first {
		bound = append(bound, addr)
	}
	var se *mcpapi.StartError
	refused := errors.As(err, &se) && errors.Is(err, errMCPServing)
	if refused && len(bound) != 1 {
		t.Errorf("the refused second Start changed MCPAddr from %s to %s", first, bound[1])
	}
	stopWithin(t, srv, 30*time.Second)
	requireAddrsFree(t, bound)
	if !refused {
		t.Fatalf("second Start while MCP serves = %T(%v), want *mcp.StartError", err, err)
	}

	if err := srv.Start(); err != nil {
		t.Fatalf("Start after Stop: %v", err)
	}
	again := srv.MCPAddr()
	stopWithin(t, srv, 30*time.Second)
	requireAddrsFree(t, []string{again})
}

// TestStart_ConcurrentStartsBindOneMCPServer: two Starts racing on one
// MCP-only server with the MCP port 0: one serves and the other returns
// *mcp.StartError, and Stop releases every address bound (#2640 review).
func TestStart_ConcurrentStartsBindOneMCPServer(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	cfg.MCP.Port = 0
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))

	errs := make(chan error, 2)
	addrs := make(chan string, 2)
	start := make(chan struct{})
	for i := 0; i < cap(errs); i++ {
		go func() {
			<-start
			err := startRecovering(srv)
			addrs <- srv.MCPAddr()
			errs <- err
		}()
	}
	close(start)
	seen := map[string]bool{}
	var bound []string
	succeeded := 0
	var refusals []error
	for i := 0; i < cap(errs); i++ {
		if addr := <-addrs; addr != "" && !seen[addr] {
			seen[addr] = true
			bound = append(bound, addr)
		}
		if err := <-errs; err == nil {
			succeeded++
		} else {
			refusals = append(refusals, err)
		}
	}
	stopWithin(t, srv, 30*time.Second)
	requireAddrsFree(t, bound)
	if succeeded != 1 || len(bound) != 1 {
		t.Fatalf("%d concurrent Starts succeeded binding %v (refusals %v), want one serving one address", succeeded, bound, refusals)
	}
	var se *mcpapi.StartError
	if !errors.As(refusals[0], &se) {
		t.Fatalf("the other Start = %T(%v), want *mcp.StartError", refusals[0], refusals[0])
	}
}

// TestStart_MCPOptionMiddlewareBuiltinMethodRuleNamesItsThrottle: a method
// rule on /qrdb.v1.QRDBService/RedeemInvitation in middleware a
// WithMCPServerOptions option gives the MCP listener is refused as a rule on
// a built-in, saying its service throttles it, not with the transport error
// whose remedy, a permission rule, does not exist for invitation redemption
// (plan 2357, #2640 review).
func TestStart_MCPOptionMiddlewareBuiltinMethodRuleNamesItsThrottle(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(pb.QRDBService_RedeemInvitation_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mcpMW := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))

	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithAuthMiddleware(authmw.New(allowAll{})),
		WithMCPServerOptions(mcpapi.WithAuthMiddleware(mcpMW)))
	err := srv.Start()
	if err == nil {
		srv.Stop()
	}
	var e *ratelimit.BuiltinMethodRuleError
	if !errors.As(err, &e) || e.Method != pb.QRDBService_RedeemInvitation_FullMethodName || !e.ServiceThrottled || e.Permission != "" {
		t.Fatalf("Start = %T(%+v), want *ratelimit.BuiltinMethodRuleError for %s saying its service throttles it", err, err, pb.QRDBService_RedeemInvitation_FullMethodName)
	}
}
