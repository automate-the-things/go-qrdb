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
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestStart_StartStopStartServesWithMCPListener: an MCP-only server handed
// its socket through WithMCPListener starts, stops and starts again on the
// same Server. Stop ends only the first Start's lifetime wrapper, so the
// second Start serves on the same, still open socket -- it is neither
// refused as a closed listener nor closed by that refusal -- and Stop then
// leaves the socket open for its owner (#2640 review).
func TestStart_StartStopStartServesWithMCPListener(t *testing.T) {
	mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = mcpLn.Close() })
	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithMCPListener(mcpLn))

	for round := 1; round <= 2; round++ {
		if err := srv.Start(); err != nil {
			t.Fatalf("Start %d on the WithMCPListener socket: %v", round, err)
		}
		addr := srv.MCPAddr()
		if addr != mcpLn.Addr().String() {
			stopWithin(t, srv, 30*time.Second)
			t.Fatalf("Start %d: MCPAddr = %q, want the supplied socket %q", round, addr, mcpLn.Addr())
		}
		conn, err := mcpHandshake(t, addr, 10*time.Second)
		if err != nil {
			stopWithin(t, srv, 30*time.Second)
			t.Fatalf("Start %d: handshake on the supplied socket: %v", round, err)
		}
		_ = conn.Close()
		stopWithin(t, srv, 30*time.Second)
	}
	requireAccepts(t, mcpLn)
}

// TestStart_RetryRefusesEveryClosedMCPOptionListener: an MCP-only server
// whose WithMCPServerOptions option hands each Start its own listener --
// A, then B, then A again -- with a weak WithTLS config on the first two.
// Each of those Starts fails and closes the listener it was handed. The
// third Start, on A again and without the weak config, refuses with
// *PreboundSocketError: closing B did not make the server forget that A is
// closed, so it does not report success on a dead socket (#2640 review).
func TestStart_RetryRefusesEveryClosedMCPOptionListener(t *testing.T) {
	var lns [2]net.Listener
	for i := range lns {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		lns[i] = ln
	}
	builds := 0
	choose := mcpapi.ServerOption(func(m *mcpapi.Server) {
		builds++
		switch builds {
		case 1:
			mcpapi.WithListener(lns[0])(m)
			mcpapi.WithTLS(&tls.Config{MinVersion: tls.VersionTLS12})(m)
		case 2:
			mcpapi.WithListener(lns[1])(m)
			mcpapi.WithTLS(&tls.Config{MinVersion: tls.VersionTLS12})(m)
		default:
			mcpapi.WithListener(lns[0])(m)
		}
	})
	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithMCPServerOptions(choose))

	for attempt := 1; attempt <= 2; attempt++ {
		var weak *mcpapi.WeakTLSVersionError
		if err := srv.Start(); !errors.As(err, &weak) {
			stopWithin(t, srv, 30*time.Second)
			t.Fatalf("Start %d = %T(%v), want *mcp.WeakTLSVersionError", attempt, err, err)
		}
	}
	err := srv.Start()
	if err == nil {
		addr := srv.MCPAddr()
		stopWithin(t, srv, 30*time.Second)
		t.Fatalf("third Start on listener A, closed by the first = nil (MCPAddr %q), want *PreboundSocketError", addr)
	}
	var e *PreboundSocketError
	if !errors.As(err, &e) || e.Protocol != "mcp" {
		t.Fatalf("third Start = %T(%v), want *PreboundSocketError for mcp", err, err)
	}
	if builds != 3 {
		t.Fatalf("the MCP option was applied %d times, want three", builds)
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr after the refused third Start = %q, want \"\"", addr)
	}
}

// TestStart_RefusedSecondStartKeepsServedMCPOptionListener: an MCP-only
// server whose WithMCPServerOptions option hands every Start the same
// listener, and on the second Start middleware with a method rule. The first
// Start serves on that listener. The second Start, which the method rule
// would refuse -- closing the listener it was handed -- is refused first as
// a Start while an MCP server serves, and the listener stays open: the first
// Start's MCP server keeps serving on it, at the address MCPAddr still
// reports (#2640 review).
func TestStart_RefusedSecondStartKeepsServedMCPOptionListener(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(healthpb.Health_Check_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	ruled := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))
	plain := authmw.New(allowAll{})

	mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = mcpLn.Close() })
	builds := 0
	middleware := mcpapi.ServerOption(func(m *mcpapi.Server) {
		builds++
		mw := plain
		if builds == 2 {
			mw = ruled
		}
		mcpapi.WithAuthMiddleware(mw)(m)
	})
	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithAuthMiddleware(authmw.New(allowAll{})),
		WithModule(healthModule{}),
		WithMCPServerOptions(mcpapi.WithListener(mcpLn), middleware))
	if err := srv.Start(); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	t.Cleanup(func() { stopWithin(t, srv, 30*time.Second) })
	addr := srv.MCPAddr()

	err = srv.Start()
	var se *mcpapi.StartError
	if !errors.As(err, &se) || !errors.Is(err, errMCPServing) {
		t.Fatalf("second Start while MCP serves on the option listener = %T(%v), want *mcp.StartError: an MCP server is serving", err, err)
	}
	if builds != 2 {
		t.Fatalf("the MCP option was applied %d times, want twice: the second Start never built its MCP server", builds)
	}
	if got := srv.MCPAddr(); got != addr {
		t.Fatalf("MCPAddr after the refused second Start = %q, want the first Start's %q", got, addr)
	}
	conn, err := mcpHandshake(t, addr, 10*time.Second)
	if err != nil {
		t.Fatalf("the first Start's MCP server after the refused second Start: handshake: %v (the refusal closed its listener)", err)
	}
	_ = conn.Close()
}

// requireRefused fails the test while anything still accepts on addr.
func requireRefused(t *testing.T, what, addr string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("%s %s still accepts after Stop: its MCP server leaked", what, addr)
	}
}

// TestStart_SecondStartRefusedWhileMCPServes: a second Start on an MCP-only
// server whose first Start serves MCP -- on port 0, where a second bind would
// succeed, or on a WithMCPListener socket -- one after the other or racing,
// fails at the MCP step with *mcp.StartError before it binds, as a second
// Start on a fixed MCP port does. The first Start's MCP server keeps serving
// and its socket stays open, and Stop then closes the one listener that was
// bound: no second MCP server is left that Stop never reaches (#2640 review).
func TestStart_SecondStartRefusedWhileMCPServes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prebound bool
	}{{"port 0", false}, {"WithMCPListener", true}} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
			cfg.MCP.Port = 0
			opts := []ServerOption{WithCeremonyCA(testServerCA)}
			var mcpLn net.Listener
			if tc.prebound {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatalf("listen: %v", err)
				}
				t.Cleanup(func() { _ = ln.Close() })
				mcpLn = ln
				opts = append(opts, WithMCPListener(ln))
			}
			srv := New(cfg, newMockKVService(), &mockAdminService{}, opts...)
			if err := srv.Start(); err != nil {
				t.Fatalf("first Start: %v", err)
			}
			addr := srv.MCPAddr()

			err := srv.Start()
			var se *mcpapi.StartError
			if !errors.As(err, &se) || !errors.Is(err, errMCPServing) {
				second := srv.MCPAddr()
				stopWithin(t, srv, 30*time.Second)
				t.Fatalf("second Start while MCP serves = %T(%v) (MCPAddr %q), want *mcp.StartError: an MCP server is serving", err, err, second)
			}
			if got := srv.MCPAddr(); got != addr {
				stopWithin(t, srv, 30*time.Second)
				t.Fatalf("MCPAddr after the refused second Start = %q, want the first Start's %q", got, addr)
			}
			conn, err := mcpHandshake(t, addr, 10*time.Second)
			if err != nil {
				stopWithin(t, srv, 30*time.Second)
				t.Fatalf("the first Start's MCP server after the refused second Start: handshake: %v", err)
			}
			_ = conn.Close()
			stopWithin(t, srv, 30*time.Second)
			if tc.prebound {
				requireAccepts(t, mcpLn)
				return
			}
			requireRefused(t, "the first Start's MCP listener", addr)
		})
	}
	t.Run("concurrent", func(t *testing.T) {
		cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
		cfg.MCP.Port = 0
		srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
		for round := 0; round < 10; round++ {
			errs := make(chan error, 2)
			start := make(chan struct{})
			for i := 0; i < cap(errs); i++ {
				go func() {
					<-start
					errs <- startRecovering(srv)
				}()
			}
			close(start)
			started := 0
			for i := 0; i < cap(errs); i++ {
				err := <-errs
				if err == nil {
					started++
					continue
				}
				var se *mcpapi.StartError
				if !errors.As(err, &se) || !errors.Is(err, errMCPServing) {
					stopWithin(t, srv, 30*time.Second)
					t.Fatalf("round %d: concurrent Start = %T(%v), want nil or *mcp.StartError: an MCP server is serving", round, err, err)
				}
			}
			addr := srv.MCPAddr()
			stopWithin(t, srv, 30*time.Second)
			if started != 1 {
				t.Fatalf("round %d: %d of two racing Starts bound an MCP server, want exactly one", round, started)
			}
			requireRefused(t, "the started MCP listener", addr)
		}
	})
}
