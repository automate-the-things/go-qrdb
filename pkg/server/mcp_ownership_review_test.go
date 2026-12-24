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
	"net"
	"runtime"
	"testing"
	"time"
	"weak"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// requireDialable fails the test unless addr still accepts TCP connections:
// a closed listening socket refuses the dial.
func requireDialable(t *testing.T, what, addr string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("%s %s: dial = %v, want a connection: the refused Start closed it", what, addr, err)
	}
	_ = conn.Close()
}

// TestStart_RefusedSecondStartKeepsRunningRESTListenerAndLimiter: a running
// server with a pre-bound REST listener and an MCP listener bound by address
// refuses a second Start whose MCP option now supplies a ruled middleware,
// and that refusal leaves the first Start's REST socket and client limiter
// in place (#2640 review).
func TestStart_RefusedSecondStartKeepsRunningRESTListenerAndLimiter(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(healthpb.Health_Check_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	ruled := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))
	plain := authmw.New(allowAll{})

	restLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = restLn.Close() })
	builds := 0
	middleware := mcpapi.ServerOption(func(m *mcpapi.Server) {
		builds++
		mw := plain
		if builds == 2 {
			mw = ruled
		}
		mcpapi.WithAuthMiddleware(mw)(m)
	})
	cfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	cfg.Transport.ClientRateLimit.RatePerSecond = 1000
	cfg.Transport.ClientRateLimit.Burst = 1000
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithAuthMiddleware(authmw.New(allowAll{})),
		WithModule(healthModule{}),
		WithRESTListener(restLn),
		WithMCPServerOptions(mcpapi.WithServiceModules(nil), middleware))
	if err := srv.Start(); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	t.Cleanup(func() { stopWithin(t, srv, 30*time.Second) })
	firstLimiter := srv.clientLimit
	if firstLimiter == nil {
		t.Fatal("the first Start opened no client limiter")
	}

	if err := srv.Start(); err == nil {
		t.Fatal("second Start while the first serves = nil, want a refusal")
	}
	if builds > 2 {
		t.Fatalf("the MCP option was applied %d times, want at most twice", builds)
	}
	requireDialable(t, "the first Start's REST socket", restLn.Addr().String())
	if srv.clientLimit != firstLimiter {
		t.Fatal("the refused second Start released the first Start's client limiter")
	}
}

// TestStart_FailedSecondStartReleasesOnlyWhatItAcquired: a second Start on a
// running server that fails for a reason of its own, before any listener
// (here its config no longer enables REST, so the pre-bound REST socket is
// refused), never closes the pre-bound REST socket or the client limiter
// the first Start serves with: they are the first Start's, not the failed
// attempt's (#2640 review).
func TestStart_FailedSecondStartReleasesOnlyWhatItAcquired(t *testing.T) {
	restLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = restLn.Close() })
	cfg := testConfigFull(t, protocolFlags{rest: true}, "")
	cfg.Transport.ClientRateLimit.RatePerSecond = 1000
	cfg.Transport.ClientRateLimit.Burst = 1000
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithRESTListener(restLn))
	if err := srv.Start(); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	t.Cleanup(func() { stopWithin(t, srv, 30*time.Second) })
	firstLimiter := srv.clientLimit
	if firstLimiter == nil {
		t.Fatal("the first Start opened no client limiter")
	}
	srv.config.Protocols.REST = false
	if err := srv.Start(); err == nil {
		t.Fatal("second Start with a pre-bound REST socket and REST disabled = nil, want a refusal")
	}
	srv.config.Protocols.REST = true
	requireDialable(t, "the first Start's REST socket", restLn.Addr().String())
	if srv.clientLimit != firstLimiter {
		t.Fatal("the failed second Start released the first Start's client limiter")
	}
}

// TestStartMCP_RefusesOptionListenerClosedSinceBuild: two Starts build MCP
// servers on one option listener, both passing the closed-listener check;
// the second then closes and records it, as its failed MCP Start does.
// Starting the first then is refused under mcpMu, before srv.Start would
// report success on the closed socket, and no MCP address is advertised
// (#2640 review).
func TestStartMCP_RefusesOptionListenerClosedSinceBuild(t *testing.T) {
	mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = mcpLn.Close() })
	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithMCPServerOptions(mcpapi.WithListener(mcpLn)))
	first, err := srv.buildMCP()
	if err != nil {
		t.Fatalf("first buildMCP: %v", err)
	}
	second, err := srv.buildMCP()
	if err != nil {
		t.Fatalf("second buildMCP: %v", err)
	}
	_ = mcpLn.Close()
	srv.noteClosedMCPListener(second)

	err = srv.startMCP(first)
	if err == nil {
		addr := srv.MCPAddr()
		srv.stopMCP()
		t.Fatalf("startMCP on the listener a concurrent Start closed = nil (MCPAddr %q), want *PreboundSocketError", addr)
	}
	var e *PreboundSocketError
	if !errors.As(err, &e) || e.Protocol != "mcp" {
		t.Fatalf("startMCP = %T(%v), want *PreboundSocketError for mcp", err, err)
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr after the refused startMCP = %q, want \"\"", addr)
	}
}

// stateListener is a value-type listener that delegates through a private
// state pointer whose type is not a net.Listener: its socket cannot be
// established by looking through it.
type stateListener struct{ st *listenerState }

type listenerState struct{ ln net.Listener }

func (l stateListener) Accept() (net.Conn, error) { return l.st.ln.Accept() }
func (l stateListener) Close() error              { return l.st.ln.Close() }
func (l stateListener) Addr() net.Addr            { return l.st.ln.Addr() }

// TestStart_FreshOpaqueMCPOptionListenerServesAfterStop: an option that hands
// every Start a fresh stateListener (one whose socket cannot be established)
// starts, stops and starts again: the second Start is not refused because a
// stopped MCP server closed another listener of the same type (#2640
// review).
func TestStart_FreshOpaqueMCPOptionListenerServesAfterStop(t *testing.T) {
	var listenErr error
	fresh := mcpapi.ServerOption(func(m *mcpapi.Server) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			listenErr = err
			return
		}
		mcpapi.WithListener(stateListener{st: &listenerState{ln: ln}})(m)
	})
	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithMCPServerOptions(fresh))
	if err := srv.Start(); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	stopWithin(t, srv, 30*time.Second)
	err := srv.Start()
	if listenErr != nil {
		t.Fatalf("listen: %v", listenErr)
	}
	if err != nil {
		t.Fatalf("Start with a fresh, open listener after Stop = %T(%v), want nil", err, err)
	}
	t.Cleanup(func() { stopWithin(t, srv, 30*time.Second) })
	conn, err := mcpHandshake(t, srv.MCPAddr(), 10*time.Second)
	if err != nil {
		t.Fatalf("handshake on the second Start's fresh listener: %v", err)
	}
	_ = conn.Close()
}

// TestStart_RefusedSecondStartKeepsServedOpaqueMCPOptionListener: while an
// MCP server serves on an option listener whose socket cannot be
// established, a second Start whose option now supplies a ruled middleware
// is refused as one while an MCP server serves, before the method-rule
// refusal would close that listener (#2640 review).
func TestStart_RefusedSecondStartKeepsServedOpaqueMCPOptionListener(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(healthpb.Health_Check_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	ruled := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))
	plain := authmw.New(allowAll{})

	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = inner.Close() })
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
		WithMCPServerOptions(mcpapi.WithListener(stateListener{st: &listenerState{ln: inner}}), mcpapi.WithServiceModules(nil), middleware))
	if err := srv.Start(); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	t.Cleanup(func() { stopWithin(t, srv, 30*time.Second) })
	addr := srv.MCPAddr()

	if err := srv.Start(); !errors.Is(err, errMCPServing) {
		t.Fatalf("second Start while MCP serves on the opaque option listener = %T(%v), want errMCPServing", err, err)
	}
	conn, err := mcpHandshake(t, addr, 10*time.Second)
	if err != nil {
		t.Fatalf("the first Start's MCP server after the refused second Start: handshake: %v (the refusal closed its listener)", err)
	}
	_ = conn.Close()
}

// TestMayShareListener: two listeners may share a socket unless both
// sockets are established and differ.
func TestMayShareListener(t *testing.T) {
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
	opaque := stateListener{st: &listenerState{ln: a}}
	for _, tc := range []struct {
		name string
		x, y net.Listener
		want bool
	}{
		{"same socket", a, a, true},
		{"two sockets", a, b, false},
		{"opaque and a socket", opaque, b, true},
		{"nil", nil, a, false},
	} {
		if got := mayShareListener(tc.x, tc.y); got != tc.want {
			t.Errorf("%s: mayShareListener = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// collectGarbage runs the collector until weak pointers to unreachable
// objects are cleared.
func collectGarbage() {
	for range 3 {
		runtime.GC()
	}
}

// TestClosedMCPListenerRecord_KeepsNoListenerReachable: recording a closed
// listener keeps no strong reference to it, and a listener the collector
// reclaimed is dropped from the record (#2640 review).
func TestClosedMCPListenerRecord_KeepsNoListenerReachable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	id, ok := listenerIdentity(ln)
	if !ok {
		t.Fatal("listenerIdentity of a *net.TCPListener: not established")
	}
	wp := weak.Make(ln.(*net.TCPListener))
	srv := &Server{}
	srv.mcpClosedListeners = append(srv.mcpClosedListeners, id)
	_ = ln.Close()
	ln = nil
	_ = ln
	collectGarbage()
	if wp.Value() != nil {
		t.Fatal("the closed listener is still reachable: the record keeps a strong reference to it")
	}
	srv.mcpClosedMu.Lock()
	found := srv.mcpListenerClosedLocked(listenerID{})
	n := len(srv.mcpClosedListeners)
	srv.mcpClosedMu.Unlock()
	if found || n != 0 {
		t.Fatalf("record after the listener was reclaimed: found %v, %d entries, want none", found, n)
	}
}

// TestStart_FreshMCPOptionListenersDoNotAccumulate: an option that hands
// every Start a fresh TCP listener leaves, after repeated start/stop cycles,
// no record of the listeners the collector reclaimed (#2640 review).
func TestStart_FreshMCPOptionListenersDoNotAccumulate(t *testing.T) {
	var listenErr error
	fresh := mcpapi.ServerOption(func(m *mcpapi.Server) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			listenErr = err
			return
		}
		mcpapi.WithListener(ln)(m)
	})
	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithMCPServerOptions(fresh))
	const cycles = 4
	for i := range cycles {
		if err := srv.Start(); err != nil {
			t.Fatalf("Start %d: %v (listen: %v)", i+1, err, listenErr)
		}
		stopWithin(t, srv, 30*time.Second)
	}
	srv.mcpClosedMu.Lock()
	recorded := len(srv.mcpClosedListeners)
	srv.mcpClosedMu.Unlock()
	if recorded == 0 {
		t.Fatal("no closed MCP option listener was recorded: the test proves nothing")
	}
	collectGarbage()
	srv.mcpClosedMu.Lock()
	srv.mcpListenerClosedLocked(listenerID{})
	left := len(srv.mcpClosedListeners)
	srv.mcpClosedMu.Unlock()
	if left != 0 {
		t.Fatalf("%d closed MCP option listeners still recorded after %d cycles and a collection, want 0: the record keeps them", left, cycles)
	}
}
