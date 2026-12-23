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
	"os"
	"strconv"
	"sync"
	"syscall"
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

// listeningSockets returns the inode of every socket on which this process
// listens at addr. The inode names one socket for its whole life, so it tells
// a listener from any later one bound to the same port; and no connection is
// made, so neither another process's listener nor a dial that connected to
// itself is mistaken for one of this process.
func listeningSockets(t *testing.T, addr string) map[uint64]bool {
	t.Helper()
	want, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		t.Fatalf("resolve %q: %v", addr, err)
	}
	fds, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Fatalf("list this process's open files: %v", err)
	}
	inodes := make(map[uint64]bool)
	for _, entry := range fds {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			t.Fatalf("open file %q: %v", entry.Name(), err)
		}
		// A descriptor that is no listening socket, or that was closed since
		// the directory was read, fails one of these calls.
		if on, err := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_ACCEPTCONN); err != nil || on == 0 {
			continue
		}
		sa, err := syscall.Getsockname(fd)
		if err != nil {
			continue
		}
		var ip net.IP
		var port int
		switch sa := sa.(type) {
		case *syscall.SockaddrInet4:
			ip, port = sa.Addr[:], sa.Port
		case *syscall.SockaddrInet6:
			ip, port = sa.Addr[:], sa.Port
		default:
			continue
		}
		if port != want.Port || !ip.Equal(want.IP) {
			continue
		}
		var st syscall.Stat_t
		if err := syscall.Fstat(fd, &st); err != nil {
			continue
		}
		inodes[st.Ino] = true
	}
	return inodes
}

// mcpListeners holds the listening sockets of the MCP servers one Server
// built, by address.
type mcpListeners struct {
	mu     sync.Mutex
	built  []*mcpapi.Server
	inodes map[string]map[uint64]bool
}

// option records every MCP server a Start builds, also one no Stop reaches.
func (l *mcpListeners) option() ServerOption {
	return WithMCPServerOptions(func(m *mcpapi.Server) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.built = append(l.built, m)
	})
}

// record notes the listening socket of every MCP server that was built since
// the last record and bound one. It runs while they serve, before Stop.
func (l *mcpListeners) record(t *testing.T) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inodes = make(map[string]map[uint64]bool)
	for _, m := range l.built {
		addr := m.Addr()
		if _, port, err := net.SplitHostPort(addr); err != nil {
			t.Fatalf("MCP server address %q: %v", addr, err)
		} else if port == "0" {
			continue // refused before it bound
		}
		inodes := listeningSockets(t, addr)
		if len(inodes) == 0 {
			t.Fatalf("no listening socket found for the MCP server serving on %s: the leak check proves nothing", addr)
		}
		l.inodes[addr] = inodes
	}
	l.built = nil
	if len(l.inodes) == 0 {
		t.Fatal("no MCP server bound a listener: the leak check proves nothing")
	}
}

// requireClosed fails the test while a recorded listening socket is open.
func (l *mcpListeners) requireClosed(t *testing.T) {
	t.Helper()
	for addr, inodes := range l.inodes {
		for inode := range listeningSockets(t, addr) {
			if inodes[inode] {
				t.Errorf("the MCP listener %s is still open after Stop: its MCP server leaked", addr)
			}
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

// TestListeningSockets_TellsListenersOnOnePortApart: a listener bound to the
// port another one just released is not taken for it, although a dial to that
// address succeeds (#2939).
func TestListeningSockets_TellsListenersOnOnePortApart(t *testing.T) {
	for range 20 {
		first, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		addr := first.Addr().String()
		before := listeningSockets(t, addr)
		_ = first.Close()
		if len(before) != 1 {
			t.Fatalf("%d listening sockets at %s, want one", len(before), addr)
		}
		if open := listeningSockets(t, addr); len(open) != 0 {
			t.Fatalf("%d listening sockets at %s after Close, want none", len(open), addr)
		}
		second, err := net.Listen("tcp", addr)
		if err != nil {
			continue // another process took the port: try the next one
		}
		defer func() { _ = second.Close() }()
		requireDialable(t, "the second listener", addr)
		after := listeningSockets(t, addr)
		if len(after) != 1 {
			t.Fatalf("%d listening sockets at %s after the rebind, want one", len(after), addr)
		}
		for inode := range after {
			if before[inode] {
				t.Fatalf("the listener that reused %s was taken for the closed one", addr)
			}
		}
		return
	}
	t.Fatal("no released port could be bound again")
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
			var listeners mcpListeners
			opts := []ServerOption{WithCeremonyCA(testServerCA), listeners.option()}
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
			listeners.record(t)
			stopWithin(t, srv, 30*time.Second)
			if tc.prebound {
				requireAccepts(t, mcpLn)
				return
			}
			listeners.requireClosed(t)
		})
	}
	t.Run("concurrent", func(t *testing.T) {
		cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
		cfg.MCP.Port = 0
		var listeners mcpListeners
		srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA), listeners.option())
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
			listeners.record(t)
			stopWithin(t, srv, 30*time.Second)
			if started != 1 {
				t.Errorf("round %d: %d of two racing Starts bound an MCP server, want exactly one", round, started)
			}
			listeners.requireClosed(t)
		}
	})
}
