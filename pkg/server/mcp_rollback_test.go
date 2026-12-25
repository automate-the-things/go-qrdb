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
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
)

// takePort holds host:port on TCP for the rest of the test, so the
// listener configured on it fails to bind.
func takePort(t *testing.T, host string, port int) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		t.Fatalf("listen %s:%d: %v", host, port, err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

// requireAccepts fails the test unless ln is still open and accepts a
// connection.
func requireAccepts(t *testing.T, ln net.Listener) {
	t.Helper()
	if err := ln.(*net.TCPListener).SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	dialed := make(chan error, 1)
	go func() {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err == nil {
			_ = conn.Close()
		}
		dialed <- err
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatalf("Accept = %v, want a connection: the listener was closed", err)
	}
	_ = conn.Close()
	if err := <-dialed; err != nil {
		t.Fatalf("dial: %v", err)
	}
}

// TestStart_RollbackBeforeMCPAdvertisesNoMCPAddress: a Start that fails at
// REST, after the MCP server was built and before it started, advertises no
// MCP address, and leaves the listener the embedder handed the MCP server
// with the embedder, still accepting: the server never took it (#2632).
func TestStart_RollbackBeforeMCPAdvertisesNoMCPAddress(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	takePort(t, cfg.Server.Host, cfg.Server.AdminPort)
	mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = mcpLn.Close() })

	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithMCPServerOptions(mcpapi.WithListener(mcpLn)))
	if err := srv.Start(); err == nil {
		srv.Stop()
		t.Fatal("Start succeeded with the REST port taken")
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr after a rollback before MCP started = %q, want \"\"", addr)
	}
	requireAccepts(t, mcpLn)
}

// TestStart_MCPStartFailureAdvertisesNoMCPAddress: a Start that fails at the
// MCP step itself advertises no MCP address (#2632).
func TestStart_MCPStartFailureAdvertisesNoMCPAddress(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{grpc: true, mcp: true}, "")
	taken := takePort(t, cfg.Server.Host, 0)
	cfg.MCP.Port = taken.Addr().(*net.TCPAddr).Port

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
	if err := srv.Start(); err == nil {
		srv.Stop()
		t.Fatal("Start succeeded with the MCP port taken")
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr after the MCP step failed = %q, want \"\"", addr)
	}
}

// TestMCPAddr_EmptyUntilListenerBound: the MCP server the node built is not
// advertised before its listener binds -- MCPAddr is empty between buildMCP
// and startMCP, not the configured address -- and once startMCP bound it,
// MCPAddr is the bound address, which accepts a connection (#2632).
func TestMCPAddr_EmptyUntilListenerBound(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	cfg.MCP.Port = 0

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
	built, err := srv.buildMCP()
	if err != nil {
		t.Fatalf("buildMCP: %v", err)
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr before the MCP listener bound = %q, want \"\"", addr)
	}
	if err := srv.startMCP(built); err != nil {
		t.Fatalf("startMCP: %v", err)
	}
	t.Cleanup(srv.stopMCP)
	addr := srv.MCPAddr()
	_, port, err := net.SplitHostPort(addr)
	if err != nil || port == "0" {
		t.Fatalf("MCPAddr after the MCP listener bound = %q, want the bound address", addr)
	}
	conn, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		t.Fatalf("dial MCPAddr %q: %v", addr, err)
	}
	_ = conn.Close()
}

// stopWithin fails the test unless srv.Stop returns within d.
func stopWithin(t *testing.T, srv *Server, d time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		srv.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("Stop did not return within %v", d)
	}
}

// startHookModule is a module whose Start hook is start.
type startHookModule struct {
	apimodule.BaseModule
	start func() error
}

func (m *startHookModule) Name() string { return "start-hook" }

func (m *startHookModule) Start(context.Context) error { return m.start() }

// TestStart_LateRollbackAdvertisesNoMCPAddress: a Start whose module Start
// fails after the MCP listener bound rolls MCP back, and MCPAddr then
// reports no address: the stopped server is no longer published (#2632).
func TestStart_LateRollbackAdvertisesNoMCPAddress(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	cfg.MCP.Port = 0
	errModule := errors.New("module start failed")
	var srv *Server
	var addrDuringModuleStart string
	mod := &startHookModule{start: func() error {
		addrDuringModuleStart = srv.MCPAddr()
		return errModule
	}}
	srv = New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA), WithModule(mod))

	err := srv.Start()
	if !errors.Is(err, errModule) {
		srv.Stop()
		t.Fatalf("Start = %v, want the module's start error", err)
	}
	if addrDuringModuleStart == "" {
		t.Fatal("MCPAddr was empty while the module started: the MCP listener had not bound, so the rollback under test never ran")
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr after a rollback past the MCP step = %q, want \"\"", addr)
	}
}

// requirePortsFree fails the test unless host:port binds again on TCP (REST)
// and on UDP (its HTTP/3 sibling): nothing still serves on either.
func requirePortsFree(t *testing.T, host string, port int) {
	t.Helper()
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("REST TCP port %s still held after Stop: %v", addr, err)
	}
	_ = ln.Close()
	pc, err := net.ListenPacket("udp", addr)
	if err != nil {
		t.Fatalf("REST HTTP/3 UDP port %s still held after Stop: %v", addr, err)
	}
	_ = pc.Close()
}

// TestStart_SecondStartIsTheSameWithOrWithoutMCP: a second Start on a
// running server without method rules, with REST on the port the first Start
// holds, fails with the REST bind error whether MCP is enabled or not, as it
// does on a server that predates method rules: enabling MCP neither turns it
// into a no-op nor into an MCP-specific error before REST binds (#2640
// review). The failed second Start leaves the first Start's REST server in
// place, so Stop stops it and its TCP and HTTP/3 ports bind again, and
// leaves the first Start's MCP server published and accepting (#2640
// review).
func TestStart_SecondStartIsTheSameWithOrWithoutMCP(t *testing.T) {
	for _, mcp := range []bool{false, true} {
		t.Run("mcp="+strconv.FormatBool(mcp), func(t *testing.T) {
			cfg := testConfigFull(t, protocolFlags{rest: true, mcp: mcp}, "")
			srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
			if err := srv.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			stopped := false
			t.Cleanup(func() {
				if !stopped {
					stopWithin(t, srv, 30*time.Second)
				}
			})
			addr := srv.MCPAddr()
			restAddr := srv.RESTAddr()

			err := srv.Start()
			if err == nil {
				t.Fatal("second Start with REST on the port the first Start holds = nil, want the bind error")
			}
			var restErr *rest.StartError
			if !errors.As(err, &restErr) {
				t.Fatalf("second Start = %T(%v), want the REST bind failure *rest.StartError", err, err)
			}
			if got := srv.MCPAddr(); got != addr {
				t.Fatalf("MCPAddr after the failed second Start = %q, want %q", got, addr)
			}
			if mcp {
				conn, err := net.DialTimeout("tcp", addr, 10*time.Second)
				if err != nil {
					t.Fatalf("dial the first Start's MCP server after the second Start: %v", err)
				}
				_ = conn.Close()
			}
			if got := srv.RESTAddr(); got != restAddr {
				t.Fatalf("RESTAddr after the failed second Start = %q, want the first Start's %q", got, restAddr)
			}

			stopped = true
			stopWithin(t, srv, 30*time.Second)
			requirePortsFree(t, cfg.Server.Host, cfg.Server.AdminPort)
		})
	}
}

// TestStart_RetryAfterRollbackRefusesClosedMCPListener: on an MCP-only server
// given a pre-bound listener, either as the top-level WithMCPListener socket
// or through WithMCPServerOptions(mcpapi.WithListener(ln)), a Start whose
// module fails closes that listener in its cleanup or rollback. A retried
// Start -- whose module would now start -- refuses with *PreboundSocketError
// rather than report success on the closed socket: the MCP server accepts in
// the background, so nothing else would surface the closed socket, and
// MCPAddr would advertise an address nothing listens on (#2640 review).
func TestStart_RetryAfterRollbackRefusesClosedMCPListener(t *testing.T) {
	for _, tc := range []struct {
		name string
		opt  func(net.Listener) ServerOption
	}{
		{"WithMCPListener", WithMCPListener},
		{"WithMCPServerOptions", func(ln net.Listener) ServerOption {
			return WithMCPServerOptions(mcpapi.WithListener(ln))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
			mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			t.Cleanup(func() { _ = mcpLn.Close() })
			errModule := errors.New("module start failed")
			calls := 0
			mod := &startHookModule{start: func() error {
				calls++
				if calls == 1 {
					return errModule
				}
				return nil
			}}
			srv := New(cfg, newMockKVService(), &mockAdminService{},
				WithCeremonyCA(testServerCA), tc.opt(mcpLn), WithModule(mod))

			if err := srv.Start(); !errors.Is(err, errModule) {
				srv.Stop()
				t.Fatalf("first Start = %v, want the module's start error", err)
			}
			err = srv.Start()
			if err == nil {
				addr := srv.MCPAddr()
				stopWithin(t, srv, 30*time.Second)
				t.Fatalf("retried Start on the MCP listener the first Start closed = nil (MCPAddr %q), want *PreboundSocketError", addr)
			}
			var e *PreboundSocketError
			if !errors.As(err, &e) || e.Protocol != "mcp" {
				t.Fatalf("retried Start = %T(%v), want *PreboundSocketError for mcp", err, err)
			}
			if calls != 1 {
				t.Fatalf("the module started %d times, want once: the retry was not refused before it served", calls)
			}
			if addr := srv.MCPAddr(); addr != "" {
				t.Fatalf("MCPAddr after the refused retry = %q, want \"\"", addr)
			}
		})
	}
}

// TestStart_ConcurrentStartsKeepTheirOwnMCPServer: two Starts racing on one
// MCP-only server each start the MCP server they built themselves: neither
// clears or reuses the other's (go test -race reports a shared one), so
// neither calls Start on a nil server. The MCP port is taken, so each fails
// with *mcp.StartError at the MCP step with the bind error, and nothing is
// left serving (#2640 review).
func TestStart_ConcurrentStartsKeepTheirOwnMCPServer(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	taken := takePort(t, cfg.Server.Host, 0)
	cfg.MCP.Port = taken.Addr().(*net.TCPAddr).Port
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))

	for round := 0; round < 20; round++ {
		errs := make(chan error, 2)
		start := make(chan struct{})
		for i := 0; i < cap(errs); i++ {
			go func() {
				defer func() {
					if r := recover(); r != nil {
						errs <- fmt.Errorf("Start panicked: %v", r)
					}
				}()
				<-start
				errs <- srv.Start()
			}()
		}
		close(start)
		for i := 0; i < cap(errs); i++ {
			err := <-errs
			var se *mcpapi.StartError
			if !errors.As(err, &se) {
				t.Fatalf("round %d: concurrent Start = %T(%v), want *mcp.StartError for the taken MCP port", round, err, err)
			}
		}
		if addr := srv.MCPAddr(); addr != "" {
			t.Fatalf("round %d: MCPAddr after two failed Starts = %q, want \"\"", round, addr)
		}
	}
}

// TestMCPAddr_ConcurrentWithStop: MCPAddr read from other goroutines while
// Stop clears the MCP server neither races (go test -race) nor dereferences
// a cleared pointer, and reports no address once Stop returned (#2640
// review).
func TestMCPAddr_ConcurrentWithStop(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	cfg.MCP.Port = 0
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if srv.MCPAddr() == "" {
		stopWithin(t, srv, 30*time.Second)
		t.Fatal("MCPAddr is empty on a started MCP server")
	}

	done := make(chan struct{})
	readers := make(chan struct{}, 4)
	for i := 0; i < cap(readers); i++ {
		go func() {
			defer func() { readers <- struct{}{} }()
			for {
				select {
				case <-done:
					return
				default:
					_ = srv.MCPAddr()
				}
			}
		}()
	}
	stopWithin(t, srv, 30*time.Second)
	close(done)
	for i := 0; i < cap(readers); i++ {
		<-readers
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr after Stop = %q, want \"\"", addr)
	}
}
