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
	"net"
	"strconv"
	"testing"
	"time"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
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
	if err := srv.buildMCP(); err != nil {
		t.Fatalf("buildMCP: %v", err)
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr before the MCP listener bound = %q, want \"\"", addr)
	}
	if err := srv.startMCP(); err != nil {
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

// TestStart_SecondStartKeepsServingMCP: a second Start on a running server
// whose MCP listener was handed over (WithMCPListener), with REST on the port
// the first Start holds, returns before it builds or opens anything: MCPAddr
// is unchanged, and the handed-over MCP listener still accepts -- the
// failed-start cleanup, which closes every pre-bound socket, never ran
// (#2632).
func TestStart_SecondStartKeepsServingMCP(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = mcpLn.Close() })

	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithMCPListener(mcpLn))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { stopWithin(t, srv, 30*time.Second) })
	addr := srv.MCPAddr()

	if err := srv.Start(); err != nil {
		t.Fatalf("second Start on a server whose MCP server serves = %v, want nil", err)
	}
	if addrAfter := srv.MCPAddr(); addrAfter != addr {
		t.Fatalf("MCPAddr after the second Start = %q, want %q", addrAfter, addr)
	}
	conn, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		t.Fatalf("dial the handed-over MCP listener after the second Start: %v", err)
	}
	_ = conn.Close()
}

// TestStart_TwiceThenStopReturns: two Starts on an MCP-only server on a
// fixed port, then Stop, which returns: the second Start launched no
// background work (modules, schedulers) beyond Stop's reach, and Stop
// releases the MCP port (#2632).
func TestStart_TwiceThenStopReturns(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	free := takePort(t, cfg.Server.Host, 0)
	cfg.MCP.Port = free.Addr().(*net.TCPAddr).Port
	_ = free.Close()

	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := srv.Start(); err != nil {
		srv.Stop()
		t.Fatalf("second Start = %v, want nil", err)
	}
	stopWithin(t, srv, 30*time.Second)

	addr := net.JoinHostPort(cfg.Server.Host, strconv.Itoa(cfg.MCP.Port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("Stop left the MCP listener on %s open: %v", addr, err)
	}
	_ = ln.Close()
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
