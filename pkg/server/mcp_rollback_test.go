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
