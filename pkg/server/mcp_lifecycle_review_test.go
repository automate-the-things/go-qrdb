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

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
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
