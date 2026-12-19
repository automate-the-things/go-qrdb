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
	"testing"
	"time"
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
