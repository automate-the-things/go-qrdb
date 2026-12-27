// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package mcp

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	mcpserver "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sotest"
)

// TestSOPINConformance: an SO rekeys and deletes recovery keys through the
// SDK MCP transport against the real MCP server with the SO gate on. The PIN
// travels in the X-QRDB-SO-PIN header of the /mcp request.
func TestSOPINConformance(t *testing.T) {
	sotest.Run(t, func(t *testing.T, f *sotest.Fixture) sotest.Client {
		t.Helper()
		srv := mcpserver.NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
			mcpserver.WithTLS(tlstest.Rebuild(t, f.ServerTLS)), mcpserver.WithAuthMiddleware(f.MW),
			mcpserver.WithBarrierService(f.Barrier), mcpserver.WithPINBackend(f.PINs), mcpserver.WithCeremonyService(f.Ceremony), mcpserver.WithCeremonyCA(f.CA), mcpserver.WithSOGate(f.Gate))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		tr, err := New(transport.WithAddress("https://"+srv.Addr()+"/mcp"), transport.WithTLSConfig(f.ClientTLS), transport.WithTimeout(sotest.RequestTimeout))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := tr.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		t.Cleanup(func() { _ = tr.Close() })
		return tr
	})
}
