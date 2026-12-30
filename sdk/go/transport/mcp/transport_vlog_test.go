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

//go:build qrdb_vlog

package mcp

import (
	"context"
	"testing"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/vlogtest"
)

// connectVlogInProcess is an SDK MCP client of the REAL pkg/api/mcp server
// over an in-memory log service.
func connectVlogInProcess(t *testing.T) *Transport {
	t.Helper()
	srv := mcpapi.NewServer(newMockKVService(), newMockAdminService(), ":0", mcpapi.WithLogService(vlogtest.NewService(t)))
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func TestVlog_RoundTripThroughTheServerTools(t *testing.T) {
	vlogtest.Run(t, connectVlogInProcess(t))
}

func TestVlog_Guards(t *testing.T) {
	closed := connectVlogInProcess(t)
	_ = closed.Close()
	vlogtest.RunGuards(t, connectVlogInProcess(t), closed)
}
