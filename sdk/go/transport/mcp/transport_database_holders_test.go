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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/dbholdertest"
)

// TestMCPInProcess_DatabaseHolders runs the database share-holder suite
// through the SDK MCP client against the real MCP tools over a real database
// service. The in-process session carries no certificate, so its claim is
// refused.
func TestMCPInProcess_DatabaseHolders(t *testing.T) {
	fx := dbholdertest.NewFixture(t)
	tr, cleanup := connectDatabaseInProcess(t, fx.Service)
	t.Cleanup(cleanup)
	dbholdertest.Run(t, tr, fx, dbholdertest.ClaimRefusedWithStatus(int(wire.CodeUnauthenticated)))
}

// TestMCPInProcess_DatabaseKeyProvider runs the suite of a database whose key
// a key provider releases through the SDK MCP client.
func TestMCPInProcess_DatabaseKeyProvider(t *testing.T) {
	dbholdertest.RunKeyProvider(t, int(wire.CodeInvalidArgument), func(t *testing.T, svc service.DatabaseServicer) transport.DatabaseClient {
		tr, cleanup := connectDatabaseInProcess(t, svc)
		t.Cleanup(cleanup)
		return tr
	})
}
