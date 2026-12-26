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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestMCP_Database_UpdateDatabaseSQL(t *testing.T) {
	tr, cleanup := connectDatabaseBarrierInProcess(t, newMockDatabaseSvc())
	defer cleanup()

	info, err := tr.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{
		Name: "mydb", SQL: &transport.DatabaseSQLConfig{Concurrency: "pessimistic"},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseSQL: %v", err)
	}
	if info.SQL == nil || info.SQL.Concurrency != "pessimistic" {
		t.Fatalf("SQL = %+v, want pessimistic", info.SQL)
	}

	// A nil SQL restores the defaults: the settings are cleared, as on every
	// other transport, not pinned to an explicit "optimistic".
	info, err = tr.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{Name: "mydb"})
	if err != nil {
		t.Fatalf("UpdateDatabaseSQL(default): %v", err)
	}
	if info.SQL != nil {
		t.Fatalf("SQL = %+v, want cleared", info.SQL)
	}

	if _, err := tr.CreateDatabase(context.Background(), transport.CreateDatabaseRequest{
		Name: "mydb2", Backend: "memory",
		SQL: &transport.DatabaseSQLConfig{Concurrency: "pessimistic"},
	}); err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
}

func TestMCP_Database_UpdateDatabaseSQL_Closed(t *testing.T) {
	tr, cleanup := connectDatabaseBarrierInProcess(t, newMockDatabaseSvc())
	defer cleanup()
	tr.closed.Store(true)
	if _, err := tr.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{Name: "mydb"}); err == nil {
		t.Fatal("expected a closed-transport error")
	}
}
