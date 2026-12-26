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

package unix

import (
	"context"
	"testing"

	unixserver "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestUnixRT_UpdateDatabaseSQL(t *testing.T) {
	svc := &mockDatabaseSvc{}
	tr, cleanup := startAuthServer(t, unixserver.WithDatabaseService(svc))
	defer cleanup()

	resp, err := tr.UpdateDatabaseSQL(context.Background(), transport.UpdateDatabaseSQLRequest{
		Name: "db1", SQL: &transport.DatabaseSQLConfig{Concurrency: "pessimistic"},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseSQL: %v", err)
	}
	if resp.SQL == nil || resp.SQL.Concurrency != "pessimistic" {
		t.Fatalf("SQL = %+v, want pessimistic", resp.SQL)
	}
}

func TestUnixRT_CreateDatabase_CarriesSQL(t *testing.T) {
	svc := &mockDatabaseSvc{}
	tr, cleanup := startAuthServer(t, unixserver.WithDatabaseService(svc))
	defer cleanup()

	if _, err := tr.CreateDatabase(context.Background(), transport.CreateDatabaseRequest{
		Name: "db1", Backend: "memory",
		SQL: &transport.DatabaseSQLConfig{Concurrency: "pessimistic"},
	}); err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
}
