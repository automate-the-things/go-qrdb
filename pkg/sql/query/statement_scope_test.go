//go:build qrdb_sql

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

package query

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
)

// TestExecute_StatementResolvesEachTableOnce: the query service runs every
// request as one command, so a statement resolves each table definition
// once, as it does on the MySQL wire.
func TestExecute_StatementResolvesEachTableOnce(t *testing.T) {
	h := sqltest.NewHarness()
	h.CreateTable(context.Background(), "testdb", "widgets", []service.ColumnDef{
		{Name: "id", Type: "INT"},
		{Name: "name", Type: "VARCHAR(16)", Nullable: true},
	})
	counting := h.CountTableReads()
	svc := NewService(newMockKV(), &mockDB{getFn: ownedKV("acme")}, WithRegistry(h.Registry))
	ctx := authedContext("acme")

	if _, err := svc.Execute(ctx, "testdb", "INSERT INTO widgets (id, name) VALUES (1, 'a')"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	counting.Reset()
	if _, err := svc.Execute(ctx, "testdb", "UPDATE widgets SET name = 'b' WHERE id = 1"); err != nil {
		t.Fatalf("update: %v", err)
	}
	if got := counting.Gets(); got != 1 {
		t.Fatalf("an UPDATE read its table's definition %d times, want 1", got)
	}
}
