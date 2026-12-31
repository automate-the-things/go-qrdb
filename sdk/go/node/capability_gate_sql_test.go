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

package node

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// TestCapabilityGate_EmbeddedSQLReadsWithEveryServiceOff: the SQL engine reads
// rows through MVCC, which mvcc.enabled: false turns off for callers and not
// for the engine. The embedded client's SQL works, reads its own tenant's
// database only, and the same client's direct calls stay refused.
func TestCapabilityGate_EmbeddedSQLReadsWithEveryServiceOff(t *testing.T) {
	n, err := NewStandaloneNode(t.Context(), coordinationOffConfig(t), nil)
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	client := n.Client()
	if _, err := client.Database().CreateDatabase(t.Context(), transport.CreateDatabaseRequest{Name: "app", Backend: string(database.BackendMemory)}); err != nil {
		t.Fatalf("create a database: %v", err)
	}

	for _, stmt := range []string{
		"CREATE TABLE people (id BIGINT PRIMARY KEY, name VARCHAR(32))",
		"INSERT INTO people VALUES (1, 'ada')",
	} {
		if _, err := client.SQL().Query(t.Context(), "app", stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	res, err := client.SQL().Query(t.Context(), "app", "SELECT name FROM people WHERE id = 1")
	if err != nil {
		t.Fatalf("SELECT with mvcc off: %v", err)
	}
	if res.RowCount != 1 || fmt.Sprint(res.Rows[0]["name"]) != "ada" {
		t.Fatalf("SELECT = %+v, want the one row", res)
	}

	if _, err := n.Services().Tenant.CreateTenant(t.Context(), "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("create a tenant: %v", err)
	}
	other := tenant.WithTenantID(t.Context(), "acme")
	if res, err := client.SQL().Query(other, "app", "SELECT name FROM people WHERE id = 1"); err == nil {
		t.Errorf("another tenant's SELECT = %+v, want a refusal", res)
	}

	scoped, err := client.DatabaseScoped("app")
	if err != nil {
		t.Fatalf("scope to the database: %v", err)
	}
	for name, calls := range map[string]map[string]func(context.Context) error{"node": clientCalls(client), "database": clientCalls(scoped)} {
		for svc, call := range calls {
			var unsupported *transport.CapabilityUnsupportedError
			if err := call(t.Context()); !errors.As(err, &unsupported) {
				t.Errorf("%s %s = %v, want *transport.CapabilityUnsupportedError", name, svc, err)
			}
		}
	}
}
