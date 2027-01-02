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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestWithDatabaseSetsScope verifies WithDatabase records the target database
// and that scoping to the default "system" database (or empty string) yields
// an unscoped clone.
func TestWithDatabaseSetsScope(t *testing.T) {
	base := &Transport{config: transport.DefaultConfig()}

	cases := []struct {
		name string
		in   string
		want string
	}{
		{"named database", "db2", "db2"},
		{"system is unscoped", "system", ""},
		{"empty is unscoped", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scoped, ok := base.withDatabase(tc.in), true
			if !ok {
				t.Fatal("WithDatabase did not return a *Transport")
			}
			if scoped.database != tc.want {
				t.Errorf("database = %q, want %q", scoped.database, tc.want)
			}
			// The clone must share the parent's connection state, not the
			// parent's database scope source.
			if scoped.config != base.config {
				t.Error("clone did not share the parent config")
			}
		})
	}
}

// TestIsDataPlaneTool verifies that only data-plane tools are classified as
// carrying the database scope argument; management/admin/barrier tools are not.
func TestIsDataPlaneTool(t *testing.T) {
	dataPlane := []string{
		"qrdb_put", "qrdb_get", "qrdb_delete", "qrdb_list", "qrdb_scan",
		"qrdb_watch",
		"qrdb_mvcc_put_with_lease", "qrdb_mvcc_range",
		"qrdb_tx_execute", "qrdb_batch_execute",
		"qrdb_lease_grant", "qrdb_index_create", "qrdb_index_list",
		"qrdb_ts_write", "qrdb_ts_get_retention_policy",
		"qrdb_vector_upsert", "qrdb_vector_search_similar",
		"qrdb_rag_query", "qrdb_rag_ingest",
	}
	for _, tool := range dataPlane {
		if !isDataPlaneTool(tool) {
			t.Errorf("isDataPlaneTool(%q) = false, want true", tool)
		}
	}

	management := []string{
		"qrdb_health", "qrdb_status",
		"qrdb_database_create", "qrdb_tenant_create",
		"qrdb_user_create", "qrdb_role_create",
		"qrdb_barrier_status", "qrdb_backup_create",
	}
	for _, tool := range management {
		if isDataPlaneTool(tool) {
			t.Errorf("isDataPlaneTool(%q) = true, want false", tool)
		}
	}
}
