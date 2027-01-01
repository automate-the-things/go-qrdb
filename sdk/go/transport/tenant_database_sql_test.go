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

package transport

import (
	"context"
	"errors"
	"testing"
)

func TestTenantDatabaseClient_UpdateSQL_Success(t *testing.T) {
	mock := newMockDatabaseClient()
	mock.databases["mydb"] = &DatabaseInfo{TenantID: "acme", Name: "mydb", Status: "open"}

	tc, _ := WithTenantDatabase(mock, "acme")
	info, err := tc.UpdateDatabaseSQL(context.Background(), UpdateDatabaseSQLRequest{
		Name: "mydb",
		SQL:  &DatabaseSQLConfig{Concurrency: "pessimistic"},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseSQL failed: %v", err)
	}
	if info.SQL == nil || info.SQL.Concurrency != "pessimistic" {
		t.Fatalf("SQL = %+v, want pessimistic", info.SQL)
	}
}

func TestTenantDatabaseClient_UpdateSQL_CrossTenantDenied(t *testing.T) {
	mock := newMockDatabaseClient()
	mock.databases["otherdb"] = &DatabaseInfo{TenantID: "other-tenant", Name: "otherdb", Status: "open"}

	tc, _ := WithTenantDatabase(mock, "acme")
	_, err := tc.UpdateDatabaseSQL(context.Background(), UpdateDatabaseSQLRequest{
		Name: "otherdb",
		SQL:  &DatabaseSQLConfig{Concurrency: "pessimistic"},
	})
	var accessErr *TenantDatabaseAccessDeniedError
	if !errors.As(err, &accessErr) {
		t.Fatalf("expected TenantDatabaseAccessDeniedError, got %v", err)
	}
}
