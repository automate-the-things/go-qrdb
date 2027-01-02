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

func TestTenantDatabaseClient_UpdateCompaction_Success(t *testing.T) {
	mock := newMockDatabaseClient()
	mock.databases["mydb"] = &DatabaseInfo{TenantID: "acme", Name: "mydb", Status: "open"}

	tc, _ := WithTenantDatabase(mock, "acme")
	info, err := tc.UpdateDatabaseCompaction(context.Background(), UpdateDatabaseCompactionRequest{
		Name:       "mydb",
		Compaction: &DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 3},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseCompaction failed: %v", err)
	}
	if info.Compaction == nil || info.Compaction.RetainRevisions != 3 {
		t.Fatalf("Compaction = %+v", info.Compaction)
	}
}

func TestTenantDatabaseClient_UpdateCompaction_CrossTenantDenied(t *testing.T) {
	mock := newMockDatabaseClient()
	mock.databases["otherdb"] = &DatabaseInfo{TenantID: "other-tenant", Name: "otherdb", Status: "open"}

	tc, _ := WithTenantDatabase(mock, "acme")
	_, err := tc.UpdateDatabaseCompaction(context.Background(), UpdateDatabaseCompactionRequest{
		Name:       "otherdb",
		Compaction: &DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 1},
	})
	var accessErr *TenantDatabaseAccessDeniedError
	if !errors.As(err, &accessErr) {
		t.Fatalf("expected TenantDatabaseAccessDeniedError, got %v", err)
	}
	if mock.databases["otherdb"].Compaction != nil {
		t.Fatal("the other tenant's policy was set")
	}
}
