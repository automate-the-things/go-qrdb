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
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestHandleTenantReconcileDeleted_PartialFailureCarriesBoth: a pass that
// failed for one id answers with the report, whose failed list names it.
func TestHandleTenantReconcileDeleted_PartialFailureCarriesBoth(t *testing.T) {
	boom := errors.New("device busy")
	report := &tenant.ReconcileReport{
		Inspected: 2,
		Reclaimed: []tenant.ReclaimedPath{{TenantID: "vb", Path: "/srv/vb"}},
		Failed:    []tenant.FailedReclaim{{TenantID: "va", Op: "remove", Path: "/srv/va", Error: boom.Error()}},
	}
	agg := &tenant.ResidueReconcileFailuresError{Errors: []*tenant.ResidueReconcileError{{TenantID: "va", Op: "remove", Path: "/srv/va", Err: boom}}}
	handler := handleTenantReconcileDeleted(failingMCPDeletedSvc{report: report, err: agg})
	result, err := handler(context.Background(), buildCallToolRequest(t, "qrdb_tenant_reconcile_deleted", nil))
	if err != nil || result.IsError {
		t.Fatalf("reconcile = %v, %v; want the report", result, err)
	}
	var got tenant.ReconcileReport
	if err := json.Unmarshal([]byte(resultText(t, result)), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Reclaimed) != 1 || len(got.Failed) != 1 || got.Failed[0].TenantID != "va" {
		t.Fatalf("report = %+v; want vb reclaimed and va failed", got)
	}
}
