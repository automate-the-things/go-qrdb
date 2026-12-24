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

package rest

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestHandleReconcileDeletedTenants_PartialFailureCarriesBoth: a pass that
// failed for one id answers 200 with the report, whose failed list names it.
func TestHandleReconcileDeletedTenants_PartialFailureCarriesBoth(t *testing.T) {
	boom := errors.New("device busy")
	report := &tenant.ReconcileReport{
		Inspected: 2,
		Reclaimed: []tenant.ReclaimedPath{{TenantID: "vb", Path: "/srv/vb"}},
		Failed:    []tenant.FailedReclaim{{TenantID: "va", Op: "remove", Path: "/srv/va", Error: boom.Error()}},
	}
	agg := &tenant.ResidueReconcileFailuresError{Errors: []*tenant.ResidueReconcileError{{TenantID: "va", Op: "remove", Path: "/srv/va", Err: boom}}}
	srv := newTenantServer(failingRESTDeletedSvc{report: report, err: agg})

	rec := httptest.NewRecorder()
	srv.dispatch(rec, httptest.NewRequest(http.MethodPost, "/v1/tenants/deleted/reconcile", nil))
	assertStatus(t, rec, http.StatusOK)
	var got tenant.ReconcileReport
	decodeJSON(t, rec, &got)
	if len(got.Reclaimed) != 1 || len(got.Failed) != 1 || got.Failed[0].TenantID != "va" || got.Failed[0].Error != "device busy" {
		t.Fatalf("report = %+v; want vb reclaimed and va failed", got)
	}
}
