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
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var (
	layerLimits       = map[string]int64{"quicbaas.max_projects": 5, "quicbaas.egress_bytes_month": -1, "quicraft.max_streams": 0}
	layerEntitlements = map[string]quota.EntitlementValue{
		"quicbaas.custom_domains": {Granted: true},
		"quicraft.regions":        {Names: []string{"eu", "us"}},
	}
)

func TestHandleSetTenant_LayerValuesComeBackAsWritten(t *testing.T) {
	srv := newTenantServer(&mockTenantService{
		updateQuotasFn: func(_ context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{ID: id, Quotas: q}, nil
		},
	})
	call := func(method, path, body string) tenantResponse {
		t.Helper()
		rec := httptest.NewRecorder()
		srv.dispatch(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
		assertStatus(t, rec, http.StatusOK)
		var resp tenantResponse
		decodeJSON(t, rec, &resp)
		return resp
	}

	limits := call(http.MethodPost, "/v1/tenants/acme/quotas",
		`{"layers":{"quicbaas.max_projects":5,"quicbaas.egress_bytes_month":-1,"quicraft.max_streams":0}}`)
	if !maps.Equal(limits.Quotas.Layers, layerLimits) {
		t.Errorf("limits = %v, want %v", limits.Quotas.Layers, layerLimits)
	}
	granted := call(http.MethodPatch, "/v1/tenants/acme/entitlements",
		`{"layers":{"quicbaas.custom_domains":{"granted":true},"quicraft.regions":{"names":["eu","us"]}}}`)
	if !reflect.DeepEqual(granted.Entitlements.Layers, layerEntitlements) {
		t.Errorf("entitlements = %v, want %v", granted.Entitlements.Layers, layerEntitlements)
	}
}

func TestTenantToResponse_PlanAndWhatIsNotEnforced(t *testing.T) {
	raw, err := json.Marshal(tenantToResponse(&tenant.TenantInfo{
		ID:          "acme",
		Plan:        "pro",
		NotEnforced: []string{"quicbaas.max_projects"},
		PlanRequest: &tenant.PlanRequest{
			Plan:         "scale",
			Quotas:       &quota.Quotas{Layers: layerLimits},
			Entitlements: &quota.Entitlements{Layers: layerEntitlements},
			RequestedAt:  time.Date(2027, 1, 2, 3, 4, 5, 6, time.UTC),
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	var got tenantResponse
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.Plan != "pro" || !slices.Equal(got.NotEnforced, []string{"quicbaas.max_projects"}) {
		t.Errorf("plan = %q, not enforced = %v", got.Plan, got.NotEnforced)
	}
	if r := got.PlanRequest; r == nil || r.Plan != "scale" || !maps.Equal(r.Quotas.Layers, layerLimits) {
		t.Errorf("plan request = %+v", r)
	}
}
