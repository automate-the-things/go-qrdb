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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package mcp

import (
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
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

func TestHandleTenantUpdate_LayerValuesComeBackAsWritten(t *testing.T) {
	result, err := handleTenantUpdateQuotas(newMockTenantService(), nil)(context.Background(),
		buildCallToolRequest(t, "qrdb_tenant_update_quotas", map[string]any{"id": "acme", "layers": map[string]any{
			"quicbaas.max_projects": float64(5), "quicbaas.egress_bytes_month": float64(-1), "quicraft.max_streams": float64(0),
		}}))
	if err != nil || result.IsError {
		t.Fatalf("limits: %v, %s", err, resultText(t, result))
	}
	var info tenant.TenantInfo
	if err := json.Unmarshal([]byte(resultText(t, result)), &info); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(info.Quotas.Layers, layerLimits) {
		t.Errorf("limits = %v, want %v", info.Quotas.Layers, layerLimits)
	}

	result, err = handleTenantUpdateEntitlements(newMockTenantService(), nil)(context.Background(),
		buildCallToolRequest(t, "qrdb_tenant_update_entitlements", map[string]any{"id": "acme", "layers": map[string]any{
			"quicbaas.custom_domains": map[string]any{"granted": true},
			"quicraft.regions":        map[string]any{"names": []any{"eu", "us"}},
		}}))
	if err != nil || result.IsError {
		t.Fatalf("entitlements: %v, %s", err, resultText(t, result))
	}
	info = tenant.TenantInfo{}
	if err := json.Unmarshal([]byte(resultText(t, result)), &info); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(info.Entitlements.Layers, layerEntitlements) {
		t.Errorf("entitlements = %v, want %v", info.Entitlements.Layers, layerEntitlements)
	}
}

// TestHandleTenantUpdate_LayerValueNotStorableAsWritten: a number that is no
// whole number, or that a JSON number does not carry exactly, and an
// entitlement of another shape are refused before the service is called.
func TestHandleTenantUpdate_LayerValueNotStorableAsWritten(t *testing.T) {
	called := false
	svc := newMockTenantService()
	svc.updateQuotasFn = func(context.Context, string, *quota.Quotas) (*tenant.TenantInfo, error) {
		called = true
		return &tenant.TenantInfo{}, nil
	}
	for _, bad := range []any{"five", []any{}, map[string]any{"quicbaas.n": 1.5}, map[string]any{"quicbaas.n": "5"}, map[string]any{"quicbaas.n": float64(1 << 53)}} {
		result, err := handleTenantUpdateQuotas(svc, nil)(context.Background(),
			buildCallToolRequest(t, "qrdb_tenant_update_quotas", map[string]any{"id": "acme", "layers": bad}))
		if err != nil || !result.IsError || called {
			t.Errorf("limits %v: error = %v, refused = %v, service called = %v", bad, err, result.IsError, called)
		}
	}
	for _, bad := range []any{"yes", map[string]any{"quicbaas.x": true}, map[string]any{"quicbaas.x": map[string]any{"grant": true}}} {
		result, err := handleTenantUpdateEntitlements(svc, nil)(context.Background(),
			buildCallToolRequest(t, "qrdb_tenant_update_entitlements", map[string]any{"id": "acme", "layers": bad}))
		if err != nil || !result.IsError {
			t.Errorf("entitlements %v: error = %v, refused = %v", bad, err, result.IsError)
		}
	}
}

func TestTenantInfoToJSON_PlanAndWhatIsNotEnforced(t *testing.T) {
	raw, err := json.Marshal(tenantInfoToJSON(&tenant.TenantInfo{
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
	var got struct {
		Plan        string              `json:"plan"`
		PlanRequest *tenant.PlanRequest `json:"plan_request"`
		NotEnforced []string            `json:"not_enforced"`
	}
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
