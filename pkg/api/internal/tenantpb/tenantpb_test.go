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

package tenantpb

import (
	"maps"
	"reflect"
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

func TestQuotas_EveryLimitIsOnTheWire(t *testing.T) {
	q := &quota.Quotas{Layers: layerLimits}
	// Each typed limit gets a number of its own, and each one answers on the
	// wire once.
	want := map[int64]bool{}
	v := reflect.ValueOf(q).Elem()
	for i := range v.NumField() {
		if f := v.Field(i); f.Type() == reflect.TypeFor[*int64]() {
			n := int64(i + 1)
			f.Set(reflect.ValueOf(&n))
			want[n] = true
		}
	}
	out := Quotas(q)
	got := map[int64]bool{}
	w := reflect.ValueOf(out).Elem()
	for i := range w.NumField() {
		if f := w.Field(i); f.Type() == reflect.TypeFor[*int64]() && !f.IsNil() {
			got[f.Elem().Int()] = true
		}
	}
	if !maps.Equal(got, want) {
		t.Fatalf("limits on the wire = %v, want %v", got, want)
	}
	if !maps.Equal(out.GetLayers(), layerLimits) {
		t.Fatalf("layers = %v, want %v", out.GetLayers(), layerLimits)
	}
	if Quotas(nil) != nil {
		t.Fatal("no limits are not an empty set of limits")
	}
}

func TestEntitlementLayers_RoundTrip(t *testing.T) {
	out := Entitlements(&quota.Entitlements{AllowSQLiteVFS: true, Layers: layerEntitlements})
	if !out.GetAllowSqliteVfs() {
		t.Error("allow_sqlite_vfs is lost")
	}
	if got := EntitlementLayers(out.GetLayers()); !reflect.DeepEqual(got, layerEntitlements) {
		t.Fatalf("layers = %v, want %v", got, layerEntitlements)
	}
	if got := EntitlementLayers(nil); got != nil {
		t.Fatalf("a request without layers gives %v, want nil", got)
	}
	if Entitlements(nil) != nil {
		t.Fatal("no entitlements are not an empty set of entitlements")
	}
}

func TestPlanRequest_CarriesWhatWasAskedFor(t *testing.T) {
	at := time.Date(2027, 1, 2, 3, 4, 5, 6, time.UTC)
	got := PlanRequest(&tenant.PlanRequest{
		Plan:         "scale",
		Quotas:       &quota.Quotas{Layers: layerLimits},
		Entitlements: &quota.Entitlements{Layers: layerEntitlements},
		RequestedAt:  at,
	})
	if got.GetPlan() != "scale" || got.GetRequestedAt() != at.Format(time.RFC3339Nano) {
		t.Errorf("plan request = %v", got)
	}
	if !maps.Equal(got.GetQuotas().GetLayers(), layerLimits) {
		t.Errorf("limits = %v, want %v", got.GetQuotas().GetLayers(), layerLimits)
	}
	if e := EntitlementLayers(got.GetEntitlements().GetLayers()); !reflect.DeepEqual(e, layerEntitlements) {
		t.Errorf("entitlements = %v, want %v", e, layerEntitlements)
	}
	if PlanRequest(nil) != nil {
		t.Error("no plan request is not an empty one")
	}
}
