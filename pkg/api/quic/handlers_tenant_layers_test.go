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

package quic

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/internal/tenantpb"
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
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(&mockTenantService{}))
	call := func(handle func(context.Context, []byte) ([]byte, error), req proto.Message) *pb.TenantResponse {
		t.Helper()
		payload, err := proto.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := handle(context.Background(), payload)
		if err != nil {
			t.Fatal(err)
		}
		var resp pb.TenantResponse
		if err := proto.Unmarshal(raw, &resp); err != nil {
			t.Fatal(err)
		}
		return &resp
	}

	limits := call(srv.handleTenantUpdateQuotas, &pb.TenantUpdateQuotasRequest{
		Id: "acme", Quotas: &pb.TenantQuotas{Layers: layerLimits},
	})
	if got := limits.GetQuotas().GetLayers(); !maps.Equal(got, layerLimits) {
		t.Errorf("limits = %v, want %v", got, layerLimits)
	}
	granted := call(srv.handleTenantUpdateEntitlements, &pb.TenantUpdateEntitlementsRequest{
		Id: "acme", Entitlements: tenantpb.Entitlements(&quota.Entitlements{Layers: layerEntitlements}),
	})
	if got := tenantpb.EntitlementLayers(granted.GetEntitlements().GetLayers()); !reflect.DeepEqual(got, layerEntitlements) {
		t.Errorf("entitlements = %v, want %v", got, layerEntitlements)
	}
}

func TestTenantInfoToProto_PlanAndWhatIsNotEnforced(t *testing.T) {
	got := tenantInfoToProto(&tenant.TenantInfo{
		ID:          "acme",
		Plan:        "pro",
		NotEnforced: []string{"quicbaas.max_projects"},
		PlanRequest: &tenant.PlanRequest{
			Plan:         "scale",
			Quotas:       &quota.Quotas{Layers: layerLimits},
			Entitlements: &quota.Entitlements{Layers: layerEntitlements},
			RequestedAt:  time.Date(2027, 1, 2, 3, 4, 5, 6, time.UTC),
		},
	})
	if got.GetPlan() != "pro" || !slices.Equal(got.GetNotEnforced(), []string{"quicbaas.max_projects"}) {
		t.Errorf("plan = %q, not enforced = %v", got.GetPlan(), got.GetNotEnforced())
	}
	if r := got.GetPlanRequest(); r.GetPlan() != "scale" || !maps.Equal(r.GetQuotas().GetLayers(), layerLimits) {
		t.Errorf("plan request = %v", r)
	}
}
