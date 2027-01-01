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

package grpc

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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

func TestGRPC_TenantLayerValuesComeBackAsWritten(t *testing.T) {
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(), WithTenantService(newMockTenantService()))
	defer cleanup()

	limits, err := client.TenantUpdateQuotas(context.Background(), &pb.TenantUpdateQuotasRequest{
		Id: "acme", Quotas: &pb.TenantQuotas{Layers: layerLimits},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := limits.GetQuotas().GetLayers(); !maps.Equal(got, layerLimits) {
		t.Errorf("limits = %v, want %v", got, layerLimits)
	}

	granted, err := client.TenantUpdateEntitlements(context.Background(), &pb.TenantUpdateEntitlementsRequest{
		Id: "acme", Entitlements: tenantpb.Entitlements(&quota.Entitlements{Layers: layerEntitlements}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := tenantpb.EntitlementLayers(granted.GetEntitlements().GetLayers()); !reflect.DeepEqual(got, layerEntitlements) {
		t.Errorf("entitlements = %v, want %v", got, layerEntitlements)
	}
}

func TestGRPC_TenantLayerNameRefusedIsInvalidArgument(t *testing.T) {
	svc := newMockTenantService()
	svc.updateQuotasFn = func(context.Context, string, *quota.Quotas) (*tenant.TenantInfo, error) {
		return nil, &quota.UnknownDimensionError{Name: "quicbaas.max_projects"}
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(), WithTenantService(svc))
	defer cleanup()

	_, err := client.TenantUpdateQuotas(context.Background(), &pb.TenantUpdateQuotasRequest{
		Id: "acme", Quotas: &pb.TenantQuotas{Layers: layerLimits},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("error = %v, want InvalidArgument", err)
	}
}

func TestTenantToProto_PlanAndWhatIsNotEnforced(t *testing.T) {
	got := tenantToProto(&tenant.TenantInfo{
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
