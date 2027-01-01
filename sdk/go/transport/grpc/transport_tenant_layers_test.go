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

package grpc

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	googlegrpc "google.golang.org/grpc"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// sentLayers is what a server double received: the layers of the quotas and
// of the entitlements, and how many updates arrived.
type sentLayers struct {
	mu           sync.Mutex
	quotas       map[string]int64
	entitlements map[string]transport.TenantEntitlementValue
	updates      int
}

// layerTenants is a tenant service that records the layers it is given and
// answers with one tenant that has a plan and a plan request.
type layerTenants struct {
	tenant.TenantServicer
	got *sentLayers
}

func (l *layerTenants) answer() *tenant.TenantInfo {
	return &tenant.TenantInfo{
		ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix, Status: tenant.StatusActive,
		Quotas: &quota.Quotas{Layers: map[string]int64{"media.max_streams": 12, "media.max_rooms": 0, "other.max_seats": -1}},
		Entitlements: &quota.Entitlements{Layers: map[string]quota.EntitlementValue{
			"media.recording": {Granted: true},
			"media.codecs":    {Names: []string{"av1", "opus"}},
		}},
		Plan: "silver",
		PlanRequest: &tenant.PlanRequest{
			Plan:         "gold",
			Quotas:       &quota.Quotas{Layers: map[string]int64{"media.max_streams": 50}},
			Entitlements: &quota.Entitlements{Layers: map[string]quota.EntitlementValue{"media.recording": {Granted: true}}},
			RequestedAt:  time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		},
		NotEnforced: []string{"other.max_seats"},
	}
}

func (l *layerTenants) UpdateQuotas(_ context.Context, _ string, q *quota.Quotas) (*tenant.TenantInfo, error) {
	l.got.mu.Lock()
	defer l.got.mu.Unlock()
	l.got.updates++
	l.got.quotas = q.Layers
	return l.answer(), nil
}

func (l *layerTenants) UpdateEntitlements(_ context.Context, _ string, e *quota.Entitlements) (*tenant.TenantInfo, error) {
	l.got.mu.Lock()
	defer l.got.mu.Unlock()
	l.got.updates++
	l.got.entitlements = map[string]transport.TenantEntitlementValue{}
	for name, v := range e.Layers {
		l.got.entitlements[name] = transport.TenantEntitlementValue{Granted: v.Granted, Names: v.Names}
	}
	return l.answer(), nil
}

// serveTenantLayers returns a transport connected to a server whose capability
// report lists active, and what that server receives.
func serveTenantLayers(t *testing.T, active []string) (transport.TenantClient, *sentLayers) {
	t.Helper()
	got := &sentLayers{}
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, nil, capabilityReport{active: active}, grpcpkg.WithRegisterTenantService(&layerTenants{got: got}))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	tr, cleanup := connectTenantCRUDTransport(t, lis.Addr().String())
	t.Cleanup(cleanup)
	return tr, got
}

// An update that carries the values of layers is sent as written to a server
// whose capability report lists tenant-plan-record, and refused before it is
// sent to one whose report does not. An update without any is always sent.
// The answer's layers, plan, plan request and names not enforced are read as
// the server gives them.
func TestGRPC_TenantLayersNeedTheFeature(t *testing.T) {
	limits := map[string]int64{"media.max_streams": 12, "media.max_rooms": 0, "other.max_seats": -1}
	grants := map[string]transport.TenantEntitlementValue{
		"media.recording": {Granted: true},
		"media.codecs":    {Names: []string{"av1", "opus"}},
	}
	for _, tc := range []struct {
		name   string
		active []string
		layers bool
		sent   bool
	}{
		{name: "no list", layers: true},
		{name: "not activated", active: []string{"pending-user-ttl"}, layers: true},
		{name: "no layers", sent: true},
		{name: "active", active: []string{"tenant-plan-record"}, layers: true, sent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr, got := serveTenantLayers(t, tc.active)
			var q transport.TenantQuotas
			var e transport.TenantEntitlements
			if tc.layers {
				q.Layers, e.Layers = limits, grants
			}
			qr, qerr := tr.UpdateTenantQuotas(context.Background(), &transport.UpdateTenantQuotasRequest{TenantID: "acme", Quotas: q})
			er, eerr := tr.UpdateTenantEntitlements(context.Background(), &transport.UpdateTenantEntitlementsRequest{TenantID: "acme", Entitlements: e})
			got.mu.Lock()
			defer got.mu.Unlock()
			if !tc.sent {
				for _, err := range []error{qerr, eerr} {
					var unsupported *transport.CapabilityUnsupportedError
					if !errors.As(err, &unsupported) {
						t.Fatalf("update with layers = %v; want CapabilityUnsupportedError", err)
					}
				}
				if got.updates != 0 {
					t.Fatalf("the server received %d update(s); want 0", got.updates)
				}
				return
			}
			if qerr != nil || eerr != nil {
				t.Fatalf("UpdateTenantQuotas: %v, UpdateTenantEntitlements: %v", qerr, eerr)
			}
			if got.updates != 2 || len(got.quotas) != len(q.Layers) || len(got.entitlements) != len(e.Layers) {
				t.Fatalf("the server received %d update(s), %v and %v; want the layers of both", got.updates, got.quotas, got.entitlements)
			}
			if tc.layers && (!reflect.DeepEqual(got.quotas, limits) || !reflect.DeepEqual(got.entitlements, grants)) {
				t.Fatalf("the server received %v and %v; want %v and %v", got.quotas, got.entitlements, limits, grants)
			}
			for _, info := range []transport.TenantInfo{qr.Tenant, er.Tenant} {
				want := &transport.TenantPlanRequest{
					Plan:         "gold",
					Quotas:       &transport.TenantQuotas{Layers: map[string]int64{"media.max_streams": 50}},
					Entitlements: &transport.TenantEntitlements{Layers: map[string]transport.TenantEntitlementValue{"media.recording": {Granted: true}}},
					RequestedAt:  time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
				}
				if info.Plan != "silver" || !reflect.DeepEqual(info.PlanRequest, want) || !reflect.DeepEqual(info.NotEnforced, []string{"other.max_seats"}) {
					t.Fatalf("plan = %q, request = %+v, not enforced = %v", info.Plan, info.PlanRequest, info.NotEnforced)
				}
				if info.Quotas == nil || !reflect.DeepEqual(info.Quotas.Layers, limits) {
					t.Fatalf("quotas = %+v; want the layers %v", info.Quotas, limits)
				}
				if info.Entitlements == nil || !reflect.DeepEqual(info.Entitlements.Layers, grants) {
					t.Fatalf("entitlements = %+v; want the layers %v", info.Entitlements, grants)
				}
			}
		})
	}
}
