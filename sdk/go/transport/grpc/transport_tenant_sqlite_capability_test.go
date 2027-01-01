// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package grpc

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"

	googlegrpc "google.golang.org/grpc"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// dropSQLiteFields is what a server older than the client does to a tenant
// update: its protobuf decoder drops max_sqlite_databases, max_abac_policies
// and allow_sqlite_vfs as unknown fields before the handler runs.
func dropSQLiteFields(ctx context.Context, req any, _ *googlegrpc.UnaryServerInfo, h googlegrpc.UnaryHandler) (any, error) {
	switch r := req.(type) {
	case *pb.TenantUpdateQuotasRequest:
		if r.GetQuotas() != nil {
			r.Quotas.MaxSqliteDatabases = 0
			r.Quotas.MaxAbacPolicies = 0
		}
	case *pb.TenantUpdateEntitlementsRequest:
		if r.GetEntitlements() != nil {
			r.Entitlements.AllowSqliteVfs = false
		}
	}
	return h(ctx, req)
}

// connectSQLiteTenants serves the real gRPC tenant handler over a real tenant
// service holding tenant "acme", optionally behind dropSQLiteFields, and
// returns a transport connected to it.
func connectSQLiteTenants(t *testing.T, oldServer bool) *Transport {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatal(err)
	}
	var opts []googlegrpc.ServerOption
	if oldServer {
		opts = append(opts, googlegrpc.UnaryInterceptor(dropSQLiteFields))
	}
	srv := googlegrpc.NewServer(opts...)
	grpcpkg.RegisterService(srv, nil, nil, grpcpkg.WithRegisterTenantService(svc))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	tr, cleanup := connectTenantCRUDTransport(t, lis.Addr().String())
	t.Cleanup(cleanup)
	return tr
}

// TestGRPCTenant_UpdateQuotas_SQLiteQuotaNeedsServerCapability pins that a
// max_sqlite_databases update to a server that drops the field fails with
// *transport.CapabilityUnsupportedError instead of succeeding, and that a
// server with the field stores it and succeeds.
func TestGRPCTenant_UpdateQuotas_SQLiteQuotaNeedsServerCapability(t *testing.T) {
	req := &transport.UpdateTenantQuotasRequest{TenantID: "acme", Quotas: transport.TenantQuotas{MaxDatabases: 7, MaxSQLiteDatabases: 3}}

	resp, err := connectSQLiteTenants(t, true).UpdateTenantQuotas(t.Context(), req)
	var unsupported *transport.CapabilityUnsupportedError
	if resp != nil || !errors.As(err, &unsupported) {
		t.Fatalf("old server: UpdateTenantQuotas = %v, %v; want *CapabilityUnsupportedError", resp, err)
	}

	resp, err = connectSQLiteTenants(t, false).UpdateTenantQuotas(t.Context(), req)
	if err != nil {
		t.Fatalf("UpdateTenantQuotas: %v", err)
	}
	if q := resp.Tenant.Quotas; q == nil || q.MaxSQLiteDatabases != 3 {
		t.Fatalf("quotas = %+v, want max_sqlite_databases 3", q)
	}

	// A quota that leaves the sqlite cap at its default asks nothing of the
	// server's sqlite-vfs support.
	if _, err := connectSQLiteTenants(t, true).UpdateTenantQuotas(t.Context(),
		&transport.UpdateTenantQuotasRequest{TenantID: "acme", Quotas: transport.TenantQuotas{MaxDatabases: 7}}); err != nil {
		t.Fatalf("old server, no sqlite cap: %v", err)
	}
}

// TestGRPCTenant_UpdateQuotas_ABACPolicyQuotaNeedsServerCapability pins the
// same for max_abac_policies, whose -1 a server that drops it would also
// report as stored.
func TestGRPCTenant_UpdateQuotas_ABACPolicyQuotaNeedsServerCapability(t *testing.T) {
	for _, limit := range []int64{-1, 3} {
		req := &transport.UpdateTenantQuotasRequest{TenantID: "acme", Quotas: transport.TenantQuotas{MaxABACPolicies: limit}}

		resp, err := connectSQLiteTenants(t, true).UpdateTenantQuotas(t.Context(), req)
		var unsupported *transport.CapabilityUnsupportedError
		if resp != nil || !errors.As(err, &unsupported) {
			t.Fatalf("old server: UpdateTenantQuotas = %v, %v; want *CapabilityUnsupportedError", resp, err)
		}

		resp, err = connectSQLiteTenants(t, false).UpdateTenantQuotas(t.Context(), req)
		if err != nil {
			t.Fatalf("UpdateTenantQuotas: %v", err)
		}
		if q := resp.Tenant.Quotas; q == nil || q.MaxABACPolicies != limit {
			t.Fatalf("quotas = %+v, want max_abac_policies %d", q, limit)
		}
	}
}

// TestGRPCTenant_UpdateEntitlements_SQLiteGrantNeedsServerCapability pins
// the same for the allow_sqlite_vfs entitlement.
func TestGRPCTenant_UpdateEntitlements_SQLiteGrantNeedsServerCapability(t *testing.T) {
	req := &transport.UpdateTenantEntitlementsRequest{TenantID: "acme", Entitlements: transport.TenantEntitlements{AllowSQLiteVFS: true}}

	resp, err := connectSQLiteTenants(t, true).UpdateTenantEntitlements(t.Context(), req)
	var unsupported *transport.CapabilityUnsupportedError
	if resp != nil || !errors.As(err, &unsupported) {
		t.Fatalf("old server: UpdateTenantEntitlements = %v, %v; want *CapabilityUnsupportedError", resp, err)
	}

	resp, err = connectSQLiteTenants(t, false).UpdateTenantEntitlements(t.Context(), req)
	if err != nil {
		t.Fatalf("UpdateTenantEntitlements: %v", err)
	}
	if e := resp.Tenant.Entitlements; e == nil || !e.AllowSQLiteVFS {
		t.Fatalf("entitlements = %+v, want allow_sqlite_vfs", e)
	}

	if _, err := connectSQLiteTenants(t, true).UpdateTenantEntitlements(t.Context(),
		&transport.UpdateTenantEntitlementsRequest{TenantID: "acme", Entitlements: transport.TenantEntitlements{AllowDedicatedRaft: true}}); err != nil {
		t.Fatalf("old server, no sqlite grant: %v", err)
	}
}
