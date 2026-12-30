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

package grpc

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"

	googlegrpc "google.golang.org/grpc"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// startReconcileAllServer starts a gRPC test server with the role servicer and
// a tenant service holding tenant t1. A server with no identity interceptor
// serves the system tenant, the platform operator the verb requires.
func startReconcileAllServer(t *testing.T, reconcileErr error) (string, func()) {
	t.Helper()
	tenants, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tenants.CreateTenant(context.Background(), "t1", "Tenant t1", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatal(err)
	}
	svc := &fakeRoleServicerWithPerms{permissions: []permission.Permission{"kv:read"}, reconcileErr: reconcileErr}
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, nil, nil, grpcpkg.WithRegisterRoleService(svc), grpcpkg.WithRegisterTenantService(tenants))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	return lis.Addr().String(), func() { srv.Stop() }
}

// TestGRPCReconcileBuiltInRolesAllTenants_RoundTrip proves each tenant's
// report survives the proto wire intact.
func TestGRPCReconcileBuiltInRolesAllTenants_RoundTrip(t *testing.T) {
	addr, stop := startReconcileAllServer(t, nil)
	defer stop()
	tr, cleanup := connectRoleResolveTransport(t, addr)
	defer cleanup()

	resp, err := tr.ReconcileBuiltInRolesAllTenants(context.Background())
	if err != nil {
		t.Fatalf("ReconcileBuiltInRolesAllTenants: %v", err)
	}
	for i := range resp.Tenants {
		if resp.Tenants[i].TenantID == "t1" {
			assertReconcileFixture(t, &resp.Tenants[i])
			return
		}
	}
	t.Fatalf("tenants = %+v; want t1", resp.Tenants)
}

// TestGRPCReconcileBuiltInRolesAllTenants_FailedTenants: a failing tenant is
// a partial pass carried in Failed, not an RPC error.
func TestGRPCReconcileBuiltInRolesAllTenants_FailedTenants(t *testing.T) {
	addr, stop := startReconcileAllServer(t, errors.New("backend unavailable"))
	defer stop()
	tr, cleanup := connectRoleResolveTransport(t, addr)
	defer cleanup()

	resp, err := tr.ReconcileBuiltInRolesAllTenants(context.Background())
	if err != nil {
		t.Fatalf("ReconcileBuiltInRolesAllTenants: %v", err)
	}
	if len(resp.Failed) == 0 || resp.Failed[0].Error == "" {
		t.Fatalf("failed = %+v; want the failing tenants with their errors", resp.Failed)
	}
}

// TestGRPCReconcileBuiltInRolesAllTenants_Unconfigured maps the server's
// Unimplemented answer to an error.
func TestGRPCReconcileBuiltInRolesAllTenants_Unconfigured(t *testing.T) {
	addr, stop := startRoleResolveServer(t)
	defer stop()
	tr, cleanup := connectRoleResolveTransport(t, addr)
	defer cleanup()

	if _, err := tr.ReconcileBuiltInRolesAllTenants(context.Background()); err == nil {
		t.Fatal("expected an error from a server without a tenant service")
	}
}

func TestGRPCReconcileBuiltInRolesAllTenants_ClosedTransport(t *testing.T) {
	tr := newClosedTransport()
	_, err := tr.ReconcileBuiltInRolesAllTenants(context.Background())
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}
