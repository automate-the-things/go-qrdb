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
	"net"
	"testing"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func startTenantCRUDServer(t *testing.T) (string, func()) {
	t.Helper()
	srv := googlegrpc.NewServer()
	tenantSvc := &fakeTenantServicer{}
	grpcpkg.RegisterService(srv, nil, nil,
		grpcpkg.WithRegisterTenantService(tenantSvc),
		grpcpkg.WithRegisterTenantOnboarding(onboardingFromTenant(tenantSvc)),
	)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	return lis.Addr().String(), func() { srv.Stop() }
}

func connectTenantCRUDTransport(t *testing.T, addr string) (*Transport, func()) {
	t.Helper()
	conn, err := googlegrpc.NewClient(addr, googlegrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	tr := &Transport{
		config: &transport.Config{Address: addr},
		conn:   conn,
		client: pb.NewQRDBServiceClient(conn),
	}
	return tr, func() { _ = conn.Close() }
}

func TestGRPCTenant_CRUDMethods_Success(t *testing.T) {
	addr, stop := startTenantCRUDServer(t)
	defer stop()
	tr, cleanup := connectTenantCRUDTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	// CreateTenant runs over a real gRPC node in conformance's
	// TestTenantOnboarding_CSRAdminLogsInUnderRequired, and GetTenant and
	// UpdateTenant in TestTenantDescriptiveFields_RoundTripOnEveryTransport.
	t.Run("ListTenants", func(t *testing.T) {
		if _, err := tr.ListTenants(ctx, nil); err != nil {
			t.Fatalf("ListTenants: %v", err)
		}
	})
	t.Run("DeleteTenant", func(t *testing.T) {
		if err := tr.DeleteTenant(ctx, "t1"); err != nil {
			t.Fatalf("DeleteTenant: %v", err)
		}
	})
	t.Run("UpdateTenantQuotas", func(t *testing.T) {
		if _, err := tr.UpdateTenantQuotas(ctx, &transport.UpdateTenantQuotasRequest{TenantID: "t1"}); err != nil {
			t.Fatalf("UpdateTenantQuotas: %v", err)
		}
	})
}

// TestGRPCTenant_UpdateTenantEntitlements_NilRequest refuses a nil request
// with a typed error rather than dereferencing it.
func TestGRPCTenant_UpdateTenantEntitlements_NilRequest(t *testing.T) {
	addr, stop := startTenantCRUDServer(t)
	defer stop()
	tr, cleanup := connectTenantCRUDTransport(t, addr)
	defer cleanup()

	_, err := tr.UpdateTenantEntitlements(context.Background(), nil)
	var nre *transport.NilRequestError
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "UpdateTenantEntitlements" || !errors.As(err, &nre) {
		t.Fatalf("UpdateTenantEntitlements(nil) = %T %v, want RequestError wrapping NilRequestError", err, err)
	}
}
