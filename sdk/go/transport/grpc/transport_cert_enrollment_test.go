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

// TestGRPCCert_AllMethods_Success (transport_auth_success_test.go) already
// covers IssueCert/EnrollCert/AddTrustAnchors/ListTrustAnchors/
// RemoveTrustAnchor field-level encoding and decoding. This file is the
// remaining task-2 surface: CreateTenant's admin-onboarding fields over the
// real gRPC wire, including the admin credential in the response.

package grpc

import (
	"context"
	"net"
	"testing"

	googlegrpc "google.golang.org/grpc"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// fakeOnboardingServicer is a service.TenantOnboardingServicer that records
// the request it received and answers with a fixed admin credential, so a
// test can assert every admin field crossed the wire in both directions.
type fakeOnboardingServicer struct {
	lastReq *service.OnboardTenantRequest
	err     error
}

func (f *fakeOnboardingServicer) OnboardTenant(_ context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
	f.lastReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &service.OnboardTenantResult{
		Tenant: &tenant.TenantInfo{ID: req.ID, Name: req.Name, IsolationType: req.IsolationType},
		Admin: service.TenantAdminCredential{
			UserID:     7,
			Username:   req.AdminUsername,
			CertPEM:    []byte("admin-cert-pem"),
			Serial:     "admin-serial",
			Thumbprint: "admin-thumb",
		},
	}, nil
}

func startOnboardingServer(t *testing.T, svc *fakeOnboardingServicer) (*Transport, func()) {
	t.Helper()
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, nil, nil, grpcpkg.WithRegisterTenantOnboarding(svc))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	tr, cleanup := connectTenantCRUDTransport(t, lis.Addr().String())
	return tr, func() { cleanup(); srv.Stop() }
}

func TestGRPCCreateTenant_AdminFieldsRoundTrip(t *testing.T) {
	svc := &fakeOnboardingServicer{}
	tr, stop := startOnboardingServer(t, svc)
	defer stop()

	resp, err := tr.CreateTenant(context.Background(), &transport.CreateTenantRequest{
		ID:              "acme",
		Name:            "Acme Corp",
		IsolationType:   transport.TenantIsolationBarrier,
		AdminUsername:   "admin",
		AdminCSRPEM:     "admin-csr-pem",
		AdminCertPEM:    "admin-cert-pem-in",
		AdminChainPEM:   "admin-chain-pem",
		TrustAnchorsPEM: "anchors-pem",
	})
	if err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if svc.lastReq == nil {
		t.Fatal("server received no request")
	}
	if svc.lastReq.AdminUsername != "admin" || string(svc.lastReq.AdminCSRPEM) != "admin-csr-pem" ||
		string(svc.lastReq.AdminCertPEM) != "admin-cert-pem-in" || string(svc.lastReq.AdminChainPEM) != "admin-chain-pem" ||
		string(svc.lastReq.TrustAnchorsPEM) != "anchors-pem" {
		t.Errorf("server received %+v", svc.lastReq)
	}
	if resp.Admin.UserID != 7 || resp.Admin.Username != "admin" || resp.Admin.CertPEM != "admin-cert-pem" ||
		resp.Admin.Serial != "admin-serial" || resp.Admin.Thumbprint != "admin-thumb" {
		t.Errorf("Admin = %+v", resp.Admin)
	}
	if resp.Admin.AwaitsBarrierInit {
		t.Error("AwaitsBarrierInit = true, want false")
	}
}

func TestGRPCCreateTenant_OnboardingServiceError(t *testing.T) {
	svc := &fakeOnboardingServicer{err: errAdminUsernameRequired}
	tr, stop := startOnboardingServer(t, svc)
	defer stop()

	_, err := tr.CreateTenant(context.Background(), &transport.CreateTenantRequest{ID: "acme", Name: "Acme"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

type adminUsernameRequiredError struct{}

func (adminUsernameRequiredError) Error() string { return "admin_username is required" }

var errAdminUsernameRequired = adminUsernameRequiredError{}
