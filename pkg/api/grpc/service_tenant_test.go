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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package grpc

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// ---------------------------------------------------------------------------
// mockTenantService is a table-driven fake TenantServicer for gRPC tests.
// ---------------------------------------------------------------------------

type mockTenantService struct {
	tenant.TenantServicer
	createFn         func(ctx context.Context, id, name string, iso tenant.IsolationType) (*tenant.TenantInfo, error)
	getFn            func(ctx context.Context, id string) (*tenant.TenantInfo, error)
	listFn           func(ctx context.Context) ([]tenant.TenantInfo, error)
	updateFn         func(ctx context.Context, id string, p tenant.TenantPatch) (*tenant.TenantInfo, error)
	deleteFn         func(ctx context.Context, id string) error
	updateQuotasFn   func(ctx context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error)
	quotasFn         func(ctx context.Context, id string) (*quota.Quotas, error)
	barrierInitFn    func(ctx context.Context, id string, passphrase []byte, threshold, total int) error
	barrierUnsealFn  func(ctx context.Context, id string, share []byte) error
	barrierSealFn    func(ctx context.Context, id string) error
	barrierStatusFn  func(ctx context.Context, id string) (*tenant.TenantBarrierStatus, error)
	signedBeginFn    func(ctx context.Context, req *tenant.TenantBarrierInitBeginRequest) (*tenant.TenantBarrierInitBeginResult, error)
	signedCompleteFn func(ctx context.Context, req *tenant.TenantBarrierInitCompleteRequest) (*tenant.TenantBarrierInitResult, error)
}

var _ tenant.TenantServicer = (*mockTenantService)(nil)

func newMockTenantService() *mockTenantService {
	return &mockTenantService{}
}

func (m *mockTenantService) CreateTenant(ctx context.Context, id, name string, iso tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	if m.createFn != nil {
		return m.createFn(ctx, id, name, iso)
	}
	return &tenant.TenantInfo{ID: id, Name: name, IsolationType: iso, CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil
}

func (m *mockTenantService) GetTenant(ctx context.Context, id string) (*tenant.TenantInfo, error) {
	if m.getFn != nil {
		return m.getFn(ctx, id)
	}
	return &tenant.TenantInfo{ID: id, Name: "test-tenant", IsolationType: tenant.IsolationBarrier, CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil
}

func (m *mockTenantService) ListDeletedTenants(_ context.Context, _ string, _ int) (*tenant.DeletedTenantsPage, error) {
	return &tenant.DeletedTenantsPage{}, nil
}

func (m *mockTenantService) ReconcileDeletedTenants(_ context.Context) (*tenant.ReconcileReport, error) {
	return &tenant.ReconcileReport{}, nil
}

func (m *mockTenantService) ListTenants(ctx context.Context) ([]tenant.TenantInfo, error) {
	if m.listFn != nil {
		return m.listFn(ctx)
	}
	return []tenant.TenantInfo{
		{ID: "t1", Name: "tenant-one", IsolationType: tenant.IsolationBarrier, CreatedAt: time.Now(), UpdatedAt: time.Now()},
	}, nil
}

func (m *mockTenantService) UpdateTenant(ctx context.Context, id string, p tenant.TenantPatch) (*tenant.TenantInfo, error) {
	if m.updateFn != nil {
		return m.updateFn(ctx, id, p)
	}
	return &tenant.TenantInfo{ID: id, Name: p.Name, IsolationType: p.IsolationType, CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil
}

// UndoCreateTenant undoes a create the way this double deletes one.
func (m *mockTenantService) UndoCreateTenant(ctx context.Context, tenantID string) error {
	return m.DeleteTenant(ctx, tenantID)
}

func (m *mockTenantService) DeleteTenant(ctx context.Context, id string) error {
	if m.deleteFn != nil {
		return m.deleteFn(ctx, id)
	}
	return nil
}

func (m *mockTenantService) UpdateQuotas(ctx context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error) {
	if m.updateQuotasFn != nil {
		return m.updateQuotasFn(ctx, id, q)
	}
	return &tenant.TenantInfo{ID: id, Name: "test", Quotas: q, CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil
}

func (m *mockTenantService) UpdateEntitlements(ctx context.Context, id string, e *quota.Entitlements) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: id, Entitlements: e}, nil
}

func (m *mockTenantService) Quotas(ctx context.Context, id string) (*quota.Quotas, error) {
	if m.quotasFn != nil {
		return m.quotasFn(ctx, id)
	}
	return &quota.Quotas{}, nil
}

func (m *mockTenantService) TenantBarrierInit(ctx context.Context, id string, passphrase []byte, threshold, total int) (*tenant.TenantBarrierInitResult, error) {
	if m.barrierInitFn != nil {
		return nil, m.barrierInitFn(ctx, id, passphrase, threshold, total)
	}
	return nil, nil
}

func (m *mockTenantService) TenantBarrierInitWithStrategy(ctx context.Context, id string, passphrase []byte, threshold, total int, _ seal.StrategyID, _ *tenant.TenantBarrierShamirRoster, _ ...tenant.TenantBarrierInitOption) (*tenant.TenantBarrierInitResult, error) {
	return m.TenantBarrierInit(ctx, id, passphrase, threshold, total)
}

func (m *mockTenantService) TenantBarrierInitBegin(ctx context.Context, req *tenant.TenantBarrierInitBeginRequest) (*tenant.TenantBarrierInitBeginResult, error) {
	if m.signedBeginFn != nil {
		return m.signedBeginFn(ctx, req)
	}
	return &tenant.TenantBarrierInitBeginResult{TenantID: req.TenantID, Strategy: string(req.Strategy), Reference: []byte("ref"), Statement: []byte("statement")}, nil
}

func (m *mockTenantService) TenantBarrierInitComplete(ctx context.Context, req *tenant.TenantBarrierInitCompleteRequest) (*tenant.TenantBarrierInitResult, error) {
	if m.signedCompleteFn != nil {
		return m.signedCompleteFn(ctx, req)
	}
	return &tenant.TenantBarrierInitResult{TenantID: req.TenantID}, nil
}

func (m *mockTenantService) IncrementQuotaUsage(_ context.Context, _ string, _ quota.Resource, _ int64) (*tenant.TenantInfo, error) {
	return nil, nil
}

func (m *mockTenantService) DecrementQuotaUsage(_ context.Context, _ string, _ quota.Resource, _ int64) (*tenant.TenantInfo, error) {
	return nil, nil
}

func (m *mockTenantService) GetQuotaUsage(_ context.Context, _ string, _ quota.Resource) (int64, error) {
	return 0, nil
}

func (m *mockTenantService) TenantBarrierUnseal(ctx context.Context, id string, share []byte) error {
	if m.barrierUnsealFn != nil {
		return m.barrierUnsealFn(ctx, id, share)
	}
	return nil
}

func (m *mockTenantService) TenantBarrierSeal(ctx context.Context, id string) error {
	if m.barrierSealFn != nil {
		return m.barrierSealFn(ctx, id)
	}
	return nil
}

func (m *mockTenantService) TenantBarrierStatus(ctx context.Context, id string) (*tenant.TenantBarrierStatus, error) {
	if m.barrierStatusFn != nil {
		return m.barrierStatusFn(ctx, id)
	}
	return &tenant.TenantBarrierStatus{TenantID: id, Sealed: true, Initialized: false}, nil
}
func (m *mockTenantService) TenantBarrierOfficerRegister(_ context.Context, _ string, _ *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	return &ceremony.RegisterOfficerResult{}, nil
}
func (m *mockTenantService) TenantBarrierOfficerList(_ context.Context, _ string) ([]*ceremony.OfficerStatus, error) {
	return nil, nil
}
func (m *mockTenantService) TenantBarrierShareClaimBegin(_ context.Context, _, _, _ string) (*ceremony.ChallengeResponse, error) {
	return &ceremony.ChallengeResponse{}, nil
}
func (m *mockTenantService) TenantBarrierShareClaimComplete(_ context.Context, _, _, _ string, _ []byte, _ string) (*ceremony.ShareClaimResult, error) {
	return &ceremony.ShareClaimResult{}, nil
}

// ---------------------------------------------------------------------------
// TenantCreate
// ---------------------------------------------------------------------------

func TestGRPC_TenantCreate_NilService(t *testing.T) {
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := client.TenantCreate(context.Background(), &pb.TenantCreateRequest{
		Id:   "acme",
		Name: "ACME Corp",
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Unimplemented {
		t.Fatalf("expected Unimplemented, got %s", st.Code())
	}
}

func TestGRPC_TenantCreate_Success(t *testing.T) {
	onboarding := &fakeTenantOnboarding{
		result: &service.OnboardTenantResult{
			Tenant: &tenant.TenantInfo{ID: "acme", Name: "ACME Corp"},
			Admin:  service.TenantAdminCredential{UserID: 1, Username: "admin", Serial: "S1"},
		},
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantOnboarding(onboarding))
	defer cleanup()

	resp, err := client.TenantCreate(context.Background(), &pb.TenantCreateRequest{
		Id:            "acme",
		Name:          "ACME Corp",
		IsolationType: "barrier",
		AdminUsername: "admin",
		AdminCsrPem:   "csr-pem",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetTenant().GetId() != "acme" {
		t.Errorf("expected tenant id 'acme', got %q", resp.GetTenant().GetId())
	}
	if resp.GetTenant().GetName() != "ACME Corp" {
		t.Errorf("expected tenant name 'ACME Corp', got %q", resp.GetTenant().GetName())
	}
	if resp.GetAdmin().GetUsername() != "admin" {
		t.Errorf("expected admin username 'admin', got %q", resp.GetAdmin().GetUsername())
	}
	if resp.GetAdmin().GetSerial() != "S1" {
		t.Errorf("expected admin serial 'S1', got %q", resp.GetAdmin().GetSerial())
	}
	if onboarding.gotReq.AdminUsername != "admin" || string(onboarding.gotReq.AdminCSRPEM) != "csr-pem" {
		t.Errorf("OnboardTenant request = %+v, admin fields not forwarded", onboarding.gotReq)
	}
}

// TestGRPC_TenantCreate_SO proves the SO's fields reach OnboardTenant and the
// SO's credential is answered beside the admin's (go-qrdb#1042).
func TestGRPC_TenantCreate_SO(t *testing.T) {
	onboarding := &fakeTenantOnboarding{
		result: &service.OnboardTenantResult{
			Tenant: &tenant.TenantInfo{ID: "acme", Name: "ACME Corp"},
			Admin:  service.TenantAdminCredential{UserID: 1, Username: "admin"},
			SO:     &service.TenantAdminCredential{UserID: 2, Username: "so", CertPEM: []byte("so-cert"), Serial: "S2", Thumbprint: "tp"},
		},
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantOnboarding(onboarding))
	defer cleanup()

	resp, err := client.TenantCreate(context.Background(), &pb.TenantCreateRequest{
		Id: "acme", Name: "ACME Corp", AdminUsername: "admin", AdminCsrPem: "csr-pem",
		SoUsername: "so", SoCsrPem: "so-csr", SoChainPem: "so-chain", SoPin: "so-pin",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	so := resp.GetSo()
	if so.GetUserId() != 2 || so.GetUsername() != "so" || so.GetCertPem() != "so-cert" || so.GetSerial() != "S2" || so.GetThumbprint() != "tp" {
		t.Errorf("SO credential = %+v, want so's", so)
	}
	got := onboarding.gotReq
	if got.SOUsername != "so" || string(got.SOCSRPEM) != "so-csr" || string(got.SOChainPEM) != "so-chain" || string(got.SOPIN) != "so-pin" || len(got.SOCertPEM) != 0 {
		t.Errorf("OnboardTenant request = %+v, SO fields not forwarded", got)
	}
}

// TestGRPC_TenantCreate_NoSO proves a tenant created without an SO answers none.
func TestGRPC_TenantCreate_NoSO(t *testing.T) {
	onboarding := &fakeTenantOnboarding{
		result: &service.OnboardTenantResult{
			Tenant: &tenant.TenantInfo{ID: "acme", Name: "ACME Corp"},
			Admin:  service.TenantAdminCredential{UserID: 1, Username: "admin"},
		},
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantOnboarding(onboarding))
	defer cleanup()

	resp, err := client.TenantCreate(context.Background(), &pb.TenantCreateRequest{
		Id: "acme", Name: "ACME Corp", AdminUsername: "admin", AdminCsrPem: "csr-pem",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetSo() != nil {
		t.Errorf("SO credential = %+v, want none", resp.GetSo())
	}
	if onboarding.gotReq.SOUsername != "" || len(onboarding.gotReq.SOPIN) != 0 {
		t.Errorf("OnboardTenant request = %+v, want no SO", onboarding.gotReq)
	}
}

func TestGRPC_TenantCreate_AlreadyExists(t *testing.T) {
	onboarding := &fakeTenantOnboarding{err: tenant.ErrTenantAlreadyExists}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantOnboarding(onboarding))
	defer cleanup()

	_, err := client.TenantCreate(context.Background(), &pb.TenantCreateRequest{
		Id: "dup", Name: "Dup", AdminUsername: "admin", AdminCsrPem: "csr-pem",
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists, got %s", st.Code())
	}
}

func TestGRPC_TenantCreate_StoreError(t *testing.T) {
	onboarding := &fakeTenantOnboarding{err: &tenant.StoreError{Op: "put", Err: errors.New("disk full")}}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantOnboarding(onboarding))
	defer cleanup()

	_, err := client.TenantCreate(context.Background(), &pb.TenantCreateRequest{
		Id: "t1", Name: "T1", AdminUsername: "admin", AdminCsrPem: "csr-pem",
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Internal {
		t.Fatalf("expected Internal, got %s", st.Code())
	}
}

// TestGRPC_TenantCreate_FieldError pins the service-layer field validation
// (admin_username required) as InvalidArgument, now that a tenant is never
// created without its first admin's identity.
func TestGRPC_TenantCreate_FieldError(t *testing.T) {
	onboarding := &fakeTenantOnboarding{err: &service.TenantOnboardingFieldError{Field: "admin_username"}}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantOnboarding(onboarding))
	defer cleanup()

	_, err := client.TenantCreate(context.Background(), &pb.TenantCreateRequest{Id: "t1", Name: "T1"})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %s", st.Code())
	}
}

// ---------------------------------------------------------------------------
// TenantGet
// ---------------------------------------------------------------------------

func TestGRPC_TenantGet_NilService(t *testing.T) {
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := client.TenantGet(context.Background(), &pb.TenantGetRequest{Id: "acme"})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Unimplemented {
		t.Fatalf("expected Unimplemented, got %s", st.Code())
	}
}

func TestGRPC_TenantGet_Success(t *testing.T) {
	svc := newMockTenantService()
	svc.getFn = func(_ context.Context, id string) (*tenant.TenantInfo, error) {
		return &tenant.TenantInfo{
			ID:            id,
			Name:          "ACME Corp",
			IsolationType: tenant.IsolationBarrier,
			CreatedAt:     time.Now(),
			UpdatedAt:     time.Now(),
		}, nil
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	resp, err := client.TenantGet(context.Background(), &pb.TenantGetRequest{Id: "acme"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetId() != "acme" {
		t.Errorf("expected id 'acme', got %q", resp.GetId())
	}
	if resp.GetName() != "ACME Corp" {
		t.Errorf("expected name 'ACME Corp', got %q", resp.GetName())
	}
}

func TestGRPC_TenantGet_NotFound(t *testing.T) {
	svc := newMockTenantService()
	svc.getFn = func(_ context.Context, _ string) (*tenant.TenantInfo, error) {
		return nil, tenant.ErrTenantNotFound
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	_, err := client.TenantGet(context.Background(), &pb.TenantGetRequest{Id: "missing"})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.NotFound {
		t.Fatalf("expected NotFound, got %s", st.Code())
	}
}

// ---------------------------------------------------------------------------
// TenantList
// ---------------------------------------------------------------------------

func TestGRPC_TenantList_NilService(t *testing.T) {
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := client.TenantList(context.Background(), &pb.TenantListRequest{})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Unimplemented {
		t.Fatalf("expected Unimplemented, got %s", st.Code())
	}
}

func TestGRPC_TenantList_Success(t *testing.T) {
	svc := newMockTenantService()
	svc.listFn = func(_ context.Context) ([]tenant.TenantInfo, error) {
		return []tenant.TenantInfo{
			{ID: "t1", Name: "Tenant One", IsolationType: tenant.IsolationBarrier, CreatedAt: time.Now(), UpdatedAt: time.Now()},
			{ID: "t2", Name: "Tenant Two", IsolationType: tenant.IsolationPrefix, CreatedAt: time.Now(), UpdatedAt: time.Now()},
		}, nil
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	resp, err := client.TenantList(context.Background(), &pb.TenantListRequest{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(resp.GetTenants()) != 2 {
		t.Fatalf("expected 2 tenants, got %d", len(resp.GetTenants()))
	}
	if resp.GetTenants()[0].GetId() != "t1" {
		t.Errorf("expected first tenant id 't1', got %q", resp.GetTenants()[0].GetId())
	}
}

func TestTenantList_StatusFilter(t *testing.T) {
	svc := newMockTenantService()
	svc.listFn = func(_ context.Context) ([]tenant.TenantInfo, error) {
		return []tenant.TenantInfo{
			{ID: "t-active", Status: tenant.StatusActive},
			{ID: "t-suspended", Status: tenant.StatusSuspended},
		}, nil
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	resp, err := client.TenantList(context.Background(), &pb.TenantListRequest{Status: "suspended"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(resp.GetTenants()) != 1 || resp.GetTenants()[0].GetId() != "t-suspended" {
		t.Fatalf("tenants = %v, want only t-suspended", resp.GetTenants())
	}

	_, err = client.TenantList(context.Background(), &pb.TenantListRequest{Status: "deleted"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v (%v), want InvalidArgument", status.Code(err), err)
	}
}

func TestGRPC_TenantList_StoreError(t *testing.T) {
	svc := newMockTenantService()
	svc.listFn = func(_ context.Context) ([]tenant.TenantInfo, error) {
		return nil, &tenant.StoreError{Op: "list", Err: errors.New("io error")}
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	_, err := client.TenantList(context.Background(), &pb.TenantListRequest{})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Internal {
		t.Fatalf("expected Internal, got %s", st.Code())
	}
}

// ---------------------------------------------------------------------------
// TenantUpdate
// ---------------------------------------------------------------------------

func TestGRPC_TenantUpdate_NilService(t *testing.T) {
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := client.TenantUpdate(context.Background(), &pb.TenantUpdateRequest{Id: "acme", Name: "New Name"})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Unimplemented {
		t.Fatalf("expected Unimplemented, got %s", st.Code())
	}
}

func TestGRPC_TenantUpdate_Success(t *testing.T) {
	svc := newMockTenantService()
	svc.updateFn = func(_ context.Context, id string, p tenant.TenantPatch) (*tenant.TenantInfo, error) {
		return &tenant.TenantInfo{ID: id, Name: p.Name, IsolationType: tenant.IsolationBarrier, CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	resp, err := client.TenantUpdate(context.Background(), &pb.TenantUpdateRequest{
		Id:   "acme",
		Name: "ACME Updated",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetName() != "ACME Updated" {
		t.Errorf("expected name 'ACME Updated', got %q", resp.GetName())
	}
}

func TestGRPC_TenantUpdate_HasData(t *testing.T) {
	svc := newMockTenantService()
	svc.updateFn = func(_ context.Context, _ string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
		return nil, tenant.ErrTenantHasData
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	_, err := client.TenantUpdate(context.Background(), &pb.TenantUpdateRequest{
		Id:            "acme",
		IsolationType: "prefix",
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %s", st.Code())
	}
}

func TestGRPC_TenantUpdate_NotFound(t *testing.T) {
	svc := newMockTenantService()
	svc.updateFn = func(_ context.Context, _ string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
		return nil, tenant.ErrTenantNotFound
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	_, err := client.TenantUpdate(context.Background(), &pb.TenantUpdateRequest{Id: "missing", Name: "x"})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.NotFound {
		t.Fatalf("expected NotFound, got %s", st.Code())
	}
}

// ---------------------------------------------------------------------------
// TenantDelete
// ---------------------------------------------------------------------------

func TestGRPC_TenantDelete_NilService(t *testing.T) {
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := client.TenantDelete(context.Background(), &pb.TenantDeleteRequest{Id: "acme"})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Unimplemented {
		t.Fatalf("expected Unimplemented, got %s", st.Code())
	}
}

func TestGRPC_TenantDelete_Success(t *testing.T) {
	svc := newMockTenantService()
	called := false
	svc.deleteFn = func(_ context.Context, id string) error {
		called = true
		if id != "acme" {
			t.Errorf("expected id 'acme', got %q", id)
		}
		return nil
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	_, err := client.TenantDelete(context.Background(), &pb.TenantDeleteRequest{Id: "acme"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Error("expected DeleteTenant to be called")
	}
}

func TestGRPC_TenantDelete_NotFound(t *testing.T) {
	svc := newMockTenantService()
	svc.deleteFn = func(_ context.Context, _ string) error {
		return tenant.ErrTenantNotFound
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	_, err := client.TenantDelete(context.Background(), &pb.TenantDeleteRequest{Id: "missing"})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.NotFound {
		t.Fatalf("expected NotFound, got %s", st.Code())
	}
}

// ---------------------------------------------------------------------------
// TenantUpdateQuotas
// ---------------------------------------------------------------------------

func TestGRPC_TenantUpdateQuotas_NilService(t *testing.T) {
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := client.TenantUpdateQuotas(context.Background(), &pb.TenantUpdateQuotasRequest{
		Id:     "acme",
		Quotas: &pb.TenantQuotas{MaxDatabases: 10},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Unimplemented {
		t.Fatalf("expected Unimplemented, got %s", st.Code())
	}
}

func TestGRPC_TenantUpdateQuotas_NilQuotas(t *testing.T) {
	svc := newMockTenantService()
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	_, err := client.TenantUpdateQuotas(context.Background(), &pb.TenantUpdateQuotasRequest{
		Id:     "acme",
		Quotas: nil,
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %s", st.Code())
	}
}

func TestGRPC_TenantUpdateQuotas_Success(t *testing.T) {
	svc := newMockTenantService()
	svc.updateQuotasFn = func(_ context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error) {
		return &tenant.TenantInfo{
			ID:        id,
			Name:      "ACME Corp",
			Quotas:    q,
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
		}, nil
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	resp, err := client.TenantUpdateQuotas(context.Background(), &pb.TenantUpdateQuotasRequest{
		Id: "acme",
		Quotas: &pb.TenantQuotas{
			MaxDatabases:       5,
			MaxKeys:            1000,
			MaxSqliteDatabases: 3,
			MaxAbacPolicies:    6,
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetId() != "acme" {
		t.Errorf("expected id 'acme', got %q", resp.GetId())
	}
	if resp.GetQuotas() == nil {
		t.Fatal("expected non-nil quotas in response")
	}
	if resp.GetQuotas().GetMaxDatabases() != 5 {
		t.Errorf("expected MaxDatabases 5, got %d", resp.GetQuotas().GetMaxDatabases())
	}
	if resp.GetQuotas().GetMaxSqliteDatabases() != 3 {
		t.Errorf("expected MaxSqliteDatabases 3, got %d", resp.GetQuotas().GetMaxSqliteDatabases())
	}
	if resp.GetQuotas().GetMaxAbacPolicies() != 6 {
		t.Errorf("expected MaxAbacPolicies 6, got %d", resp.GetQuotas().GetMaxAbacPolicies())
	}
}

// TestGRPC_TenantUpdateEntitlements_SQLiteVFS proves the sqlite-vfs
// entitlement crosses the gRPC boundary both ways: the request's
// allow_sqlite_vfs reaches the service, and the echoed tenant carries it back.
func TestGRPC_TenantUpdateEntitlements_SQLiteVFS(t *testing.T) {
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(newMockTenantService()))
	defer cleanup()

	resp, err := client.TenantUpdateEntitlements(context.Background(), &pb.TenantUpdateEntitlementsRequest{
		Id:           "acme",
		Entitlements: &pb.TenantEntitlements{AllowSqliteVfs: true, AllowDedicatedWal: true},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !resp.GetEntitlements().GetAllowSqliteVfs() {
		t.Errorf("expected AllowSqliteVfs true, got %+v", resp.GetEntitlements())
	}
	if !resp.GetEntitlements().GetAllowDedicatedWal() {
		t.Errorf("expected AllowDedicatedWal true, got %+v", resp.GetEntitlements())
	}
}

// TestGRPC_TenantRegistration_SetThenGet sets acme's registration mode and
// reads it back, against a real tenant store and registration service.
func TestGRPC_TenantRegistration_SetThenGet(t *testing.T) {
	tenants := authtest.NewTenants(t, tenantid.System, "acme")
	reg := service.NewRegistrationService(service.RegistrationDeps{NodeDefault: tenant.RegistrationModeOpen})
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(tenants), WithRegistration(reg))
	defer cleanup()
	ctx := context.Background()

	got, err := client.TenantGetRegistration(ctx, &pb.TenantGetRegistrationRequest{Id: "acme"})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.GetMode() != string(tenant.RegistrationModeInherit) || got.GetEffective() != string(tenant.RegistrationModeOpen) {
		t.Fatalf("initial = %v, want inherit/open (node default open)", got)
	}
	got, err = client.TenantSetRegistration(ctx, &pb.TenantSetRegistrationRequest{Id: "acme", Mode: string(tenant.RegistrationModeInviteOnly)})
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	if got.GetTenantId() != "acme" || got.GetMode() != string(tenant.RegistrationModeInviteOnly) || got.GetEffective() != string(tenant.RegistrationModeInviteOnly) {
		t.Fatalf("after set = %v, want acme invite_only/invite_only", got)
	}
	if _, err := client.TenantSetRegistration(ctx, &pb.TenantSetRegistrationRequest{Id: "acme"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("set with no mode = %v, want InvalidArgument", err)
	}
	// The system tenant is always invite_only, whatever is asked.
	_, setErr := client.TenantSetRegistration(ctx, &pb.TenantSetRegistrationRequest{Id: tenantid.System, Mode: string(tenant.RegistrationModeOpen)})
	sys, err := client.TenantGetRegistration(ctx, &pb.TenantGetRegistrationRequest{Id: tenantid.System})
	if err != nil || sys.GetEffective() != string(tenant.RegistrationModeInviteOnly) {
		t.Fatalf("system tenant effective after set open (set err %v) = %v (%v), want invite_only", setErr, sys, err)
	}
}

func TestGRPC_TenantUpdateQuotas_NotFound(t *testing.T) {
	svc := newMockTenantService()
	svc.updateQuotasFn = func(_ context.Context, _ string, _ *quota.Quotas) (*tenant.TenantInfo, error) {
		return nil, tenant.ErrTenantNotFound
	}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantService(svc))
	defer cleanup()

	_, err := client.TenantUpdateQuotas(context.Background(), &pb.TenantUpdateQuotasRequest{
		Id:     "missing",
		Quotas: &pb.TenantQuotas{MaxDatabases: 1},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.NotFound {
		t.Fatalf("expected NotFound, got %s", st.Code())
	}
}

// ---------------------------------------------------------------------------
// mapServiceError
// ---------------------------------------------------------------------------

func TestMapTenantError_SentinelErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"empty id", tenant.ErrEmptyTenantID, codes.InvalidArgument},
		{"empty name", tenant.ErrEmptyTenantName, codes.InvalidArgument},
		{"empty share", tenant.ErrEmptyShare, codes.InvalidArgument},
		{"system tenant prefix", tenant.ErrSystemTenantMustBePrefix, codes.InvalidArgument},
		{"invalid strategy", &tenant.InvalidStrategyError{Strategy: "bogus"}, codes.InvalidArgument},
		{"tenant scope denied", &tenant.TenantScopeError{CallerTenantID: "a", TargetTenantID: "b", Op: "seal"}, codes.PermissionDenied},
		{"nil quotas", tenant.ErrNilQuotas, codes.InvalidArgument},
		{"barrier isolation unavailable", tenant.ErrBarrierIsolationUnavailable, codes.FailedPrecondition},
		{"barrier not enabled", tenant.ErrBarrierNotEnabled, codes.FailedPrecondition},
		{"no volume pool for a barrier", seal.ErrPoolNotConfigured, codes.FailedPrecondition},
		{"no volume pool resolves, cause kept", &seal.PoolsUnresolvedError{Pools: []string{"a"}, Err: &volume.PoolUnavailableError{Pool: "a"}}, codes.FailedPrecondition},
		{"no volume pool resolves, sealed cause kept", &seal.PoolsUnresolvedError{Pools: []string{"a", "b"}, Err: errors.Join(&volume.PoolUnavailableError{Pool: "a", Err: seal.ErrSealed}, &volume.PoolUnavailableError{Pool: "b", Err: seal.ErrUnsealFailed})}, codes.FailedPrecondition},
		{"selected pool unavailable, cause redacted", &seal.PlacementPoolUnavailableError{Pool: "a", NodeID: "n1", Err: &volume.PoolUnavailableError{Pool: "a", NodeID: "n1", Err: errors.New("stat /srv/a")}}, codes.Unavailable},
		{"already exists", tenant.ErrTenantAlreadyExists, codes.AlreadyExists},
		{"has data", tenant.ErrTenantHasData, codes.FailedPrecondition},
		{"not found", tenant.ErrTenantNotFound, codes.NotFound},
		{"invalid id", &tenant.InvalidTenantIDError{TenantID: "bad!", Reason: "special chars"}, codes.InvalidArgument},
		{"id is not a trust domain", &tenant.TenantTrustDomainError{TenantID: "Acme", Err: errors.New("invalid")}, codes.InvalidArgument},
		{"id is the cluster trust domain", &tenant.TenantTrustDomainError{TenantID: "qrdb.cluster", Err: tenant.ErrTenantIDIsClusterTrustDomain}, codes.InvalidArgument},
		{"store error", &tenant.StoreError{Op: "get", Err: errors.New("io")}, codes.Internal},
		{"barrier error", &tenant.BarrierError{TenantID: "t1", Op: "init", Err: errors.New("key missing")}, codes.Internal},
		{"unknown error", errors.New("something else"), codes.Internal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := mapServiceError(tc.err)
			st, ok := status.FromError(got)
			if !ok {
				t.Fatalf("expected gRPC status error, got %T", got)
			}
			if st.Code() != tc.want {
				t.Errorf("expected %s, got %s", tc.want, st.Code())
			}
		})
	}
}

// ---------------------------------------------------------------------------
// tenantToProto / quotaToProto helpers
// ---------------------------------------------------------------------------

func TestTenantToProto_NilInfo(t *testing.T) {
	if got := tenantToProto(nil); got != nil {
		t.Errorf("expected nil for nil input, got %v", got)
	}
}

func TestTenantToProto_WithQuotas(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	info := &tenant.TenantInfo{
		ID:            "t1",
		Name:          "Test",
		IsolationType: tenant.IsolationBarrier,
		Quotas:        &quota.Quotas{MaxDatabases: 10, MaxKeys: 500},
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	got := tenantToProto(info)
	if got == nil {
		t.Fatal("expected non-nil response")
	}
	if got.GetId() != "t1" {
		t.Errorf("expected id 't1', got %q", got.GetId())
	}
	if got.GetName() != "Test" {
		t.Errorf("expected name 'Test', got %q", got.GetName())
	}
	if got.GetIsolationType() != "barrier" {
		t.Errorf("expected isolation_type 'barrier', got %q", got.GetIsolationType())
	}
	if got.GetQuotas() == nil {
		t.Fatal("expected non-nil quotas")
	}
	if got.GetQuotas().GetMaxDatabases() != 10 {
		t.Errorf("expected MaxDatabases 10, got %d", got.GetQuotas().GetMaxDatabases())
	}
}

func TestTenantToProto_DefaultIsolationType(t *testing.T) {
	info := &tenant.TenantInfo{
		ID:        "t2",
		Name:      "No Isolation",
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	got := tenantToProto(info)
	if got.GetIsolationType() != "prefix" {
		t.Errorf("expected default isolation_type 'prefix', got %q", got.GetIsolationType())
	}
}

func TestQuotaToProto_Nil(t *testing.T) {
	if got := quotaToProto(nil); got != nil {
		t.Errorf("expected nil for nil input, got %v", got)
	}
}

func TestQuotaToProto_AllFields(t *testing.T) {
	q := &quota.Quotas{
		MaxDatabases:    1,
		MaxRaftGroups:   2,
		MaxCollections:  3,
		MaxKeys:         4,
		MaxStorageBytes: 5,
		MaxUsers:        6,
		MaxRoles:        7,
		MaxCertificates: 8,
		MaxBackups:      9,
		MaxVectorDims:   10,
		MaxTSMetrics:    11,

		MaxSQLiteDatabases: 12,
	}
	got := quotaToProto(q)
	if got.GetMaxSqliteDatabases() != 12 {
		t.Errorf("MaxSqliteDatabases: expected 12, got %d", got.GetMaxSqliteDatabases())
	}
	if e := entitlementsToProto(&quota.Entitlements{AllowSQLiteVFS: true}); !e.GetAllowSqliteVfs() {
		t.Errorf("AllowSqliteVfs: expected true, got %+v", e)
	}
	if got == nil {
		t.Fatal("expected non-nil result")
	}
	if got.GetMaxDatabases() != 1 {
		t.Errorf("MaxDatabases: expected 1, got %d", got.GetMaxDatabases())
	}
	if got.GetMaxTsMetrics() != 11 {
		t.Errorf("MaxTsMetrics: expected 11, got %d", got.GetMaxTsMetrics())
	}
}

func (m *mockTenantService) CheckBarrierMode(_ context.Context, _ string, _ seal.StrategyID) error {
	return nil
}
