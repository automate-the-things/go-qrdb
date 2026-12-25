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

package quic

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ---------------------------------------------------------------------------
// handleTenantCreate
// ---------------------------------------------------------------------------

func TestHandleTenantCreate_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := proto.Marshal(&pb.TenantCreateRequest{Id: "acme", Name: "ACME"})

	_, err := srv.handleTenantCreate(context.Background(), payload)
	if err == nil {
		t.Fatal("expected ServiceNotConfiguredError, got nil")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleTenantCreate_Success(t *testing.T) {
	svc := &mockTenantService{
		createFn: func(_ context.Context, id, name string, iso tenant.IsolationType) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{
				ID:            id,
				Name:          name,
				IsolationType: iso,
				CreatedAt:     time.Now(),
				UpdatedAt:     time.Now(),
			}, nil
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{},
		WithTenantService(svc), WithTenantOnboarding(&fakeTenantOnboarding{tenants: svc}))

	payload, _ := proto.Marshal(&pb.TenantCreateRequest{
		Id:            "acme",
		Name:          "ACME Corp",
		IsolationType: "barrier",
	})
	resp, err := srv.handleTenantCreate(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var createResp pb.TenantCreateResponse
	if err := proto.Unmarshal(resp, &createResp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if createResp.GetTenant().GetId() != "acme" {
		t.Errorf("expected id 'acme', got %q", createResp.GetTenant().GetId())
	}
	if createResp.GetTenant().GetName() != "ACME Corp" {
		t.Errorf("expected name 'ACME Corp', got %q", createResp.GetTenant().GetName())
	}
}

// TestHandleTenantCreate_SO proves the SO's fields reach OnboardTenant and the
// SO's credential is answered (go-qrdb#1042); without an SO, none is.
func TestHandleTenantCreate_SO(t *testing.T) {
	for _, tc := range []struct {
		name string
		so   *service.TenantAdminCredential
		req  *pb.TenantCreateRequest
	}{
		{
			name: "with an SO",
			so:   &service.TenantAdminCredential{UserID: 2, Username: "so", CertPEM: []byte("so-cert"), Thumbprint: "tp"},
			req:  &pb.TenantCreateRequest{Id: "acme", Name: "ACME", SoUsername: "so", SoCertPem: "so-cert", SoChainPem: "so-chain", SoPin: "so-pin"},
		},
		{name: "without an SO", req: &pb.TenantCreateRequest{Id: "acme", Name: "ACME"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &mockTenantService{
				createFn: func(_ context.Context, id, name string, iso tenant.IsolationType) (*tenant.TenantInfo, error) {
					return &tenant.TenantInfo{ID: id, Name: name, IsolationType: iso}, nil
				},
			}
			onboarding := &fakeTenantOnboarding{tenants: svc, so: tc.so}
			srv := newTestServer(&mockKVService{}, &mockAdminService{},
				WithTenantService(svc), WithTenantOnboarding(onboarding))
			payload, _ := proto.Marshal(tc.req)
			resp, err := srv.handleTenantCreate(context.Background(), payload)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			var createResp pb.TenantCreateResponse
			if err := proto.Unmarshal(resp, &createResp); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			so := createResp.GetSo()
			if tc.so == nil {
				if so != nil {
					t.Fatalf("SO credential = %+v, want none", so)
				}
				return
			}
			if so.GetUserId() != 2 || so.GetUsername() != "so" || so.GetCertPem() != "so-cert" || so.GetThumbprint() != "tp" {
				t.Errorf("SO credential = %+v, want so's", so)
			}
			got := onboarding.gotReq
			if got.SOUsername != "so" || string(got.SOCertPEM) != "so-cert" || string(got.SOChainPEM) != "so-chain" || string(got.SOPIN) != "so-pin" {
				t.Errorf("OnboardTenant request = %+v, SO fields not forwarded", got)
			}
		})
	}
}

func TestHandleTenantCreate_ServiceError(t *testing.T) {
	svcErr := tenant.ErrTenantAlreadyExists
	svc := &mockTenantService{
		createFn: func(_ context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
			return nil, svcErr
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{},
		WithTenantService(svc), WithTenantOnboarding(&fakeTenantOnboarding{tenants: svc}))
	payload, _ := proto.Marshal(&pb.TenantCreateRequest{Id: "dup", Name: "Dup"})

	_, err := srv.handleTenantCreate(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, tenant.ErrTenantAlreadyExists) {
		t.Fatalf("expected ErrTenantAlreadyExists, got %v", err)
	}
}

func TestHandleTenantCreate_UnmarshalError(t *testing.T) {
	svc := &mockTenantService{}
	srv := newTestServer(&mockKVService{}, &mockAdminService{},
		WithTenantService(svc), WithTenantOnboarding(&fakeTenantOnboarding{tenants: svc}))

	_, err := srv.handleTenantCreate(context.Background(), []byte{0xff, 0xfe})
	if err == nil {
		t.Fatal("expected error")
	}
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("expected *UnmarshalError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantGet
// ---------------------------------------------------------------------------

func TestHandleTenantGet_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := proto.Marshal(&pb.TenantGetRequest{Id: "acme"})

	_, err := srv.handleTenantGet(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleTenantGet_Success(t *testing.T) {
	svc := &mockTenantService{
		getFn: func(_ context.Context, id string) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{
				ID:            id,
				Name:          "ACME Corp",
				IsolationType: tenant.IsolationBarrier,
				CreatedAt:     time.Now(),
				UpdatedAt:     time.Now(),
			}, nil
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	payload, _ := proto.Marshal(&pb.TenantGetRequest{Id: "acme"})
	resp, err := srv.handleTenantGet(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var tenantResp pb.TenantResponse
	if err := proto.Unmarshal(resp, &tenantResp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if tenantResp.GetId() != "acme" {
		t.Errorf("expected id 'acme', got %q", tenantResp.GetId())
	}
	if tenantResp.GetName() != "ACME Corp" {
		t.Errorf("expected name 'ACME Corp', got %q", tenantResp.GetName())
	}
}

func TestHandleTenantGet_NotFound(t *testing.T) {
	svc := &mockTenantService{
		getFn: func(_ context.Context, _ string) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrTenantNotFound
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))
	payload, _ := proto.Marshal(&pb.TenantGetRequest{Id: "missing"})

	_, err := srv.handleTenantGet(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("expected ErrTenantNotFound, got %v", err)
	}
}

func TestHandleTenantGet_UnmarshalError(t *testing.T) {
	svc := &mockTenantService{}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	_, err := srv.handleTenantGet(context.Background(), []byte{0xff, 0xfe})
	if err == nil {
		t.Fatal("expected error")
	}
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("expected *UnmarshalError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantList
// ---------------------------------------------------------------------------

func TestHandleTenantList_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})

	_, err := srv.handleTenantList(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleTenantList_Success(t *testing.T) {
	svc := &mockTenantService{
		listFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return []tenant.TenantInfo{
				{ID: "t1", Name: "Tenant One", IsolationType: tenant.IsolationBarrier, CreatedAt: time.Now(), UpdatedAt: time.Now()},
				{ID: "t2", Name: "Tenant Two", IsolationType: tenant.IsolationPrefix, CreatedAt: time.Now(), UpdatedAt: time.Now()},
			}, nil
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	resp, err := srv.handleTenantList(context.Background(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var listResp pb.TenantListResponse
	if err := proto.Unmarshal(resp, &listResp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(listResp.GetTenants()) != 2 {
		t.Fatalf("expected 2 tenants, got %d", len(listResp.GetTenants()))
	}
	if listResp.GetTenants()[0].GetId() != "t1" {
		t.Errorf("expected first id 't1', got %q", listResp.GetTenants()[0].GetId())
	}
}

func TestHandleTenantList_StatusFilter(t *testing.T) {
	svc := &mockTenantService{
		listFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return []tenant.TenantInfo{
				{ID: "t-active", Status: tenant.StatusActive},
				{ID: "t-suspended", Status: tenant.StatusSuspended},
			}, nil
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	payload, err := proto.Marshal(&pb.TenantListRequest{Status: "suspended"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp, err := srv.handleTenantList(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var listResp pb.TenantListResponse
	if err := proto.Unmarshal(resp, &listResp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(listResp.GetTenants()) != 1 || listResp.GetTenants()[0].GetId() != "t-suspended" {
		t.Fatalf("tenants = %v, want only t-suspended", listResp.GetTenants())
	}

	payload, err = proto.Marshal(&pb.TenantListRequest{Status: "deleted"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	_, err = srv.handleTenantList(context.Background(), payload)
	var ie *tenant.InvalidStatusError
	if !errors.As(err, &ie) || ie.Value != "deleted" {
		t.Fatalf("err = %T(%v), want *tenant.InvalidStatusError", err, err)
	}

	var ue *UnmarshalError
	if _, err = srv.handleTenantList(context.Background(), []byte{0xff}); !errors.As(err, &ue) {
		t.Fatalf("malformed payload err = %T(%v), want *UnmarshalError", err, err)
	}
}

func TestHandleTenantList_ServiceError(t *testing.T) {
	svcErr := &testError{msg: "list failed"}
	svc := &mockTenantService{
		listFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return nil, svcErr
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	_, err := srv.handleTenantList(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
	var te *testError
	if !errors.As(err, &te) {
		t.Fatalf("expected *testError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantUpdate
// ---------------------------------------------------------------------------

func TestHandleTenantUpdate_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := proto.Marshal(&pb.TenantUpdateRequest{Id: "acme", Name: "New Name"})

	_, err := srv.handleTenantUpdate(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleTenantUpdate_Success(t *testing.T) {
	svc := &mockTenantService{
		updateFn: func(_ context.Context, id string, p tenant.TenantPatch) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{
				ID:            id,
				Name:          p.Name,
				IsolationType: tenant.IsolationBarrier,
				CreatedAt:     time.Now(),
				UpdatedAt:     time.Now(),
			}, nil
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	payload, _ := proto.Marshal(&pb.TenantUpdateRequest{
		Id:   "acme",
		Name: "ACME Updated",
	})
	resp, err := srv.handleTenantUpdate(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var tenantResp pb.TenantResponse
	if err := proto.Unmarshal(resp, &tenantResp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if tenantResp.GetName() != "ACME Updated" {
		t.Errorf("expected name 'ACME Updated', got %q", tenantResp.GetName())
	}
}

func TestHandleTenantUpdate_HasData(t *testing.T) {
	svc := &mockTenantService{
		updateFn: func(_ context.Context, _ string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrTenantHasData
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))
	payload, _ := proto.Marshal(&pb.TenantUpdateRequest{Id: "acme", IsolationType: "prefix"})

	_, err := srv.handleTenantUpdate(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, tenant.ErrTenantHasData) {
		t.Fatalf("expected ErrTenantHasData, got %v", err)
	}
}

func TestHandleTenantUpdate_UnmarshalError(t *testing.T) {
	svc := &mockTenantService{}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	_, err := srv.handleTenantUpdate(context.Background(), []byte{0xff, 0xfe})
	if err == nil {
		t.Fatal("expected error")
	}
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("expected *UnmarshalError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantDelete
// ---------------------------------------------------------------------------

func TestHandleTenantDelete_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := proto.Marshal(&pb.TenantDeleteRequest{Id: "acme"})

	_, err := srv.handleTenantDelete(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleTenantDelete_Success(t *testing.T) {
	called := false
	svc := &mockTenantService{
		deleteFn: func(_ context.Context, id string) error {
			called = true
			if id != "acme" {
				t.Errorf("expected id 'acme', got %q", id)
			}
			return nil
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))
	payload, _ := proto.Marshal(&pb.TenantDeleteRequest{Id: "acme"})

	result, err := srv.handleTenantDelete(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Error("expected DeleteTenant to be called")
	}
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestHandleTenantDelete_NotFound(t *testing.T) {
	svc := &mockTenantService{
		deleteFn: func(_ context.Context, _ string) error {
			return tenant.ErrTenantNotFound
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))
	payload, _ := proto.Marshal(&pb.TenantDeleteRequest{Id: "missing"})

	_, err := srv.handleTenantDelete(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("expected ErrTenantNotFound, got %v", err)
	}
}

func TestHandleTenantDelete_UnmarshalError(t *testing.T) {
	svc := &mockTenantService{}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	_, err := srv.handleTenantDelete(context.Background(), []byte{0xff, 0xfe})
	if err == nil {
		t.Fatal("expected error")
	}
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("expected *UnmarshalError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantUpdateQuotas
// ---------------------------------------------------------------------------

func TestHandleTenantUpdateQuotas_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := proto.Marshal(&pb.TenantUpdateQuotasRequest{
		Id:     "acme",
		Quotas: &pb.TenantQuotas{MaxDatabases: 5},
	})

	_, err := srv.handleTenantUpdateQuotas(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected *ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleTenantUpdateQuotas_NilQuotas(t *testing.T) {
	svc := &mockTenantService{}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))
	payload, _ := proto.Marshal(&pb.TenantUpdateQuotasRequest{Id: "acme"})

	_, err := srv.handleTenantUpdateQuotas(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	var qe *tenantQuotaError
	if !errors.As(err, &qe) {
		t.Fatalf("expected *tenantQuotaError, got %T", err)
	}
}

func TestHandleTenantUpdateQuotas_Success(t *testing.T) {
	svc := &mockTenantService{
		updateQuotasFn: func(_ context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{
				ID:        id,
				Name:      "ACME Corp",
				Quotas:    q,
				CreatedAt: time.Now(),
				UpdatedAt: time.Now(),
			}, nil
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	payload, _ := proto.Marshal(&pb.TenantUpdateQuotasRequest{
		Id: "acme",
		Quotas: &pb.TenantQuotas{
			MaxDatabases: 5,
			MaxKeys:      1000,
		},
	})
	resp, err := srv.handleTenantUpdateQuotas(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var tenantResp pb.TenantResponse
	if err := proto.Unmarshal(resp, &tenantResp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if tenantResp.GetId() != "acme" {
		t.Errorf("expected id 'acme', got %q", tenantResp.GetId())
	}
	if tenantResp.GetQuotas() == nil {
		t.Fatal("expected non-nil quotas in response")
	}
	if tenantResp.GetQuotas().GetMaxDatabases() != 5 {
		t.Errorf("expected MaxDatabases 5, got %d", tenantResp.GetQuotas().GetMaxDatabases())
	}
}

// TestHandleTenantUpdateQuotas_ExtendedFieldsRoundTrip is a regression test
// for the QUIC quota decode gap: SystemBarrierQuota, MaxDedicatedWALGroups,
// and MaxDatabaseSizeBytes were silently dropped when decoding
// pb.TenantQuotas into quota.Quotas, even though the gRPC/REST equivalents
// carried the full field set.
func TestHandleTenantUpdateQuotas_ExtendedFieldsRoundTrip(t *testing.T) {
	var captured *quota.Quotas
	svc := &mockTenantService{
		updateQuotasFn: func(_ context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error) {
			captured = q
			return &tenant.TenantInfo{ID: id, Quotas: q, CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	payload, _ := proto.Marshal(&pb.TenantUpdateQuotasRequest{
		Id: "acme",
		Quotas: &pb.TenantQuotas{
			MaxDatabaseSizeBytes:  1 << 30,
			SystemBarrierQuota:    2048,
			MaxDedicatedWalGroups: 4,
			MaxSqliteDatabases:    3,
			MaxAbacPolicies:       6,
		},
	})
	resp, err := srv.handleTenantUpdateQuotas(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if captured == nil {
		t.Fatal("expected UpdateQuotas to be called with non-nil quotas")
	}
	if captured.MaxDatabaseSizeBytes != 1<<30 {
		t.Errorf("expected MaxDatabaseSizeBytes %d, got %d", int64(1<<30), captured.MaxDatabaseSizeBytes)
	}
	if captured.SystemBarrierQuota != 2048 {
		t.Errorf("expected SystemBarrierQuota 2048, got %d", captured.SystemBarrierQuota)
	}
	if captured.MaxDedicatedWALGroups != 4 {
		t.Errorf("expected MaxDedicatedWALGroups 4, got %d", captured.MaxDedicatedWALGroups)
	}
	if captured.MaxSQLiteDatabases != 3 {
		t.Errorf("expected MaxSQLiteDatabases 3, got %d", captured.MaxSQLiteDatabases)
	}
	if captured.MaxABACPolicies != 6 {
		t.Errorf("expected MaxABACPolicies 6, got %d", captured.MaxABACPolicies)
	}

	var tenantResp pb.TenantResponse
	if err := proto.Unmarshal(resp, &tenantResp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if tenantResp.GetQuotas().GetSystemBarrierQuota() != 2048 {
		t.Errorf("expected response SystemBarrierQuota 2048, got %d", tenantResp.GetQuotas().GetSystemBarrierQuota())
	}
	if tenantResp.GetQuotas().GetMaxDedicatedWalGroups() != 4 {
		t.Errorf("expected response MaxDedicatedWalGroups 4, got %d", tenantResp.GetQuotas().GetMaxDedicatedWalGroups())
	}
	if tenantResp.GetQuotas().GetMaxSqliteDatabases() != 3 {
		t.Errorf("expected response MaxSqliteDatabases 3, got %d", tenantResp.GetQuotas().GetMaxSqliteDatabases())
	}
	if tenantResp.GetQuotas().GetMaxAbacPolicies() != 6 {
		t.Errorf("expected response MaxAbacPolicies 6, got %d", tenantResp.GetQuotas().GetMaxAbacPolicies())
	}
}

func TestHandleTenantUpdateQuotas_NotFound(t *testing.T) {
	svc := &mockTenantService{
		updateQuotasFn: func(_ context.Context, _ string, _ *quota.Quotas) (*tenant.TenantInfo, error) {
			return nil, tenant.ErrTenantNotFound
		},
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))
	payload, _ := proto.Marshal(&pb.TenantUpdateQuotasRequest{
		Id:     "missing",
		Quotas: &pb.TenantQuotas{MaxDatabases: 1},
	})

	_, err := srv.handleTenantUpdateQuotas(context.Background(), payload)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("expected ErrTenantNotFound, got %v", err)
	}
}

func TestHandleTenantUpdateQuotas_UnmarshalError(t *testing.T) {
	svc := &mockTenantService{}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(svc))

	_, err := srv.handleTenantUpdateQuotas(context.Background(), []byte{0xff, 0xfe})
	if err == nil {
		t.Fatal("expected error")
	}
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("expected *UnmarshalError, got %T", err)
	}
}

func TestHandleTenantUpdateEntitlements_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	payload, _ := proto.Marshal(&pb.TenantUpdateEntitlementsRequest{
		Id:           "acme",
		Entitlements: &pb.TenantEntitlements{AllowDedicatedRaft: true},
	})

	_, err := srv.handleTenantUpdateEntitlements(context.Background(), payload)
	var snc *ServiceNotConfiguredError
	if !errors.As(err, &snc) || snc.Service != "tenant" {
		t.Fatalf("error = %v (%T), want *ServiceNotConfiguredError for tenant", err, err)
	}
}

func TestHandleTenantUpdateEntitlements_UnmarshalError(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(&mockTenantService{}))

	_, err := srv.handleTenantUpdateEntitlements(context.Background(), []byte{0xff, 0xfe})
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("error type = %T, want *UnmarshalError", err)
	}
}

func TestHandleTenantUpdateEntitlements_NilEntitlements(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(&mockTenantService{}))
	payload, _ := proto.Marshal(&pb.TenantUpdateEntitlementsRequest{Id: "acme"})

	resp, err := srv.handleTenantUpdateEntitlements(context.Background(), payload)
	var ee *tenantEntitlementError
	if !errors.As(err, &ee) {
		t.Fatalf("error type = %T, want *tenantEntitlementError", err)
	}
	if resp != nil {
		t.Fatalf("response = %x, want nil on a rejected request", resp)
	}
}

// TestHandleTenantUpdateEntitlements_EveryFieldRoundTrips sets every
// entitlement field; the mock echoes what it was given, so the response
// proves each field is forwarded to the service and mapped back.
func TestHandleTenantUpdateEntitlements_EveryFieldRoundTrips(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(&mockTenantService{}))
	want := &pb.TenantEntitlements{
		AllowedIsolationModes:     []string{"barrier", "prefix"},
		AllowDedicatedRaft:        true,
		AllowVolumeStorage:        true,
		AllowSystemManagedBarrier: true,
		AllowedBarrierModes:       []string{"none", "passphrase", "shamir"},
		AllowDedicatedWal:         true,
		AllowedVolumePools:        []string{"fast", "bulk"},
		AllowSqliteVfs:            true,
	}
	payload, _ := proto.Marshal(&pb.TenantUpdateEntitlementsRequest{Id: "acme", Entitlements: want})

	resp, err := srv.handleTenantUpdateEntitlements(context.Background(), payload)
	if err != nil {
		t.Fatalf("handleTenantUpdateEntitlements: %v", err)
	}
	var got pb.TenantResponse
	if err := proto.Unmarshal(resp, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.GetId() != "acme" {
		t.Errorf("id = %q, want acme", got.GetId())
	}
	if !proto.Equal(got.GetEntitlements(), want) {
		t.Errorf("entitlements = %v, want %v", got.GetEntitlements(), want)
	}
}

// ---------------------------------------------------------------------------
// tenantInfoToProto (unexported converter)
// ---------------------------------------------------------------------------

func TestTenantInfoToProto_NilInfo(t *testing.T) {
	if got := tenantInfoToProto(nil); got != nil {
		t.Errorf("expected nil for nil input, got %v", got)
	}
}

func TestTenantInfoToProto_WithQuotas(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	info := &tenant.TenantInfo{
		ID:            "t1",
		Name:          "Test Corp",
		IsolationType: tenant.IsolationBarrier,
		Quotas: &quota.Quotas{
			MaxDatabases:    3,
			MaxRaftGroups:   6,
			MaxCollections:  9,
			MaxKeys:         1000,
			MaxStorageBytes: 1048576,
			MaxUsers:        50,
			MaxRoles:        10,
			MaxCertificates: 20,
			MaxBackups:      5,
			MaxVectorDims:   512,
			MaxTSMetrics:    100,
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	got := tenantInfoToProto(info)
	if got == nil {
		t.Fatal("expected non-nil response")
	}
	if got.GetId() != "t1" {
		t.Errorf("expected id 't1', got %q", got.GetId())
	}
	if got.GetName() != "Test Corp" {
		t.Errorf("expected name 'Test Corp', got %q", got.GetName())
	}
	if got.GetIsolationType() != "barrier" {
		t.Errorf("expected isolation_type 'barrier', got %q", got.GetIsolationType())
	}
	if got.GetQuotas() == nil {
		t.Fatal("expected non-nil quotas")
	}
	if got.GetQuotas().GetMaxDatabases() != 3 {
		t.Errorf("expected MaxDatabases 3, got %d", got.GetQuotas().GetMaxDatabases())
	}
	if got.GetQuotas().GetMaxTsMetrics() != 100 {
		t.Errorf("expected MaxTsMetrics 100, got %d", got.GetQuotas().GetMaxTsMetrics())
	}
}

// TestTenantInfoToProto_WithEntitlementsAndExtendedQuotas is a regression
// test for the QUIC tenant response encoder dropping
// Entitlements.AllowedBarrierModes, Entitlements.AllowDedicatedWal,
// Quotas.SystemBarrierQuota, and Quotas.MaxDedicatedWalGroups. These fields
// are part of the gRPC/REST canon (see grpc.entitlementsToProto /
// grpc.quotaToProto) and must round-trip identically on QUIC.
func TestTenantInfoToProto_WithEntitlementsAndExtendedQuotas(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	info := &tenant.TenantInfo{
		ID:            "t1",
		Name:          "Test Corp",
		IsolationType: tenant.IsolationBarrier,
		Quotas: &quota.Quotas{
			MaxDatabases:          3,
			SystemBarrierQuota:    4096,
			MaxDedicatedWALGroups: 2,
			MaxSQLiteDatabases:    5,
		},
		Entitlements: &quota.Entitlements{
			AllowedIsolationModes: []string{"barrier"},
			AllowDedicatedRaft:    true,
			AllowedBarrierModes:   []string{"none", "passphrase", "shamir"},
			AllowDedicatedWAL:     true,
			AllowSQLiteVFS:        true,
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	got := tenantInfoToProto(info)
	if got == nil {
		t.Fatal("expected non-nil response")
	}
	if got.GetQuotas().GetSystemBarrierQuota() != 4096 {
		t.Errorf("expected SystemBarrierQuota 4096, got %d", got.GetQuotas().GetSystemBarrierQuota())
	}
	if got.GetQuotas().GetMaxDedicatedWalGroups() != 2 {
		t.Errorf("expected MaxDedicatedWalGroups 2, got %d", got.GetQuotas().GetMaxDedicatedWalGroups())
	}
	if got.GetEntitlements() == nil {
		t.Fatal("expected non-nil entitlements")
	}
	gotModes := got.GetEntitlements().GetAllowedBarrierModes()
	wantModes := []string{"none", "passphrase", "shamir"}
	if len(gotModes) != len(wantModes) {
		t.Fatalf("expected AllowedBarrierModes %v, got %v", wantModes, gotModes)
	}
	for i := range wantModes {
		if gotModes[i] != wantModes[i] {
			t.Fatalf("expected AllowedBarrierModes %v, got %v", wantModes, gotModes)
		}
	}
	if !got.GetEntitlements().GetAllowDedicatedWal() {
		t.Error("expected AllowDedicatedWal true")
	}
	if !got.GetEntitlements().GetAllowSqliteVfs() {
		t.Error("expected AllowSqliteVfs true")
	}
	if got.GetQuotas().GetMaxSqliteDatabases() != 5 {
		t.Errorf("expected MaxSqliteDatabases 5, got %d", got.GetQuotas().GetMaxSqliteDatabases())
	}
}

func TestTenantInfoToProto_DefaultIsolationType(t *testing.T) {
	info := &tenant.TenantInfo{
		ID:        "t2",
		Name:      "No Explicit Isolation",
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	got := tenantInfoToProto(info)
	if got.GetIsolationType() != "prefix" {
		t.Errorf("expected default isolation_type 'prefix', got %q", got.GetIsolationType())
	}
}

// ---------------------------------------------------------------------------
// tenantQuotaError
// ---------------------------------------------------------------------------

func TestTenantQuotaError_Message(t *testing.T) {
	e := &tenantQuotaError{}
	if e.Error() == "" {
		t.Error("expected non-empty error message")
	}
}

// fakePlacementPolicies is a placementpolicy.Servicer whose answers the
// test sets.
type fakePlacementPolicies struct {
	setErr error
	// stored, when set, is the record Set answers with: a retry's stored
	// policy, not the one submitted.
	stored *placementpolicy.Policy
	set    []placementpolicy.Policy
	policy placementpolicy.Policy
	found  bool
	getErr error
	gotID  string
}

func (f *fakePlacementPolicies) Set(_ context.Context, p placementpolicy.Policy) (placementpolicy.Policy, error) {
	f.set = append(f.set, p)
	if f.setErr != nil {
		return placementpolicy.Policy{}, f.setErr
	}
	if f.stored != nil {
		return *f.stored, nil
	}
	return p, nil
}

func (f *fakePlacementPolicies) Get(_ context.Context, id string) (placementpolicy.Policy, bool, error) {
	f.gotID = id
	return f.policy, f.found, f.getErr
}

func setPlacementPolicyPayload(t *testing.T, p placementpolicy.Policy) []byte {
	t.Helper()
	raw, err := p.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	payload, err := proto.Marshal(&pb.SetTenantPlacementPolicyRequest{Policy: raw})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func decodePlacementPolicyResponse(t *testing.T, out []byte) (*pb.TenantPlacementPolicyResponse, placementpolicy.Policy) {
	t.Helper()
	var resp pb.TenantPlacementPolicyResponse
	if err := proto.Unmarshal(out, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !resp.GetFound() {
		return &resp, placementpolicy.Policy{}
	}
	p, err := placementpolicy.Parse(resp.GetPolicy())
	if err != nil {
		t.Fatalf("Parse of the answer: %v", err)
	}
	return &resp, p
}

func TestHandleTenantPlacementPolicy_NilService(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	ctx := context.Background()
	var snc *ServiceNotConfiguredError
	if _, err := srv.handleTenantSetPlacementPolicy(ctx, setPlacementPolicyPayload(t, placementpolicy.Policy{Tenant: "acme", Epoch: 1})); !errors.As(err, &snc) {
		t.Fatalf("set: got %v, want *ServiceNotConfiguredError", err)
	}
	payload, _ := proto.Marshal(&pb.GetTenantPlacementPolicyRequest{TenantId: "acme"})
	if _, err := srv.handleTenantGetPlacementPolicy(ctx, payload); !errors.As(err, &snc) {
		t.Fatalf("get: got %v, want *ServiceNotConfiguredError", err)
	}
}

func TestHandleTenantSetPlacementPolicy(t *testing.T) {
	ctx := context.Background()
	acme := placementpolicy.Policy{Tenant: "acme", Epoch: 1, Nodes: []string{"node-a", "node-b"}}

	t.Run("retry answers with the stored record", func(t *testing.T) {
		stored := acme
		stored.IssuedAt, stored.Signature = 7, []byte("stored")
		srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithPlacementPolicies(&fakePlacementPolicies{stored: &stored}))
		out, err := srv.handleTenantSetPlacementPolicy(ctx, setPlacementPolicyPayload(t, acme))
		if err != nil {
			t.Fatalf("set: %v", err)
		}
		if _, p := decodePlacementPolicyResponse(t, out); p.IssuedAt != 7 || string(p.Signature) != "stored" {
			t.Fatalf("answered %+v; want the stored record", p)
		}
	})
	t.Run("undecodable frame", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithPlacementPolicies(svc))
		var ue *UnmarshalError
		if _, err := srv.handleTenantSetPlacementPolicy(ctx, []byte{0xff, 0xfe}); !errors.As(err, &ue) {
			t.Fatalf("got %v, want *UnmarshalError", err)
		}
	})
	t.Run("undecodable policy", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithPlacementPolicies(svc))
		payload, _ := proto.Marshal(&pb.SetTenantPlacementPolicyRequest{Policy: []byte("{not json")})
		var pe *placementpolicy.PolicyError
		if _, err := srv.handleTenantSetPlacementPolicy(ctx, payload); !errors.As(err, &pe) {
			t.Fatalf("got %v, want *placementpolicy.PolicyError", err)
		}
		if len(svc.set) != 0 {
			t.Fatal("service called with an undecodable policy")
		}
	})
	t.Run("malformed tenant id", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithPlacementPolicies(svc))
		var ie *tenant.InvalidTenantIDError
		if _, err := srv.handleTenantSetPlacementPolicy(ctx, setPlacementPolicyPayload(t, placementpolicy.Policy{Tenant: "..", Epoch: 1})); !errors.As(err, &ie) {
			t.Fatalf("got %v, want *tenant.InvalidTenantIDError", err)
		}
		if len(svc.set) != 0 {
			t.Fatal("service called for a malformed tenant id")
		}
	})
	t.Run("service refuses", func(t *testing.T) {
		svc := &fakePlacementPolicies{setErr: &placementpolicy.PolicyExistsError{Tenant: "acme"}}
		srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithPlacementPolicies(svc))
		var pe *placementpolicy.PolicyExistsError
		if _, err := srv.handleTenantSetPlacementPolicy(ctx, setPlacementPolicyPayload(t, acme)); !errors.As(err, &pe) {
			t.Fatalf("got %v, want the service's *PolicyExistsError", err)
		}
	})
	t.Run("recorded", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithPlacementPolicies(svc))
		out, err := srv.handleTenantSetPlacementPolicy(ctx, setPlacementPolicyPayload(t, acme))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(svc.set) != 1 || svc.set[0].Tenant != "acme" {
			t.Fatalf("service got %+v, want acme's policy", svc.set)
		}
		resp, p := decodePlacementPolicyResponse(t, out)
		if !resp.GetFound() || p.Tenant != "acme" || p.Epoch != 1 || len(p.Nodes) != 2 {
			t.Fatalf("answer found=%v policy %+v, want the recorded policy", resp.GetFound(), p)
		}
	})
}

func TestHandleTenantGetPlacementPolicy(t *testing.T) {
	ctx := context.Background()
	get := func(svc *fakePlacementPolicies, id string) ([]byte, error) {
		srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithPlacementPolicies(svc))
		payload, err := proto.Marshal(&pb.GetTenantPlacementPolicyRequest{TenantId: id})
		if err != nil {
			t.Fatal(err)
		}
		return srv.handleTenantGetPlacementPolicy(ctx, payload)
	}

	t.Run("undecodable frame", func(t *testing.T) {
		srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithPlacementPolicies(&fakePlacementPolicies{}))
		var ue *UnmarshalError
		if _, err := srv.handleTenantGetPlacementPolicy(ctx, []byte{0xff, 0xfe}); !errors.As(err, &ue) {
			t.Fatalf("got %v, want *UnmarshalError", err)
		}
	})
	t.Run("malformed tenant id", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		var ie *tenant.InvalidTenantIDError
		if _, err := get(svc, ".."); !errors.As(err, &ie) {
			t.Fatalf("got %v, want *tenant.InvalidTenantIDError", err)
		}
		if svc.gotID != "" {
			t.Fatal("service called for a malformed tenant id")
		}
	})
	t.Run("service fails", func(t *testing.T) {
		svc := &fakePlacementPolicies{getErr: &placementpolicy.CorruptRecordError{Key: "k", Reason: "bad"}}
		var ce *placementpolicy.CorruptRecordError
		if _, err := get(svc, "acme"); !errors.As(err, &ce) {
			t.Fatalf("got %v, want the service's *CorruptRecordError", err)
		}
	})
	t.Run("none", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		out, err := get(svc, "acme")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		resp, _ := decodePlacementPolicyResponse(t, out)
		if resp.GetFound() || len(resp.GetPolicy()) != 0 || svc.gotID != "acme" {
			t.Fatalf("answer %+v for %q, want acme not found", resp, svc.gotID)
		}
	})
	t.Run("found", func(t *testing.T) {
		svc := &fakePlacementPolicies{policy: placementpolicy.Policy{Tenant: "acme", Epoch: 3, Nodes: []string{"node-a"}}, found: true}
		out, err := get(svc, "acme")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		resp, p := decodePlacementPolicyResponse(t, out)
		if !resp.GetFound() || p.Epoch != 3 || len(p.Nodes) != 1 {
			t.Fatalf("answer %+v, want epoch 3", p)
		}
	})
	t.Run("stored policy too large to render", func(t *testing.T) {
		huge := placementpolicy.Policy{Tenant: "acme", Epoch: 1, Nodes: []string{strings.Repeat("n", placementpolicy.MaxEncodedLength)}}
		var pe *placementpolicy.PolicyError
		if _, err := get(&fakePlacementPolicies{policy: huge, found: true}, "acme"); !errors.As(err, &pe) {
			t.Fatalf("got %v, want *placementpolicy.PolicyError", err)
		}
	})
}
