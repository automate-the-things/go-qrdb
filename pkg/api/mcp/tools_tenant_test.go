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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// ---------------------------------------------------------------------------
// mockTenantService is a table-driven fake TenantServicer for MCP tests.
// ---------------------------------------------------------------------------

type mockTenantService struct {
	tenant.TenantServicer
	createFn        func(ctx context.Context, id, name string, iso tenant.IsolationType) (*tenant.TenantInfo, error)
	getFn           func(ctx context.Context, id string) (*tenant.TenantInfo, error)
	listFn          func(ctx context.Context) ([]tenant.TenantInfo, error)
	updateFn        func(ctx context.Context, id string, p tenant.TenantPatch) (*tenant.TenantInfo, error)
	deleteFn        func(ctx context.Context, id string) error
	updateQuotasFn  func(ctx context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error)
	quotasFn        func(ctx context.Context, id string) (*quota.Quotas, error)
	barrierInitFn   func(ctx context.Context, id string, passphrase []byte, threshold, total int) error
	barrierUnsealFn func(ctx context.Context, id string, share []byte) error
	barrierSealFn   func(ctx context.Context, id string) error
	barrierStatusFn func(ctx context.Context, id string) (*tenant.TenantBarrierStatus, error)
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

func (m *mockTenantService) CheckBarrierMode(_ context.Context, _ string, _ seal.StrategyID) error {
	return nil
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
		{ID: "t1", Name: "Tenant One", IsolationType: tenant.IsolationBarrier, CreatedAt: time.Now(), UpdatedAt: time.Now()},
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
		if err := m.barrierInitFn(ctx, id, passphrase, threshold, total); err != nil {
			return nil, err
		}
	}
	return &tenant.TenantBarrierInitResult{TenantID: id, Strategy: string(seal.StrategyPassphrase)}, nil
}

func (m *mockTenantService) TenantBarrierInitWithStrategy(ctx context.Context, id string, passphrase []byte, threshold, total int, _ seal.StrategyID, _ *tenant.TenantBarrierShamirRoster, _ ...tenant.TenantBarrierInitOption) (*tenant.TenantBarrierInitResult, error) {
	return m.TenantBarrierInit(ctx, id, passphrase, threshold, total)
}

func (m *mockTenantService) TenantBarrierInitBegin(context.Context, *tenant.TenantBarrierInitBeginRequest) (*tenant.TenantBarrierInitBeginResult, error) {
	return nil, tenant.ErrBarrierNotEnabled
}

func (m *mockTenantService) TenantBarrierInitComplete(context.Context, *tenant.TenantBarrierInitCompleteRequest) (*tenant.TenantBarrierInitResult, error) {
	return nil, tenant.ErrBarrierNotEnabled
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
// handleTenantCreate
// ---------------------------------------------------------------------------

func TestHandleTenantCreate_EmptyID(t *testing.T) {
	svc := newMockTenantService()
	handler := handleTenantCreate(&fakeTenantOnboarding{tenants: svc})

	req := buildCallToolRequest(t, "qrdb_tenant_create", map[string]any{
		"name": "ACME Corp",
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing id")
	}
}

func TestHandleTenantCreate_EmptyName(t *testing.T) {
	svc := newMockTenantService()
	handler := handleTenantCreate(&fakeTenantOnboarding{tenants: svc})

	req := buildCallToolRequest(t, "qrdb_tenant_create", map[string]any{
		"id": "acme",
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing name")
	}
}

func TestHandleTenantCreate_Success(t *testing.T) {
	svc := newMockTenantService()
	svc.createFn = func(_ context.Context, id, name string, iso tenant.IsolationType) (*tenant.TenantInfo, error) {
		return &tenant.TenantInfo{
			ID:            id,
			Name:          name,
			IsolationType: iso,
			CreatedAt:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
			UpdatedAt:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		}, nil
	}
	handler := handleTenantCreate(&fakeTenantOnboarding{tenants: svc})

	req := buildCallToolRequest(t, "qrdb_tenant_create", map[string]any{
		"id":             "acme",
		"name":           "ACME Corp",
		"isolation_type": "barrier",
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result: %v", result.Content)
	}

	text := resultText(t, result)
	var out tenantCreateResult
	if jsonErr := json.Unmarshal([]byte(text), &out); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}
	if out.Tenant.ID != "acme" {
		t.Errorf("expected id 'acme', got %q", out.Tenant.ID)
	}
	if out.Tenant.Name != "ACME Corp" {
		t.Errorf("expected name 'ACME Corp', got %q", out.Tenant.Name)
	}
}

// TestHandleTenantCreate_SO proves the so_* params reach OnboardTenant and the
// SO's credential is answered (go-qrdb#1042); without an SO, none is.
func TestHandleTenantCreate_SO(t *testing.T) {
	for _, tc := range []struct {
		name string
		so   *service.TenantAdminCredential
		args map[string]any
	}{
		{
			name: "with an SO",
			so:   &service.TenantAdminCredential{UserID: 2, Username: "so", CertPEM: []byte("so-cert"), Thumbprint: "tp"},
			args: map[string]any{"id": "acme", "name": "ACME", "so_username": "so", "so_csr_pem": "so-csr", "so_chain_pem": "so-chain", "so_pin": "so-pin"},
		},
		{name: "without an SO", args: map[string]any{"id": "acme", "name": "ACME"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newMockTenantService()
			svc.createFn = func(_ context.Context, id, name string, iso tenant.IsolationType) (*tenant.TenantInfo, error) {
				return &tenant.TenantInfo{ID: id, Name: name, IsolationType: iso}, nil
			}
			onboarding := &fakeTenantOnboarding{tenants: svc, so: tc.so}
			result, err := handleTenantCreate(onboarding)(context.Background(), buildCallToolRequest(t, "qrdb_tenant_create", tc.args))
			if err != nil || result.IsError {
				t.Fatalf("qrdb_tenant_create = %v, %v", result, err)
			}
			var out tenantCreateResult
			if err := json.Unmarshal([]byte(resultText(t, result)), &out); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if tc.so == nil {
				if out.SO != nil {
					t.Fatalf("SO credential = %+v, want none", out.SO)
				}
				return
			}
			if out.SO == nil || out.SO.UserID != 2 || out.SO.Username != "so" || out.SO.CertPEM != "so-cert" || out.SO.Thumbprint != "tp" {
				t.Errorf("SO credential = %+v, want so's", out.SO)
			}
			got := onboarding.gotReq
			if got.SOUsername != "so" || string(got.SOCSRPEM) != "so-csr" || string(got.SOChainPEM) != "so-chain" || string(got.SOPIN) != "so-pin" {
				t.Errorf("OnboardTenant request = %+v, SO fields not forwarded", got)
			}
		})
	}
}

func TestHandleTenantCreate_AlreadyExists(t *testing.T) {
	svc := newMockTenantService()
	svc.createFn = func(_ context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
		return nil, tenant.ErrTenantAlreadyExists
	}
	handler := handleTenantCreate(&fakeTenantOnboarding{tenants: svc})

	req := buildCallToolRequest(t, "qrdb_tenant_create", map[string]any{
		"id":   "dup",
		"name": "Dup Corp",
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected ToolError")
	}
	var te *ToolError
	if !errors.As(err, &te) {
		t.Fatalf("expected *ToolError, got %T", err)
	}
	if te.Tool != "qrdb_tenant_create" {
		t.Errorf("expected tool 'qrdb_tenant_create', got %q", te.Tool)
	}
}

func TestHandleTenantCreate_StoreError(t *testing.T) {
	svc := newMockTenantService()
	svc.createFn = func(_ context.Context, _, _ string, _ tenant.IsolationType) (*tenant.TenantInfo, error) {
		return nil, &tenant.StoreError{Op: "put", Err: errors.New("disk full")}
	}
	handler := handleTenantCreate(&fakeTenantOnboarding{tenants: svc})

	req := buildCallToolRequest(t, "qrdb_tenant_create", map[string]any{
		"id":   "t1",
		"name": "T1",
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected error")
	}
	var te *ToolError
	if !errors.As(err, &te) {
		t.Fatalf("expected *ToolError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantGet
// ---------------------------------------------------------------------------

func TestHandleTenantGet_EmptyID(t *testing.T) {
	svc := newMockTenantService()
	handler := handleTenantGet(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_get", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing id")
	}
}

func TestHandleTenantGet_Success(t *testing.T) {
	svc := newMockTenantService()
	svc.getFn = func(_ context.Context, id string) (*tenant.TenantInfo, error) {
		return &tenant.TenantInfo{
			ID:            id,
			Name:          "ACME Corp",
			IsolationType: tenant.IsolationBarrier,
			CreatedAt:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
			UpdatedAt:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		}, nil
	}
	handler := handleTenantGet(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_get", map[string]any{"id": "acme"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result")
	}

	text := resultText(t, result)
	var info tenant.TenantInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}
	if info.ID != "acme" {
		t.Errorf("expected id 'acme', got %q", info.ID)
	}
	if info.Name != "ACME Corp" {
		t.Errorf("expected name 'ACME Corp', got %q", info.Name)
	}
}

// TestHandleTenantGet_CarriesRefusal proves qrdb_tenant_get's wire output
// carries a tenant's refusal. tenant.TenantInfo.Refusal is tagged
// json:"-" (an error has no fixed marshal shape), so json.Marshal(info)
// alone drops it -- tenantInfoToJSON rebuilds it from tenant.RefusalOf,
// the same way pkg/api/rest/handlers_tenants.go's tenantToResponse does
// for REST.
func TestHandleTenantGet_CarriesRefusal(t *testing.T) {
	svc := newMockTenantService()
	svc.getFn = func(_ context.Context, id string) (*tenant.TenantInfo, error) {
		return &tenant.TenantInfo{
			ID:         id,
			Name:       "bad",
			VolumePool: "broken",
			Refusal:    &volume.PoolUnavailableError{Pool: "broken", NodeID: "1"},
		}, nil
	}
	handler := handleTenantGet(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_get", map[string]any{"id": "bad"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result")
	}

	text := resultText(t, result)
	var wire struct {
		Refusal *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"refusal"`
	}
	if jsonErr := json.Unmarshal([]byte(text), &wire); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}
	if wire.Refusal == nil {
		t.Fatalf("wire output dropped the refusal: %s", text)
	}
	if wire.Refusal.Code != "pool_unavailable" {
		t.Errorf("refusal.code = %q, want %q", wire.Refusal.Code, "pool_unavailable")
	}
}

func TestHandleTenantGet_LeavesOutDatabaseSizes(t *testing.T) {
	info := &tenant.TenantInfo{ID: "acme", DatabaseSizes: map[string]int64{"one": 1}}
	svc := newMockTenantService()
	svc.getFn = func(context.Context, string) (*tenant.TenantInfo, error) { return info, nil }
	result, err := handleTenantGet(svc, nil)(context.Background(), buildCallToolRequest(t, "qrdb_tenant_get", map[string]any{"id": "acme"}))
	if err != nil || result.IsError {
		t.Fatalf("handler = %v, %v", result, err)
	}
	if text := resultText(t, result); strings.Contains(text, "database_sizes") {
		t.Errorf("wire output carries the accountant's record: %s", text)
	}
	if len(info.DatabaseSizes) != 1 {
		t.Error("the service's record was changed")
	}
}

func TestHandleTenantGet_NotFound(t *testing.T) {
	svc := newMockTenantService()
	svc.getFn = func(_ context.Context, _ string) (*tenant.TenantInfo, error) {
		return nil, tenant.ErrTenantNotFound
	}
	handler := handleTenantGet(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_get", map[string]any{"id": "missing"})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected ToolError")
	}
	var te *ToolError
	if !errors.As(err, &te) {
		t.Fatalf("expected *ToolError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantList
// ---------------------------------------------------------------------------

func TestHandleTenantList_Success(t *testing.T) {
	svc := newMockTenantService()
	svc.listFn = func(_ context.Context) ([]tenant.TenantInfo, error) {
		return []tenant.TenantInfo{
			{ID: "t1", Name: "Tenant One", IsolationType: tenant.IsolationBarrier, CreatedAt: time.Now(), UpdatedAt: time.Now()},
			{ID: "t2", Name: "Tenant Two", IsolationType: tenant.IsolationPrefix, CreatedAt: time.Now(), UpdatedAt: time.Now()},
		}, nil
	}
	handler := handleTenantList(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_list", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result")
	}

	text := resultText(t, result)
	var tenants []tenant.TenantInfo
	if jsonErr := json.Unmarshal([]byte(text), &tenants); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}
	if len(tenants) != 2 {
		t.Fatalf("expected 2 tenants, got %d", len(tenants))
	}
	if tenants[0].ID != "t1" {
		t.Errorf("expected first id 't1', got %q", tenants[0].ID)
	}
}

func TestHandleTenantList_StatusFilter(t *testing.T) {
	svc := newMockTenantService()
	svc.listFn = func(_ context.Context) ([]tenant.TenantInfo, error) {
		return []tenant.TenantInfo{
			{ID: "t-active", Status: tenant.StatusActive},
			{ID: "t-suspended", Status: tenant.StatusSuspended},
		}, nil
	}
	handler := handleTenantList(svc, nil)

	result, err := handler(context.Background(),
		buildCallToolRequest(t, "qrdb_tenant_list", map[string]any{"status": "suspended"}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var tenants []tenant.TenantInfo
	if jsonErr := json.Unmarshal([]byte(resultText(t, result)), &tenants); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}
	if len(tenants) != 1 || tenants[0].ID != "t-suspended" {
		t.Fatalf("tenants = %v, want only t-suspended", tenants)
	}

	_, err = handler(context.Background(),
		buildCallToolRequest(t, "qrdb_tenant_list", map[string]any{"status": "deleted"}))
	var ie *tenant.InvalidStatusError
	if !errors.As(err, &ie) || ie.Value != "deleted" {
		t.Fatalf("err = %T(%v), want *tenant.InvalidStatusError", err, err)
	}
}

func TestHandleTenantList_ServiceError(t *testing.T) {
	svc := newMockTenantService()
	svc.listFn = func(_ context.Context) ([]tenant.TenantInfo, error) {
		return nil, &tenant.StoreError{Op: "list", Err: errors.New("io error")}
	}
	handler := handleTenantList(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_list", map[string]any{})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected ToolError")
	}
	var te *ToolError
	if !errors.As(err, &te) {
		t.Fatalf("expected *ToolError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantUpdate
// ---------------------------------------------------------------------------

func TestHandleTenantUpdate_EmptyID(t *testing.T) {
	svc := newMockTenantService()
	handler := handleTenantUpdate(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_update", map[string]any{"name": "New Name"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing id")
	}
}

func TestHandleTenantUpdate_Success(t *testing.T) {
	svc := newMockTenantService()
	svc.updateFn = func(_ context.Context, id string, p tenant.TenantPatch) (*tenant.TenantInfo, error) {
		return &tenant.TenantInfo{
			ID:            id,
			Name:          p.Name,
			IsolationType: tenant.IsolationBarrier,
			CreatedAt:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
			UpdatedAt:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		}, nil
	}
	handler := handleTenantUpdate(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_update", map[string]any{
		"id":   "acme",
		"name": "ACME Updated",
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result")
	}

	text := resultText(t, result)
	var info tenant.TenantInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}
	if info.Name != "ACME Updated" {
		t.Errorf("expected name 'ACME Updated', got %q", info.Name)
	}
}

func TestHandleTenantSetRegistration_PatchesModeAndReportsEffective(t *testing.T) {
	svc := newMockTenantService()
	var got tenant.TenantPatch
	svc.updateFn = func(_ context.Context, id string, p tenant.TenantPatch) (*tenant.TenantInfo, error) {
		got = p
		return &tenant.TenantInfo{ID: id, RegistrationMode: p.RegistrationMode}, nil
	}
	reg := service.NewRegistrationService(service.RegistrationDeps{NodeDefault: tenant.RegistrationModeInviteOnly})
	handler := handleTenantSetRegistration(svc, reg, nil)

	result, err := handler(context.Background(), buildCallToolRequest(t, "qrdb_tenant_set_registration", map[string]any{"id": "acme", "mode": "open"}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result: %s", resultText(t, result))
	}
	if got.RegistrationMode != tenant.RegistrationModeOpen {
		t.Errorf("patch RegistrationMode = %q, want open", got.RegistrationMode)
	}
	var s tenant.RegistrationSetting
	if err := json.Unmarshal([]byte(resultText(t, result)), &s); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if s.TenantID != "acme" || s.Mode != tenant.RegistrationModeOpen || s.Effective != tenant.RegistrationModeOpen {
		t.Errorf("setting = %+v, want acme open/open", s)
	}
}

func TestHandleTenantSetRegistration_RequiresIDAndMode(t *testing.T) {
	handler := handleTenantSetRegistration(newMockTenantService(), nil, nil)
	for _, args := range []map[string]any{{"mode": "open"}, {"id": "acme"}} {
		result, err := handler(context.Background(), buildCallToolRequest(t, "qrdb_tenant_set_registration", args))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !result.IsError {
			t.Errorf("args %v: expected an error result", args)
		}
	}
}

func TestHandleTenantGetRegistration_InheritResolvesAgainstNodeDefault(t *testing.T) {
	svc := newMockTenantService()
	svc.getFn = func(_ context.Context, id string) (*tenant.TenantInfo, error) {
		return &tenant.TenantInfo{ID: id}, nil
	}
	for _, tc := range []struct {
		name string
		reg  service.RegistrationServicer
		want tenant.RegistrationMode
	}{
		{"node default open", service.NewRegistrationService(service.RegistrationDeps{NodeDefault: tenant.RegistrationModeOpen}), tenant.RegistrationModeOpen},
		{"no registration service", nil, tenant.RegistrationModeInviteOnly},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := handleTenantGetRegistration(svc, tc.reg, nil)
			result, err := handler(context.Background(), buildCallToolRequest(t, "qrdb_tenant_get_registration", map[string]any{"id": "acme"}))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if result.IsError {
				t.Fatalf("unexpected error result: %s", resultText(t, result))
			}
			var s tenant.RegistrationSetting
			if err := json.Unmarshal([]byte(resultText(t, result)), &s); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if s.Mode != tenant.RegistrationModeInherit || s.Effective != tc.want {
				t.Errorf("setting = %+v, want inherit/%s", s, tc.want)
			}
		})
	}
}

func TestHandleTenantUpdate_HasData(t *testing.T) {
	svc := newMockTenantService()
	svc.updateFn = func(_ context.Context, _ string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
		return nil, tenant.ErrTenantHasData
	}
	handler := handleTenantUpdate(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_update", map[string]any{
		"id":             "acme",
		"isolation_type": "prefix",
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected ToolError")
	}
	var te *ToolError
	if !errors.As(err, &te) {
		t.Fatalf("expected *ToolError, got %T", err)
	}
}

func TestHandleTenantUpdate_NotFound(t *testing.T) {
	svc := newMockTenantService()
	svc.updateFn = func(_ context.Context, _ string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
		return nil, tenant.ErrTenantNotFound
	}
	handler := handleTenantUpdate(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_update", map[string]any{
		"id":   "missing",
		"name": "x",
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected ToolError")
	}
	var te *ToolError
	if !errors.As(err, &te) {
		t.Fatalf("expected *ToolError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantDelete
// ---------------------------------------------------------------------------

func TestHandleTenantDelete_EmptyID(t *testing.T) {
	svc := newMockTenantService()
	handler := handleTenantDelete(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_delete", map[string]any{})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing id")
	}
}

func TestHandleTenantDelete_Success(t *testing.T) {
	called := false
	svc := newMockTenantService()
	svc.deleteFn = func(_ context.Context, id string) error {
		called = true
		if id != "acme" {
			t.Errorf("expected id 'acme', got %q", id)
		}
		return nil
	}
	handler := handleTenantDelete(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_delete", map[string]any{"id": "acme"})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result")
	}
	if !called {
		t.Error("expected DeleteTenant to be called")
	}

	text := resultText(t, result)
	if text == "" {
		t.Error("expected non-empty response")
	}
}

func TestHandleTenantDelete_NotFound(t *testing.T) {
	svc := newMockTenantService()
	svc.deleteFn = func(_ context.Context, _ string) error {
		return tenant.ErrTenantNotFound
	}
	handler := handleTenantDelete(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_delete", map[string]any{"id": "missing"})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected ToolError")
	}
	var te *ToolError
	if !errors.As(err, &te) {
		t.Fatalf("expected *ToolError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// handleTenantUpdateQuotas
// ---------------------------------------------------------------------------

func TestHandleTenantUpdateQuotas_EmptyID(t *testing.T) {
	svc := newMockTenantService()
	handler := handleTenantUpdateQuotas(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_update_quotas", map[string]any{
		"max_databases": 5,
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !result.IsError {
		t.Error("expected IsError=true for missing id")
	}
}

func TestHandleTenantUpdateQuotas_Success(t *testing.T) {
	svc := newMockTenantService()
	svc.updateQuotasFn = func(_ context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error) {
		return &tenant.TenantInfo{
			ID:        id,
			Name:      "ACME Corp",
			Quotas:    q,
			CreatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
			UpdatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		}, nil
	}
	handler := handleTenantUpdateQuotas(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_update_quotas", map[string]any{
		"id":            "acme",
		"max_databases": float64(5),
		"max_keys":      float64(1000),

		"max_sqlite_databases": float64(3),
	})
	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result")
	}

	text := resultText(t, result)
	var info tenant.TenantInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		t.Fatalf("unmarshal: %v", jsonErr)
	}
	if info.ID != "acme" {
		t.Errorf("expected id 'acme', got %q", info.ID)
	}
	if info.Quotas == nil || *info.Quotas.MaxSQLiteDatabases != 3 {
		t.Errorf("expected MaxSQLiteDatabases 3, got %+v", info.Quotas)
	}
}

// TestHandleTenantUpdateQuotas_AbsentZeroUnlimited: 0 and -1 reach the
// service as given, a limit that is not given is absent, and one that is not
// a whole number is refused before the service is called.
func TestHandleTenantUpdateQuotas_AbsentZeroUnlimited(t *testing.T) {
	var got *quota.Quotas
	svc := newMockTenantService()
	svc.updateQuotasFn = func(_ context.Context, id string, q *quota.Quotas) (*tenant.TenantInfo, error) {
		got = q
		return &tenant.TenantInfo{ID: id, Quotas: q}, nil
	}
	call := func(args map[string]any) *mcp.CallToolResult {
		t.Helper()
		args["id"] = "acme"
		result, err := handleTenantUpdateQuotas(svc, nil)(context.Background(), buildCallToolRequest(t, "qrdb_tenant_update_quotas", args))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return result
	}

	if result := call(map[string]any{"max_databases": float64(0), "max_keys": float64(-1)}); result.IsError {
		t.Fatalf("unexpected error result: %s", resultText(t, result))
	}
	want := &quota.Quotas{MaxDatabases: new(int64(0)), MaxKeys: new(int64(-1))}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("service saw %+v, want only max_databases 0 and max_keys -1", got)
	}

	for _, bad := range []any{"five", 1.5, true, 1e300} {
		got = nil
		if result := call(map[string]any{"max_databases": bad}); !result.IsError || got != nil {
			t.Fatalf("max_databases %v: error result = %v, service saw %+v; want a refusal", bad, result.IsError, got)
		}
	}
}

func TestHandleTenantUpdateEntitlements_SQLiteVFS(t *testing.T) {
	for _, tc := range []struct {
		name string
		args map[string]any
		want bool
	}{
		{"granted", map[string]any{"id": "acme", "allow_sqlite_vfs": true}, true},
		{"omitted", map[string]any{"id": "acme"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := handleTenantUpdateEntitlements(newMockTenantService(), nil)
			req := buildCallToolRequest(t, "qrdb_tenant_update_entitlements", tc.args)
			result, err := handler(context.Background(), req)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if result.IsError {
				t.Fatalf("unexpected error result: %s", resultText(t, result))
			}
			var info tenant.TenantInfo
			if jsonErr := json.Unmarshal([]byte(resultText(t, result)), &info); jsonErr != nil {
				t.Fatalf("unmarshal: %v", jsonErr)
			}
			if info.Entitlements == nil {
				t.Fatal("entitlements should not be nil")
			}
			if info.Entitlements.AllowSQLiteVFS != tc.want {
				t.Fatalf("AllowSQLiteVFS = %v, want %v", info.Entitlements.AllowSQLiteVFS, tc.want)
			}
		})
	}
}

func TestHandleTenantUpdateQuotas_NotFound(t *testing.T) {
	svc := newMockTenantService()
	svc.updateQuotasFn = func(_ context.Context, _ string, _ *quota.Quotas) (*tenant.TenantInfo, error) {
		return nil, tenant.ErrTenantNotFound
	}
	handler := handleTenantUpdateQuotas(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_update_quotas", map[string]any{
		"id":            "missing",
		"max_databases": float64(1),
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected ToolError")
	}
	var te *ToolError
	if !errors.As(err, &te) {
		t.Fatalf("expected *ToolError, got %T", err)
	}
}

func TestHandleTenantUpdateQuotas_StoreError(t *testing.T) {
	svc := newMockTenantService()
	svc.updateQuotasFn = func(_ context.Context, _ string, _ *quota.Quotas) (*tenant.TenantInfo, error) {
		return nil, &tenant.StoreError{Op: "update", Err: errors.New("io error")}
	}
	handler := handleTenantUpdateQuotas(svc, nil)

	req := buildCallToolRequest(t, "qrdb_tenant_update_quotas", map[string]any{
		"id": "acme",
	})
	_, err := handler(context.Background(), req)
	if err == nil {
		t.Fatal("expected ToolError")
	}
}

// ---------------------------------------------------------------------------
// tenantTools registration
// ---------------------------------------------------------------------------

func TestWithTenantService_ToolsRegistered(t *testing.T) {
	svc := newMockTenantService()
	s := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithTenantService(svc))

	if s.tenantSvc == nil {
		t.Fatal("expected tenantSvc to be set on server")
	}

	tools := s.MCPServer().ListTools()
	expected := []string{
		"qrdb_tenant_create",
		"qrdb_tenant_get",
		"qrdb_tenant_list",
		"qrdb_tenant_update",
		"qrdb_tenant_delete",
		"qrdb_tenant_update_quotas",
		"qrdb_tenant_set_registration",
		"qrdb_tenant_get_registration",
		"qrdb_tenant_set_enrollment",
		"qrdb_tenant_get_enrollment",
		"qrdb_tenant_barrier_init_begin",
		"qrdb_tenant_barrier_init_complete",
		"qrdb_tenant_barrier_unseal",
		"qrdb_tenant_barrier_seal",
		"qrdb_tenant_barrier_status",
	}
	for _, name := range expected {
		if _, ok := tools[name]; !ok {
			t.Errorf("tool %s not registered", name)
		}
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

func (f *fakePlacementPolicies) Get(_ context.Context, _ string) (placementpolicy.Policy, bool, error) {
	return f.policy, f.found, f.getErr
}

// placementPolicyJSON is an (unsigned) policy for tenant, as a client sends
// it; the handlers parse it and leave verification to the service.
func placementPolicyJSON(t *testing.T, tenantID string) string {
	t.Helper()
	raw, err := placementpolicy.Policy{Tenant: tenantID, Epoch: 1, Nodes: []string{"node-a"}}.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return string(raw)
}

func decodePlacementPolicyResult(t *testing.T, text string) tenantPlacementPolicyResult {
	t.Helper()
	var out tenantPlacementPolicyResult
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("unmarshal %q: %v", text, err)
	}
	return out
}

func TestPlacementPolicyTools_NoService(t *testing.T) {
	ctx := context.Background()
	_, err := handleTenantSetPlacementPolicy(nil, nil)(ctx, buildCallToolRequest(t, toolNameTenantSetPlacementPolicy,
		map[string]any{"policy": placementPolicyJSON(t, "acme")}))
	var snc *ServiceNotConfiguredError
	if !errors.As(err, &snc) {
		t.Fatalf("set without a service: got %v, want *ServiceNotConfiguredError", err)
	}
	_, err = handleTenantGetPlacementPolicy(nil, nil)(ctx, buildCallToolRequest(t, toolNameTenantGetPlacementPolicy,
		map[string]any{"id": "acme"}))
	if !errors.As(err, &snc) {
		t.Fatalf("get without a service: got %v, want *ServiceNotConfiguredError", err)
	}
}

// TestHandleTenantCreate_PlacementPolicyType: a placement policy sent as a
// JSON object, a number or an empty string is refused before the tenant is
// onboarded -- never read as an omitted policy, which would create the
// tenant unrestricted. A string argument of the wrong type is refused alike.
func TestHandleTenantCreate_PlacementPolicyType(t *testing.T) {
	ctx := context.Background()
	for name, args := range map[string]map[string]any{
		"policy object": {"placement_policy": map[string]any{"tenant": "acme", "epoch": 1}},
		"policy number": {"placement_policy": 7},
		"policy empty":  {"placement_policy": ""},
		"admin object":  {"admin_csr_pem": map[string]any{"pem": "x"}},
	} {
		t.Run(name, func(t *testing.T) {
			onboarding := &fakeTenantOnboarding{tenants: newMockTenantService()}
			args["id"], args["name"] = "acme", "Acme"
			res, err := handleTenantCreate(onboarding)(ctx, buildCallToolRequest(t, "qrdb_tenant_create", args))
			if err != nil || res == nil || !res.IsError {
				t.Fatalf("got %v, %v; want an error result", res, err)
			}
			if onboarding.gotReq != nil {
				t.Fatalf("the tenant was onboarded with %+v", onboarding.gotReq)
			}
		})
	}
}

func TestHandleTenantSetPlacementPolicy(t *testing.T) {
	ctx := context.Background()
	call := func(svc placementpolicy.Servicer, args map[string]any) (string, bool, error) {
		t.Helper()
		res, err := handleTenantSetPlacementPolicy(svc, nil)(ctx, buildCallToolRequest(t, toolNameTenantSetPlacementPolicy, args))
		if err != nil {
			return "", false, err
		}
		return resultText(t, res), res.IsError, nil
	}

	t.Run("missing policy", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		_, isErr, err := call(svc, map[string]any{})
		if err != nil || !isErr {
			t.Fatalf("got isError=%v err=%v, want an error result", isErr, err)
		}
		if len(svc.set) != 0 {
			t.Fatal("service called without a policy")
		}
	})
	t.Run("undecodable policy", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		_, _, err := call(svc, map[string]any{"policy": "{not json"})
		var pe *placementpolicy.PolicyError
		if !errors.As(err, &pe) {
			t.Fatalf("got %v, want *placementpolicy.PolicyError", err)
		}
		if len(svc.set) != 0 {
			t.Fatal("service called with an undecodable policy")
		}
	})
	t.Run("malformed tenant id", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		_, isErr, err := call(svc, map[string]any{"policy": placementPolicyJSON(t, "..")})
		if err != nil || !isErr {
			t.Fatalf("got isError=%v err=%v, want an error result", isErr, err)
		}
		if len(svc.set) != 0 {
			t.Fatal("service called for a malformed tenant id")
		}
	})
	t.Run("service refuses", func(t *testing.T) {
		refusal := &placementpolicy.EpochConflictError{Tenant: "acme"}
		_, _, err := call(&fakePlacementPolicies{setErr: refusal}, map[string]any{"policy": placementPolicyJSON(t, "acme")})
		var got *placementpolicy.EpochConflictError
		if !errors.As(err, &got) {
			t.Fatalf("got %v, want the service's *EpochConflictError", err)
		}
	})
	t.Run("retry answers with the stored record", func(t *testing.T) {
		stored := placementpolicy.Policy{Tenant: "acme", Epoch: 1, IssuedAt: 7, Nodes: []string{"node-a"}, Signature: []byte("stored")}
		text, isErr, err := call(&fakePlacementPolicies{stored: &stored}, map[string]any{"policy": placementPolicyJSON(t, "acme")})
		if err != nil || isErr {
			t.Fatalf("got isError=%v err=%v", isErr, err)
		}
		p, err := placementpolicy.Parse(decodePlacementPolicyResult(t, text).Policy)
		if err != nil || p.IssuedAt != 7 || string(p.Signature) != "stored" {
			t.Fatalf("answered %+v, %v; want the stored record", p, err)
		}
	})
	t.Run("recorded", func(t *testing.T) {
		svc := &fakePlacementPolicies{}
		text, isErr, err := call(svc, map[string]any{"policy": placementPolicyJSON(t, "acme")})
		if err != nil || isErr {
			t.Fatalf("got isError=%v err=%v", isErr, err)
		}
		if len(svc.set) != 1 || svc.set[0].Tenant != "acme" || svc.set[0].Epoch != 1 {
			t.Fatalf("service got %+v, want acme's epoch 1", svc.set)
		}
		out := decodePlacementPolicyResult(t, text)
		if out.TenantID != "acme" || !out.Found {
			t.Fatalf("result %+v, want acme found", out)
		}
		p, err := placementpolicy.Parse(out.Policy)
		if err != nil || p.Tenant != "acme" || len(p.Nodes) != 1 || p.Nodes[0] != "node-a" {
			t.Fatalf("result policy %+v (%v), want the recorded one", p, err)
		}
	})
}

func TestHandleTenantGetPlacementPolicy(t *testing.T) {
	ctx := context.Background()
	call := func(svc placementpolicy.Servicer, args map[string]any) (string, bool, error) {
		t.Helper()
		res, err := handleTenantGetPlacementPolicy(svc, nil)(ctx, buildCallToolRequest(t, toolNameTenantGetPlacementPolicy, args))
		if err != nil {
			return "", false, err
		}
		return resultText(t, res), res.IsError, nil
	}

	t.Run("missing id", func(t *testing.T) {
		_, isErr, err := call(&fakePlacementPolicies{}, map[string]any{})
		if err != nil || !isErr {
			t.Fatalf("got isError=%v err=%v, want an error result", isErr, err)
		}
	})
	t.Run("malformed tenant id", func(t *testing.T) {
		_, isErr, err := call(&fakePlacementPolicies{}, map[string]any{"id": ".."})
		if err != nil || !isErr {
			t.Fatalf("got isError=%v err=%v, want an error result", isErr, err)
		}
	})
	t.Run("service fails", func(t *testing.T) {
		storeErr := &placementpolicy.StoreError{Err: errors.New("disk")}
		_, _, err := call(&fakePlacementPolicies{getErr: storeErr}, map[string]any{"id": "acme"})
		var got *placementpolicy.StoreError
		if !errors.As(err, &got) {
			t.Fatalf("got %v, want the service's *StoreError", err)
		}
	})
	t.Run("none", func(t *testing.T) {
		text, isErr, err := call(&fakePlacementPolicies{}, map[string]any{"id": "acme"})
		if err != nil || isErr {
			t.Fatalf("got isError=%v err=%v", isErr, err)
		}
		out := decodePlacementPolicyResult(t, text)
		if out.TenantID != "acme" || out.Found || len(out.Policy) != 0 {
			t.Fatalf("result %+v, want acme not found and no policy", out)
		}
	})
	t.Run("found", func(t *testing.T) {
		stored := placementpolicy.Policy{Tenant: "acme", Epoch: 2, Nodes: []string{"node-a", "node-b"}}
		text, isErr, err := call(&fakePlacementPolicies{policy: stored, found: true}, map[string]any{"id": "acme"})
		if err != nil || isErr {
			t.Fatalf("got isError=%v err=%v", isErr, err)
		}
		out := decodePlacementPolicyResult(t, text)
		p, perr := placementpolicy.Parse(out.Policy)
		if !out.Found || perr != nil || p.Epoch != 2 || len(p.Nodes) != 2 {
			t.Fatalf("result %+v policy %+v (%v), want epoch 2 over two nodes", out, p, perr)
		}
	})
	t.Run("stored policy too large to render", func(t *testing.T) {
		huge := placementpolicy.Policy{Tenant: "acme", Epoch: 1, Nodes: []string{strings.Repeat("n", placementpolicy.MaxEncodedLength)}}
		_, _, err := call(&fakePlacementPolicies{policy: huge, found: true}, map[string]any{"id": "acme"})
		var pe *placementpolicy.PolicyError
		if !errors.As(err, &pe) {
			t.Fatalf("got %v, want *placementpolicy.PolicyError", err)
		}
	})
}

func TestWithPlacementPolicies_ToolsRegistered(t *testing.T) {
	svc := &fakePlacementPolicies{}
	s := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithTenantService(newMockTenantService()), WithPlacementPolicies(svc))
	if s.placementPolicies != svc {
		t.Fatal("WithPlacementPolicies did not set the service")
	}
	tools := s.MCPServer().ListTools()
	for _, name := range []string{toolNameTenantSetPlacementPolicy, toolNameTenantGetPlacementPolicy} {
		if _, ok := tools[name]; !ok {
			t.Errorf("tool %s not registered", name)
		}
	}
}
