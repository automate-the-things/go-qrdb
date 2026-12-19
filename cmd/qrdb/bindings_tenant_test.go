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

package main

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// Mock tenant onboarding service
// ---------------------------------------------------------------------------

// mockTenantOnboarding implements service.TenantOnboardingServicer. The
// embedded transport's CreateTenant delegates to exactly this interface
// (not tenant.TenantServicer), so this is the double "tenant create"
// CLI/binding tests exercise.
type mockTenantOnboarding struct {
	onboardFn func(ctx context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error)
}

var _ service.TenantOnboardingServicer = (*mockTenantOnboarding)(nil)

func (m *mockTenantOnboarding) OnboardTenant(ctx context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
	if m.onboardFn != nil {
		return m.onboardFn(ctx, req)
	}
	now := time.Now()
	return &service.OnboardTenantResult{
		Tenant: &tenant.TenantInfo{ID: req.ID, Name: req.Name, CreatedAt: now, UpdatedAt: now},
		Admin: service.TenantAdminCredential{
			UserID:     1001,
			Username:   req.AdminUsername,
			CertPEM:    []byte("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"),
			Serial:     "SERIAL-ADMIN",
			Thumbprint: "mock-admin-thumbprint",
		},
	}, nil
}

// ---------------------------------------------------------------------------
// Mock tenant service
// ---------------------------------------------------------------------------

// mockTenantService implements tenant.TenantServicer with configurable
// function fields for per-test behavior injection.
type mockTenantService struct {
	createFn      func(ctx context.Context, id, name string, isolationType tenant.IsolationType) (*tenant.TenantInfo, error)
	getFn         func(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
	listFn        func(ctx context.Context) ([]tenant.TenantInfo, error)
	deleteFn      func(ctx context.Context, tenantID string) error
	updateFn      func(ctx context.Context, tenantID string, patch tenant.TenantPatch) (*tenant.TenantInfo, error)
	barrierInitFn func(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int) error
	// barrierInitResult is what an accepted TenantBarrierInit answers.
	barrierInitResult *tenant.TenantBarrierInitResult
	barrierUnsealFn   func(ctx context.Context, tenantID string, key []byte) error
	barrierStatusFn   func(ctx context.Context, tenantID string) (*tenant.TenantBarrierStatus, error)
	barrierSealFn     func(ctx context.Context, tenantID string) error

	listDeletedFn      func(ctx context.Context, pageToken string, pageSize int) (*tenant.DeletedTenantsPage, error)
	reconcileDeletedFn func(ctx context.Context) (*tenant.ReconcileReport, error)

	officerRegisterFn    func(ctx context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error)
	officerListFn        func(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error)
	shareClaimBeginFn    func(ctx context.Context, tenantID, username, thumbprint string) (*ceremony.ChallengeResponse, error)
	shareClaimCompleteFn func(ctx context.Context, tenantID, username, nonceHex string, signature []byte, thumbprint string) (*ceremony.ShareClaimResult, error)
	quorumBeginFn        func(ctx context.Context, tenantID string, op seal.QuorumOp, username, factor string) (*ceremony.QuorumChallenge, error)
	quorumSubmitFn       func(ctx context.Context, tenantID string, sub *seal.HolderSubmission) (*seal.QuorumOutcome, error)
	rekeyStartFn         func(ctx context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.QuorumRoundInfo, error)
	officerRevokeFn      func(ctx context.Context, tenantID, username string, threshold int) (*seal.QuorumRoundInfo, error)
}

func (m *mockTenantService) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return tenant.ClusterIsolationPolicyOperatorAccess, nil
}

func (m *mockTenantService) SetClusterIsolationPolicy(context.Context, tenant.ClusterIsolationPolicy) error {
	return nil
}

func (m *mockTenantService) CreateTenant(ctx context.Context, id, name string, isolationType tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	if m.createFn != nil {
		return m.createFn(ctx, id, name, isolationType)
	}
	now := time.Now()
	return &tenant.TenantInfo{ID: id, Name: name, IsolationType: isolationType, CreatedAt: now, UpdatedAt: now}, nil
}

func (m *mockTenantService) UpdateTenant(ctx context.Context, tenantID string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
	if m.updateFn != nil {
		return m.updateFn(ctx, tenantID, patch)
	}
	now := time.Now()
	return &tenant.TenantInfo{ID: tenantID, Name: patch.Name, IsolationType: patch.IsolationType, CreatedAt: now, UpdatedAt: now}, nil
}

func (m *mockTenantService) GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error) {
	if m.getFn != nil {
		return m.getFn(ctx, tenantID)
	}
	if tenantID == "notfound" {
		return nil, tenant.ErrTenantNotFound
	}
	now := time.Now()
	return &tenant.TenantInfo{ID: tenantID, Name: "Test Tenant", CreatedAt: now, UpdatedAt: now}, nil
}

func (m *mockTenantService) ListDeletedTenants(ctx context.Context, pageToken string, pageSize int) (*tenant.DeletedTenantsPage, error) {
	if m.listDeletedFn != nil {
		return m.listDeletedFn(ctx, pageToken, pageSize)
	}
	return &tenant.DeletedTenantsPage{}, nil
}

func (m *mockTenantService) ReconcileDeletedTenants(ctx context.Context) (*tenant.ReconcileReport, error) {
	if m.reconcileDeletedFn != nil {
		return m.reconcileDeletedFn(ctx)
	}
	return &tenant.ReconcileReport{}, nil
}

func (m *mockTenantService) ListTenants(ctx context.Context) ([]tenant.TenantInfo, error) {
	if m.listFn != nil {
		return m.listFn(ctx)
	}
	now := time.Now()
	return []tenant.TenantInfo{
		{ID: "tenant-001", Name: "Alpha", CreatedAt: now, UpdatedAt: now},
		{ID: "tenant-002", Name: "Beta", CreatedAt: now, UpdatedAt: now},
	}, nil
}

// UndoCreateTenant undoes a create the way this double deletes one.
func (m *mockTenantService) UndoCreateTenant(ctx context.Context, tenantID string) error {
	return m.DeleteTenant(ctx, tenantID)
}

func (m *mockTenantService) DeleteTenant(ctx context.Context, tenantID string) error {
	if m.deleteFn != nil {
		return m.deleteFn(ctx, tenantID)
	}
	if tenantID == "notfound" {
		return tenant.ErrTenantNotFound
	}
	return nil
}

func (m *mockTenantService) TenantBarrierInit(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int) (*tenant.TenantBarrierInitResult, error) {
	if m.barrierInitFn != nil {
		if err := m.barrierInitFn(ctx, tenantID, passphrase, threshold, shares); err != nil {
			return nil, err
		}
	}
	return m.barrierInitResult, nil
}

func (m *mockTenantService) TenantBarrierInitWithStrategy(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int, _ seal.StrategyID, _ *tenant.TenantBarrierShamirRoster, _ ...tenant.TenantBarrierInitOption) (*tenant.TenantBarrierInitResult, error) {
	return m.TenantBarrierInit(ctx, tenantID, passphrase, threshold, shares)
}

func (m *mockTenantService) TenantBarrierInitBegin(context.Context, *tenant.TenantBarrierInitBeginRequest) (*tenant.TenantBarrierInitBeginResult, error) {
	return nil, tenant.ErrBarrierNotEnabled
}

func (m *mockTenantService) TenantBarrierInitComplete(context.Context, *tenant.TenantBarrierInitCompleteRequest) (*tenant.TenantBarrierInitResult, error) {
	return nil, tenant.ErrBarrierNotEnabled
}

func (m *mockTenantService) TenantBarrierUnseal(ctx context.Context, tenantID string, key []byte) error {
	if m.barrierUnsealFn != nil {
		return m.barrierUnsealFn(ctx, tenantID, key)
	}
	return nil
}

func (m *mockTenantService) UpdateQuotas(_ context.Context, tenantID string, q *quota.Quotas) (*tenant.TenantInfo, error) {
	now := time.Now()
	return &tenant.TenantInfo{ID: tenantID, Name: "Updated", Quotas: q, CreatedAt: now, UpdatedAt: now}, nil
}

func (m *mockTenantService) UpdateEntitlements(ctx context.Context, id string, e *quota.Entitlements) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: id, Entitlements: e}, nil
}

func (m *mockTenantService) Quotas(_ context.Context, _ string) (*quota.Quotas, error) {
	return &quota.Quotas{}, nil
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

func (m *mockTenantService) TenantBarrierOfficerRegister(ctx context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	if m.officerRegisterFn != nil {
		return m.officerRegisterFn(ctx, tenantID, req)
	}
	return &ceremony.RegisterOfficerResult{}, nil
}
func (m *mockTenantService) TenantBarrierOfficerList(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error) {
	if m.officerListFn != nil {
		return m.officerListFn(ctx, tenantID)
	}
	return nil, nil
}
func (m *mockTenantService) TenantBarrierShareClaimBegin(ctx context.Context, tenantID, username, thumbprint string) (*ceremony.ChallengeResponse, error) {
	if m.shareClaimBeginFn != nil {
		return m.shareClaimBeginFn(ctx, tenantID, username, thumbprint)
	}
	return &ceremony.ChallengeResponse{}, nil
}
func (m *mockTenantService) TenantBarrierShareClaimComplete(ctx context.Context, tenantID, username, nonceHex string, signature []byte, thumbprint string) (*ceremony.ShareClaimResult, error) {
	if m.shareClaimCompleteFn != nil {
		return m.shareClaimCompleteFn(ctx, tenantID, username, nonceHex, signature, thumbprint)
	}
	return &ceremony.ShareClaimResult{}, nil
}

// errTenantHolderUnset answers a holder method the test did not configure.
var errTenantHolderUnset = errors.New("mockTenantService: holder method not configured by this test")

func (m *mockTenantService) TenantBarrierQuorumBegin(ctx context.Context, tenantID string, op seal.QuorumOp, username, factor string) (*ceremony.QuorumChallenge, error) {
	if m.quorumBeginFn != nil {
		return m.quorumBeginFn(ctx, tenantID, op, username, factor)
	}
	return nil, errTenantHolderUnset
}
func (m *mockTenantService) TenantBarrierQuorumSubmit(ctx context.Context, tenantID string, sub *seal.HolderSubmission) (*seal.QuorumOutcome, error) {
	if m.quorumSubmitFn != nil {
		return m.quorumSubmitFn(ctx, tenantID, sub)
	}
	return nil, errTenantHolderUnset
}
func (m *mockTenantService) TenantBarrierRekeyStart(ctx context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.QuorumRoundInfo, error) {
	if m.rekeyStartFn != nil {
		return m.rekeyStartFn(ctx, tenantID, threshold, policy)
	}
	return nil, errTenantHolderUnset
}
func (m *mockTenantService) TenantBarrierOfficerRevoke(ctx context.Context, tenantID, username string, threshold int) (*seal.QuorumRoundInfo, error) {
	if m.officerRevokeFn != nil {
		return m.officerRevokeFn(ctx, tenantID, username, threshold)
	}
	return nil, errTenantHolderUnset
}

// CheckBarrierMode lives HERE, with the rest of the method set. It used to sit
// in bindings_officer_test.go, which is `!integration`, while the type is
// unconstrained: under BUILD_TAGS+integration the double still compiled and had
// silently stopped implementing tenant.TenantServicer, failing at
// newTestTenantBinding's call site rather than anywhere near the cause (#203).
// A type's method set must not straddle a build constraint.
func (m *mockTenantService) CheckBarrierMode(_ context.Context, _ string, _ seal.StrategyID) error {
	return nil
}

// newTestTenantBinding creates a TenantBinding wired to the given mock service.
func newTestTenantBinding(t *testing.T, svc tenant.TenantServicer) *TenantBinding {
	t.Helper()
	conn := newTestConnectionBinding(
		t,
		&noopKVService{},
		newMockAdminService(),
		embedded.WithTenantService(svc),
	)
	return NewTenantBinding(testLogger(t), conn)
}

// newTestTenantBindingWithOnboarding wires the embedded transport's
// CreateTenant path, which delegates to service.TenantOnboardingServicer
// rather than tenant.TenantServicer (sdk/go/transport/embedded/tenant.go).
func newTestTenantBindingWithOnboarding(t *testing.T, onboarding service.TenantOnboardingServicer) *TenantBinding {
	t.Helper()
	conn := newTestConnectionBinding(
		t,
		&noopKVService{},
		newMockAdminService(),
		embedded.WithTenantOnboarding(onboarding),
	)
	return NewTenantBinding(testLogger(t), conn)
}

// ---------------------------------------------------------------------------
// TenantBinding.Create tests
// ---------------------------------------------------------------------------

func TestTenantBinding_Create_Success(t *testing.T) {
	b := newTestTenantBindingWithOnboarding(t, &mockTenantOnboarding{})

	resp, err := b.Create(&transport.CreateTenantRequest{ID: "tenant-001", Name: "Alpha", AdminUsername: "admin1", AdminCSRPEM: "csr"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if resp.Tenant.ID != "tenant-001" {
		t.Fatalf("expected tenant ID tenant-001, got %s", resp.Tenant.ID)
	}
	if resp.Tenant.Name != "Alpha" {
		t.Fatalf("expected tenant name Alpha, got %s", resp.Tenant.Name)
	}
	if resp.Admin.Username != "admin1" {
		t.Fatalf("expected admin username admin1, got %s", resp.Admin.Username)
	}
}

func TestTenantBinding_Create_ServiceError(t *testing.T) {
	onboarding := &mockTenantOnboarding{
		onboardFn: func(_ context.Context, _ *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
			return nil, tenant.ErrTenantAlreadyExists
		},
	}
	b := newTestTenantBindingWithOnboarding(t, onboarding)

	_, err := b.Create(&transport.CreateTenantRequest{ID: "dup", Name: "Duplicate", AdminUsername: "admin1", AdminCSRPEM: "csr"})
	if err == nil {
		t.Fatal("expected error for duplicate tenant")
	}
	if !errors.Is(err, tenant.ErrTenantAlreadyExists) {
		t.Fatalf("expected ErrTenantAlreadyExists, got %T: %v", err, err)
	}
}

func TestTenantBinding_Create_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	_, err := b.Create(&transport.CreateTenantRequest{ID: "t1", Name: "T1"})
	if err == nil {
		t.Fatal("expected NotConnectedError")
	}
	var notConn *NotConnectedError
	if !errors.As(err, &notConn) {
		t.Fatalf("expected NotConnectedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// TenantBinding.List tests
// ---------------------------------------------------------------------------

func TestTenantBinding_List_Success(t *testing.T) {
	svc := &mockTenantService{}
	b := newTestTenantBinding(t, svc)

	resp, err := b.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(resp.Tenants) != 2 {
		t.Fatalf("expected 2 tenants, got %d", len(resp.Tenants))
	}
}

func TestTenantBinding_List_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		listFn: func(_ context.Context) ([]tenant.TenantInfo, error) {
			return nil, errors.New("storage unavailable")
		},
	}
	b := newTestTenantBinding(t, svc)

	_, err := b.List()
	if err == nil {
		t.Fatal("expected error from service")
	}
}

func TestTenantBinding_List_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	_, err := b.List()
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// TenantBinding.Get tests
// ---------------------------------------------------------------------------

func TestTenantBinding_Get_Success(t *testing.T) {
	svc := &mockTenantService{}
	b := newTestTenantBinding(t, svc)

	resp, err := b.Get("tenant-001")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if resp.Tenant.ID != "tenant-001" {
		t.Fatalf("expected ID tenant-001, got %s", resp.Tenant.ID)
	}
}

func TestTenantBinding_Get_NotFound(t *testing.T) {
	svc := &mockTenantService{}
	b := newTestTenantBinding(t, svc)

	_, err := b.Get("notfound")
	if err == nil {
		t.Fatal("expected error for unknown tenant")
	}
	if !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("expected ErrTenantNotFound, got %T: %v", err, err)
	}
}

func TestTenantBinding_Get_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	_, err := b.Get("tenant-001")
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// TenantBinding.Delete tests
// ---------------------------------------------------------------------------

func TestTenantBinding_Delete_Success(t *testing.T) {
	svc := &mockTenantService{}
	b := newTestTenantBinding(t, svc)

	if err := b.Delete("tenant-001"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
}

func TestTenantBinding_Delete_NotFound(t *testing.T) {
	svc := &mockTenantService{}
	b := newTestTenantBinding(t, svc)

	err := b.Delete("notfound")
	if err == nil {
		t.Fatal("expected error for unknown tenant")
	}
	if !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("expected ErrTenantNotFound, got %T: %v", err, err)
	}
}

func TestTenantBinding_Delete_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	if err := b.Delete("tenant-001"); err == nil {
		t.Fatal("expected error")
	}
}

func TestTenantBinding_Update_Success(t *testing.T) {
	var gotID string
	var gotPatch tenant.TenantPatch
	svc := &mockTenantService{
		updateFn: func(_ context.Context, tenantID string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
			gotID = tenantID
			gotPatch = patch
			now := time.Now()
			return &tenant.TenantInfo{ID: tenantID, Name: patch.Name, CreatedAt: now, UpdatedAt: now}, nil
		},
	}
	b := newTestTenantBinding(t, svc)

	// The path argument wins over the request body's tenant id, as the CLI
	// tenant update builds it.
	for _, bodyID := range []string{"", "other-tenant"} {
		gotID, gotPatch = "", tenant.TenantPatch{}
		resp, err := b.Update("tenant-001", &transport.UpdateTenantRequest{TenantID: bodyID, Name: "Renamed"})
		if err != nil {
			t.Fatalf("Update(body id %q): %v", bodyID, err)
		}
		if gotID != "tenant-001" {
			t.Errorf("body id %q: service got tenant id %q, want tenant-001", bodyID, gotID)
		}
		if gotPatch.Name != "Renamed" {
			t.Errorf("body id %q: patch name %q, want Renamed", bodyID, gotPatch.Name)
		}
		if resp == nil || resp.Tenant.ID != "tenant-001" || resp.Tenant.Name != "Renamed" {
			t.Errorf("body id %q: response %+v, want tenant-001 named Renamed", bodyID, resp)
		}
	}
}

// TestTenantBinding_Update_PassesDescriptionAndMetadata proves the desktop
// binding carries the descriptive fields through the Go SDK client to the
// tenant service, and the service's answer back to the page.
func TestTenantBinding_Update_PassesDescriptionAndMetadata(t *testing.T) {
	var gotPatch tenant.TenantPatch
	svc := &mockTenantService{
		updateFn: func(_ context.Context, tenantID string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
			gotPatch = patch
			now := time.Now()
			info := &tenant.TenantInfo{ID: tenantID, Name: "T", Metadata: patch.Metadata, CreatedAt: now, UpdatedAt: now}
			if patch.Description != nil {
				info.Description = *patch.Description
			}
			return info, nil
		},
	}
	b := newTestTenantBinding(t, svc)

	desc := "Billing tenant"
	md := map[string]string{"costCenter": "cc-1", "cost_center": "cc-2"}
	resp, err := b.Update("tenant-001", &transport.UpdateTenantRequest{Description: &desc, Metadata: md})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if gotPatch.Description == nil || *gotPatch.Description != desc {
		t.Errorf("patch description = %v, want %q", gotPatch.Description, desc)
	}
	if !maps.Equal(gotPatch.Metadata, md) {
		t.Errorf("patch metadata = %v, want %v", gotPatch.Metadata, md)
	}
	if resp == nil || resp.Tenant.Description != desc || !maps.Equal(resp.Tenant.Metadata, md) {
		t.Errorf("response = %+v, want description %q and metadata %v", resp, desc, md)
	}
}

// TestTenantBinding_Update_ClearReachesService proves the clear values, a
// pointer to "" and a non-nil empty map, reach the service as such and not
// as nil (nil means "unchanged" to TenantPatch).
func TestTenantBinding_Update_ClearReachesService(t *testing.T) {
	var gotPatch tenant.TenantPatch
	svc := &mockTenantService{
		updateFn: func(_ context.Context, tenantID string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
			gotPatch = patch
			now := time.Now()
			return &tenant.TenantInfo{ID: tenantID, Name: "T", CreatedAt: now, UpdatedAt: now}, nil
		},
	}
	b := newTestTenantBinding(t, svc)

	empty := ""
	if _, err := b.Update("tenant-001", &transport.UpdateTenantRequest{Description: &empty, Metadata: map[string]string{}}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if gotPatch.Description == nil {
		t.Error("patch description is nil, want a pointer to \"\" (the clear)")
	} else if *gotPatch.Description != "" {
		t.Errorf("patch description = %q, want \"\"", *gotPatch.Description)
	}
	if gotPatch.Metadata == nil {
		t.Error("patch metadata is nil, want a non-nil empty map (the clear)")
	} else if len(gotPatch.Metadata) != 0 {
		t.Errorf("patch metadata = %v, want empty", gotPatch.Metadata)
	}

	// And a request without either field leaves both unchanged (nil).
	gotPatch = tenant.TenantPatch{}
	if _, err := b.Update("tenant-001", &transport.UpdateTenantRequest{Name: "Renamed"}); err != nil {
		t.Fatalf("Update rename: %v", err)
	}
	if gotPatch.Description != nil || gotPatch.Metadata != nil {
		t.Errorf("rename patch carried description %v / metadata %v, want both nil", gotPatch.Description, gotPatch.Metadata)
	}
}

func TestTenantBinding_Update_DoesNotMutateRequest(t *testing.T) {
	svc := &mockTenantService{
		updateFn: func(_ context.Context, tenantID string, patch tenant.TenantPatch) (*tenant.TenantInfo, error) {
			return &tenant.TenantInfo{ID: tenantID, Name: patch.Name}, nil
		},
	}
	b := newTestTenantBinding(t, svc)

	req := &transport.UpdateTenantRequest{TenantID: "other-tenant", Name: "Renamed"}
	if _, err := b.Update("tenant-001", req); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if req.TenantID != "other-tenant" {
		t.Errorf("caller's request TenantID = %q, want it untouched", req.TenantID)
	}
}

func TestTenantBinding_Update_NilRequest(t *testing.T) {
	called := false
	svc := &mockTenantService{
		updateFn: func(_ context.Context, tenantID string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
			called = true
			return &tenant.TenantInfo{ID: tenantID}, nil
		},
	}
	b := newTestTenantBinding(t, svc)

	if _, err := b.Update("tenant-001", nil); err == nil {
		t.Fatal("expected error for a nil request")
	}
	if called {
		t.Error("service was called for a nil request")
	}
}

func TestTenantBinding_Update_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		updateFn: func(context.Context, string, tenant.TenantPatch) (*tenant.TenantInfo, error) {
			return nil, errors.New("update refused")
		},
	}
	b := newTestTenantBinding(t, svc)

	if _, err := b.Update("tenant-001", &transport.UpdateTenantRequest{Name: "Renamed"}); err == nil {
		t.Fatal("expected error")
	}
}

func TestTenantBinding_Update_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	if _, err := b.Update("tenant-001", &transport.UpdateTenantRequest{Name: "Renamed"}); err == nil {
		t.Fatal("expected error")
	}
}

func TestTenantBinding_UpdateQuotas_Success(t *testing.T) {
	b := newTestTenantBinding(t, &mockTenantService{})

	resp, err := b.UpdateQuotas(&transport.UpdateTenantQuotasRequest{
		TenantID: "tenant-001",
		Quotas:   transport.TenantQuotas{MaxDatabases: 7, MaxKeys: 1000},
	})
	if err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	if resp == nil || resp.Tenant.ID != "tenant-001" {
		t.Fatalf("response %+v, want tenant-001", resp)
	}
	if resp.Tenant.Quotas == nil || resp.Tenant.Quotas.MaxDatabases != 7 || resp.Tenant.Quotas.MaxKeys != 1000 {
		t.Errorf("quotas %+v did not reach the tenant service", resp.Tenant.Quotas)
	}
}

func TestTenantBinding_UpdateQuotas_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	if _, err := b.UpdateQuotas(&transport.UpdateTenantQuotasRequest{TenantID: "tenant-001"}); err == nil {
		t.Fatal("expected error")
	}
}

func TestTenantBinding_UpdateEntitlements_Success(t *testing.T) {
	b := newTestTenantBinding(t, &mockTenantService{})

	resp, err := b.UpdateEntitlements(&transport.UpdateTenantEntitlementsRequest{
		TenantID:     "tenant-001",
		Entitlements: transport.TenantEntitlements{AllowDedicatedRaft: true},
	})
	if err != nil {
		t.Fatalf("UpdateEntitlements: %v", err)
	}
	if resp == nil || resp.Tenant.ID != "tenant-001" {
		t.Fatalf("response %+v, want tenant-001", resp)
	}
	if resp.Tenant.Entitlements == nil || !resp.Tenant.Entitlements.AllowDedicatedRaft {
		t.Errorf("entitlements %+v did not reach the tenant service", resp.Tenant.Entitlements)
	}
}

func TestTenantBinding_UpdateEntitlements_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	if _, err := b.UpdateEntitlements(&transport.UpdateTenantEntitlementsRequest{TenantID: "tenant-001"}); err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// TenantBinding.BarrierInit tests
// ---------------------------------------------------------------------------

func TestTenantBinding_BarrierInit_Success(t *testing.T) {
	svc := &mockTenantService{}
	b := newTestTenantBinding(t, svc)

	err := b.BarrierInit(&transport.TenantBarrierInitRequest{
		TenantID:  "tenant-001",
		Threshold: 2,
		Shares:    3,
	})
	if err != nil {
		t.Fatalf("BarrierInit: %v", err)
	}
}

func TestTenantBinding_BarrierInit_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		barrierInitFn: func(_ context.Context, _ string, _ []byte, _, _ int) error {
			return &tenant.BarrierError{TenantID: "tenant-001", Op: "init", Err: errors.New("already initialized")}
		},
	}
	b := newTestTenantBinding(t, svc)

	err := b.BarrierInit(&transport.TenantBarrierInitRequest{TenantID: "tenant-001"})
	if err == nil {
		t.Fatal("expected error from service")
	}
	var barrierErr *tenant.BarrierError
	if !errors.As(err, &barrierErr) {
		t.Fatalf("expected BarrierError, got %T: %v", err, err)
	}
}

func TestTenantBinding_BarrierInit_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	err := b.BarrierInit(&transport.TenantBarrierInitRequest{TenantID: "tenant-001"})
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// TenantBinding.BarrierUnseal tests
// ---------------------------------------------------------------------------

func TestTenantBinding_BarrierUnseal_Success(t *testing.T) {
	svc := &mockTenantService{}
	b := newTestTenantBinding(t, svc)

	err := b.BarrierUnseal(&transport.TenantBarrierUnsealRequest{
		TenantID: "tenant-001",
		Key:      []byte("supersecretkey32bytes_____________"),
	})
	if err != nil {
		t.Fatalf("BarrierUnseal: %v", err)
	}
}

func TestTenantBinding_BarrierUnseal_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		barrierUnsealFn: func(_ context.Context, _ string, _ []byte) error {
			return &tenant.BarrierError{TenantID: "tenant-001", Op: "unseal", Err: errors.New("invalid key")}
		},
	}
	b := newTestTenantBinding(t, svc)

	err := b.BarrierUnseal(&transport.TenantBarrierUnsealRequest{
		TenantID: "tenant-001",
		Key:      []byte("badkey"),
	})
	if err == nil {
		t.Fatal("expected error from service")
	}
	var barrierErr *tenant.BarrierError
	if !errors.As(err, &barrierErr) {
		t.Fatalf("expected BarrierError, got %T: %v", err, err)
	}
}

func TestTenantBinding_BarrierUnseal_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	err := b.BarrierUnseal(&transport.TenantBarrierUnsealRequest{TenantID: "tenant-001", Key: []byte("key")})
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// TenantBinding.BarrierStatus tests
// ---------------------------------------------------------------------------

func TestTenantBinding_BarrierStatus_Success(t *testing.T) {
	svc := &mockTenantService{
		barrierStatusFn: func(_ context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
			return &tenant.TenantBarrierStatus{
				TenantID:    tenantID,
				Sealed:      true,
				Initialized: true,
				Strategy:    "shamir",
			}, nil
		},
	}
	b := newTestTenantBinding(t, svc)

	status, err := b.BarrierStatus("tenant-001")
	if err != nil {
		t.Fatalf("BarrierStatus: %v", err)
	}
	if status.TenantID != "tenant-001" {
		t.Fatalf("expected tenant tenant-001, got %s", status.TenantID)
	}
	if !status.Sealed || !status.Initialized {
		t.Fatalf("expected sealed+initialized, got sealed=%v initialized=%v", status.Sealed, status.Initialized)
	}
	if status.Strategy != "shamir" {
		t.Fatalf("expected strategy shamir, got %s", status.Strategy)
	}
}

func TestTenantBinding_BarrierStatus_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		barrierStatusFn: func(_ context.Context, _ string) (*tenant.TenantBarrierStatus, error) {
			return nil, tenant.ErrTenantNotFound
		},
	}
	b := newTestTenantBinding(t, svc)

	_, err := b.BarrierStatus("notfound")
	if err == nil {
		t.Fatal("expected error for unknown tenant")
	}
	if !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("expected ErrTenantNotFound, got %T: %v", err, err)
	}
}

func TestTenantBinding_BarrierStatus_NotConnected(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	b := NewTenantBinding(testLogger(t), conn)

	_, err := b.BarrierStatus("tenant-001")
	if err == nil {
		t.Fatal("expected NotConnectedError")
	}
	var notConn *NotConnectedError
	if !errors.As(err, &notConn) {
		t.Fatalf("expected NotConnectedError, got %T: %v", err, err)
	}
}

func TestTenantBinding_BarrierSeal_Success(t *testing.T) {
	var sealed string
	svc := &mockTenantService{
		barrierSealFn: func(_ context.Context, tenantID string) error {
			sealed = tenantID
			return nil
		},
	}
	b := newTestTenantBinding(t, svc)

	if err := b.BarrierSeal("tenant-001"); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}
	if sealed != "tenant-001" {
		t.Fatalf("expected tenant-001 sealed, got %q", sealed)
	}
}

func TestTenantBinding_BarrierSeal_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		barrierSealFn: func(_ context.Context, _ string) error {
			return tenant.ErrTenantNotFound
		},
	}
	b := newTestTenantBinding(t, svc)

	err := b.BarrierSeal("notfound")
	if !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("expected ErrTenantNotFound, got %T: %v", err, err)
	}
}

func TestTenantBinding_BarrierSeal_NotConnected(t *testing.T) {
	b := NewTenantBinding(testLogger(t), NewConnectionBinding(testLogger(t)))

	var notConn *NotConnectedError
	if err := b.BarrierSeal("tenant-001"); !errors.As(err, &notConn) {
		t.Fatalf("expected NotConnectedError, got %T: %v", err, err)
	}
}

func TestTenantBinding_ListDeleted_Success(t *testing.T) {
	deletedAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	var gotToken string
	var gotSize int
	svc := &mockTenantService{
		listDeletedFn: func(_ context.Context, pageToken string, pageSize int) (*tenant.DeletedTenantsPage, error) {
			gotToken, gotSize = pageToken, pageSize
			return &tenant.DeletedTenantsPage{
				Tombstones:    []tenant.Tombstone{{ID: "gone-1", Name: "Gone", DeletedAt: deletedAt}},
				NextPageToken: "next",
			}, nil
		},
	}
	b := newTestTenantBinding(t, svc)

	resp, err := b.ListDeleted(&transport.ListDeletedTenantsRequest{PageSize: 5, PageToken: "tok"})
	if err != nil {
		t.Fatalf("ListDeleted: %v", err)
	}
	if gotToken != "tok" || gotSize != 5 {
		t.Fatalf("expected page token tok size 5, got %q %d", gotToken, gotSize)
	}
	if len(resp.Tenants) != 1 || resp.Tenants[0].ID != "gone-1" || resp.Tenants[0].Name != "Gone" {
		t.Fatalf("unexpected tombstones: %+v", resp.Tenants)
	}
	if resp.NextPageToken != "next" {
		t.Fatalf("expected next page token, got %q", resp.NextPageToken)
	}
}

func TestTenantBinding_ListDeleted_NilRequest(t *testing.T) {
	b := newTestTenantBinding(t, &mockTenantService{})

	resp, err := b.ListDeleted(nil)
	if err != nil {
		t.Fatalf("ListDeleted(nil): %v", err)
	}
	if len(resp.Tenants) != 0 {
		t.Fatalf("expected no tombstones, got %+v", resp.Tenants)
	}
}

func TestTenantBinding_ListDeleted_NotConnected(t *testing.T) {
	b := NewTenantBinding(testLogger(t), NewConnectionBinding(testLogger(t)))

	var notConn *NotConnectedError
	if _, err := b.ListDeleted(nil); !errors.As(err, &notConn) {
		t.Fatalf("expected NotConnectedError, got %T: %v", err, err)
	}
}

func TestTenantBinding_ReconcileDeleted_Success(t *testing.T) {
	svc := &mockTenantService{
		reconcileDeletedFn: func(_ context.Context) (*tenant.ReconcileReport, error) {
			return &tenant.ReconcileReport{
				Inspected: 2,
				Reclaimed: []tenant.ReclaimedPath{{TenantID: "gone-1", Path: "/data/gone-1"}},
				Skipped:   []tenant.SkippedPath{{TenantID: "gone-2", Reason: "live"}},
			}, nil
		},
	}
	b := newTestTenantBinding(t, svc)

	resp, err := b.ReconcileDeleted()
	if err != nil {
		t.Fatalf("ReconcileDeleted: %v", err)
	}
	if resp.Inspected != 2 || len(resp.Reclaimed) != 1 || len(resp.Skipped) != 1 || len(resp.Failed) != 0 {
		t.Fatalf("unexpected report: %+v", resp)
	}
}

// A pass that failed for some ids answers its report with no error, as the
// REST route answers 200 with it, so the desktop shows what failed.
func TestTenantBinding_ReconcileDeleted_PartialFailureReturnsReport(t *testing.T) {
	svc := &mockTenantService{
		reconcileDeletedFn: func(_ context.Context) (*tenant.ReconcileReport, error) {
			report := &tenant.ReconcileReport{
				Inspected: 1,
				Failed:    []tenant.FailedReclaim{{TenantID: "gone-1", Op: "remove", Path: "/data/gone-1", Error: "permission denied"}},
			}
			return report, &tenant.ResidueReconcileFailuresError{Errors: []*tenant.ResidueReconcileError{
				{TenantID: "gone-1", Op: "remove", Path: "/data/gone-1", Err: errors.New("permission denied")},
			}}
		},
	}
	b := newTestTenantBinding(t, svc)

	resp, err := b.ReconcileDeleted()
	if err != nil {
		t.Fatalf("ReconcileDeleted: expected report with no error, got %T: %v", err, err)
	}
	if len(resp.Failed) != 1 || resp.Failed[0].TenantID != "gone-1" || resp.Failed[0].Op != "remove" {
		t.Fatalf("unexpected failed list: %+v", resp.Failed)
	}
}

func TestTenantBinding_ReconcileDeleted_ServiceError(t *testing.T) {
	svc := &mockTenantService{
		reconcileDeletedFn: func(_ context.Context) (*tenant.ReconcileReport, error) {
			return nil, errors.New("catalog unavailable")
		},
	}
	b := newTestTenantBinding(t, svc)

	if _, err := b.ReconcileDeleted(); err == nil {
		t.Fatal("expected error when the pass fails outright")
	}
}

// nilReconcileTransport is the in-process transport with one change: its
// ReconcileDeletedTenants answers (nil, nil), the reply a defective client
// can give.
type nilReconcileTransport struct {
	*embedded.Transport
}

func (nilReconcileTransport) ReconcileDeletedTenants(context.Context) (*transport.ReconcileDeletedTenantsResponse, error) {
	return nil, nil
}

func TestTenantBinding_ReconcileDeleted_NilReportNilError(t *testing.T) {
	trans, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithTenantService(&mockTenantService{}))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	cl, err := sdk.NewClient(nilReconcileTransport{Transport: trans})
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	conn := NewConnectionBinding(testLogger(t))
	conn.SetClient(cl)
	b := NewTenantBinding(testLogger(t), conn)

	resp, err := b.ReconcileDeleted()
	var noReport *NoReconcileReportError
	if !errors.As(err, &noReport) {
		t.Fatalf("ReconcileDeleted error = %v, want *NoReconcileReportError", err)
	}
	if resp != nil {
		t.Fatalf("ReconcileDeleted response = %+v, want nil", resp)
	}
}

func TestTenantBinding_ReconcileDeleted_NotConnected(t *testing.T) {
	b := NewTenantBinding(testLogger(t), NewConnectionBinding(testLogger(t)))

	var notConn *NotConnectedError
	if _, err := b.ReconcileDeleted(); !errors.As(err, &notConn) {
		t.Fatalf("expected NotConnectedError, got %T: %v", err, err)
	}
}
