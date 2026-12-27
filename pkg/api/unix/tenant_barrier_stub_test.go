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

package unix

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// stubTenantBarrierSvc satisfies tenant.TenantServicer for option-propagation
// and Start-cycle tests. The metadata methods are inert because the option
// tests only verify wiring; the four barrier methods are inspectable so
// downstream tests can assert they were called with the expected arguments.
type stubTenantBarrierSvc struct {
	tenant.TenantServicer
	initCalled    bool
	unsealCalled  bool
	sealCalled    bool
	statusCalled  bool
	lastInitID    string
	lastInitT     int
	lastInitS     int
	lastUnsealID  string
	lastUnsealKey []byte
	lastSealID    string
	lastStatusID  string
	statusReturn  *tenant.TenantBarrierStatus
	initErr       error
	unsealErr     error
	sealErr       error
	statusErr     error
}

// CreateTenant returns nil, nil; the option tests do not exercise it.
func (s *stubTenantBarrierSvc) CreateTenant(_ context.Context, _, _ string, _ tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	return nil, nil
}

func (s *stubTenantBarrierSvc) GetTenant(_ context.Context, _ string) (*tenant.TenantInfo, error) {
	return nil, nil
}

func (s *stubTenantBarrierSvc) ListDeletedTenants(_ context.Context, _ string, _ int) (*tenant.DeletedTenantsPage, error) {
	return &tenant.DeletedTenantsPage{}, nil
}

func (s *stubTenantBarrierSvc) ReconcileDeletedTenants(_ context.Context) (*tenant.ReconcileReport, error) {
	return &tenant.ReconcileReport{}, nil
}

func (s *stubTenantBarrierSvc) ListTenants(_ context.Context) ([]tenant.TenantInfo, error) {
	return nil, nil
}

// UndoCreateTenant undoes a create the way this double deletes one.
func (s *stubTenantBarrierSvc) UndoCreateTenant(ctx context.Context, tenantID string) error {
	return s.DeleteTenant(ctx, tenantID)
}

func (s *stubTenantBarrierSvc) DeleteTenant(_ context.Context, _ string) error { return nil }

func (s *stubTenantBarrierSvc) UpdateTenant(_ context.Context, _ string, _ tenant.TenantPatch) (*tenant.TenantInfo, error) {
	return nil, nil
}

func (s *stubTenantBarrierSvc) UpdateQuotas(_ context.Context, _ string, _ *quota.Quotas) (*tenant.TenantInfo, error) {
	return nil, nil
}

func (s *stubTenantBarrierSvc) UpdateEntitlements(ctx context.Context, id string, e *quota.Entitlements) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: id, Entitlements: e}, nil
}

// TenantBarrierInit records arguments and returns the configured error.
func (s *stubTenantBarrierSvc) TenantBarrierInit(_ context.Context, tenantID string, _ []byte, threshold, shares int) (*tenant.TenantBarrierInitResult, error) {
	s.initCalled = true
	s.lastInitID = tenantID
	s.lastInitT = threshold
	s.lastInitS = shares
	return nil, s.initErr
}

// TenantBarrierInitWithStrategy delegates to TenantBarrierInit for test simplicity.
func (s *stubTenantBarrierSvc) TenantBarrierInitWithStrategy(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int, _ seal.StrategyID, _ *tenant.TenantBarrierShamirRoster, _ ...tenant.TenantBarrierInitOption) (*tenant.TenantBarrierInitResult, error) {
	return s.TenantBarrierInit(ctx, tenantID, passphrase, threshold, shares)
}

func (s *stubTenantBarrierSvc) TenantBarrierInitBegin(context.Context, *tenant.TenantBarrierInitBeginRequest) (*tenant.TenantBarrierInitBeginResult, error) {
	return nil, tenant.ErrBarrierNotEnabled
}

func (s *stubTenantBarrierSvc) TenantBarrierInitComplete(context.Context, *tenant.TenantBarrierInitCompleteRequest) (*tenant.TenantBarrierInitResult, error) {
	return nil, tenant.ErrBarrierNotEnabled
}

// TenantBarrierUnseal records arguments and returns the configured error.
func (s *stubTenantBarrierSvc) TenantBarrierUnseal(_ context.Context, tenantID string, key []byte) error {
	s.unsealCalled = true
	s.lastUnsealID = tenantID
	s.lastUnsealKey = key
	return s.unsealErr
}

// TenantBarrierSeal records the tenant ID and returns the configured error.
func (s *stubTenantBarrierSvc) TenantBarrierSeal(_ context.Context, tenantID string) error {
	s.sealCalled = true
	s.lastSealID = tenantID
	return s.sealErr
}

// TenantBarrierStatus records the tenant ID and returns the configured value.
func (s *stubTenantBarrierSvc) TenantBarrierStatus(_ context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
	s.statusCalled = true
	s.lastStatusID = tenantID
	if s.statusErr != nil {
		return nil, s.statusErr
	}
	if s.statusReturn != nil {
		return s.statusReturn, nil
	}
	return &tenant.TenantBarrierStatus{
		TenantID:    tenantID,
		Sealed:      false,
		Initialized: true,
		Strategy:    "passphrase",
	}, nil
}

// IncrementQuotaUsage is a no-op stub.
func (s *stubTenantBarrierSvc) IncrementQuotaUsage(_ context.Context, _ string, _ quota.Resource, _ int64) (*tenant.TenantInfo, error) {
	return nil, nil
}

// DecrementQuotaUsage is a no-op stub.
func (s *stubTenantBarrierSvc) DecrementQuotaUsage(_ context.Context, _ string, _ quota.Resource, _ int64) (*tenant.TenantInfo, error) {
	return nil, nil
}

// GetQuotaUsage is a no-op stub.
func (s *stubTenantBarrierSvc) GetQuotaUsage(_ context.Context, _ string, _ quota.Resource) (int64, error) {
	return 0, nil
}

// TenantBarrierOfficerRegister is a no-op stub.
func (s *stubTenantBarrierSvc) TenantBarrierOfficerRegister(_ context.Context, _ string, _ *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	return &ceremony.RegisterOfficerResult{}, nil
}

// TenantBarrierOfficerList is a no-op stub.
func (s *stubTenantBarrierSvc) TenantBarrierOfficerList(_ context.Context, _ string) ([]*ceremony.OfficerStatus, error) {
	return nil, nil
}

// TenantBarrierShareClaimBegin is a no-op stub.
func (s *stubTenantBarrierSvc) TenantBarrierShareClaimBegin(_ context.Context, _, _, _ string) (*ceremony.ChallengeResponse, error) {
	return &ceremony.ChallengeResponse{}, nil
}

// TenantBarrierShareClaimComplete is a no-op stub.
func (s *stubTenantBarrierSvc) TenantBarrierShareClaimComplete(_ context.Context, _, _, _ string, _ []byte, _ string) (*ceremony.ShareClaimResult, error) {
	return &ceremony.ShareClaimResult{}, nil
}

// Compile-time interface check.
var _ tenant.TenantServicer = (*stubTenantBarrierSvc)(nil)

func (s *stubTenantBarrierSvc) CheckBarrierMode(_ context.Context, _ string, _ seal.StrategyID) error {
	return nil
}
