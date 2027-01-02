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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
)

// mockCertEnrollmentServicer implements service.CertEnrollmentServicer with
// function-field injection, shared by every embedded test that exercises
// IssueCert, EnrollCert and the trust-anchor verbs.
type mockCertEnrollmentServicer struct {
	signCertificateFn   func(ctx context.Context, req *service.SignCertificateRequest) (*service.EnrolledCertificate, error)
	enrollCertificateFn func(ctx context.Context, req *service.EnrollCertificateRequest) (*service.EnrolledCertificate, error)
	addTrustAnchorsFn   func(ctx context.Context, tenantID string, bundlePEM []byte) ([]trustanchor.Anchor, error)
	listTrustAnchorsFn  func(ctx context.Context, tenantID string) ([]trustanchor.Anchor, error)
	removeTrustAnchorFn func(ctx context.Context, tenantID, fingerprint string) error
	issueDelegationFn   func(ctx context.Context, req *service.IssueDelegationRequest) (*service.IssuedDelegation, error)
	policyPutFn         func(ctx context.Context, req *service.DelegationPolicyRequest) (*delegation.Policy, error)
	policyListFn        func(ctx context.Context, tenantID string) ([]delegation.Policy, error)
	policyDeleteFn      func(ctx context.Context, tenantID, principal string) error
}

var _ service.CertEnrollmentServicer = (*mockCertEnrollmentServicer)(nil)

func (m *mockCertEnrollmentServicer) SignCertificate(ctx context.Context, req *service.SignCertificateRequest) (*service.EnrolledCertificate, error) {
	return m.signCertificateFn(ctx, req)
}

func (m *mockCertEnrollmentServicer) EnrollCertificate(ctx context.Context, req *service.EnrollCertificateRequest) (*service.EnrolledCertificate, error) {
	return m.enrollCertificateFn(ctx, req)
}

func (m *mockCertEnrollmentServicer) AddTrustAnchors(ctx context.Context, tenantID string, bundlePEM []byte) ([]trustanchor.Anchor, error) {
	return m.addTrustAnchorsFn(ctx, tenantID, bundlePEM)
}

func (m *mockCertEnrollmentServicer) ListTrustAnchors(ctx context.Context, tenantID string) ([]trustanchor.Anchor, error) {
	return m.listTrustAnchorsFn(ctx, tenantID)
}

func (m *mockCertEnrollmentServicer) RemoveTrustAnchor(ctx context.Context, tenantID, fingerprint string) error {
	return m.removeTrustAnchorFn(ctx, tenantID, fingerprint)
}

func (m *mockCertEnrollmentServicer) IssueDelegation(ctx context.Context, req *service.IssueDelegationRequest) (*service.IssuedDelegation, error) {
	return m.issueDelegationFn(ctx, req)
}

// mockTenantOnboardingServicer implements service.TenantOnboardingServicer
// with function-field injection, shared by every embedded test that
// exercises CreateTenant's admin-onboarding fields.
type mockTenantOnboardingServicer struct {
	onboardTenantFn func(ctx context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error)
}

var _ service.TenantOnboardingServicer = (*mockTenantOnboardingServicer)(nil)

func (m *mockTenantOnboardingServicer) OnboardTenant(ctx context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
	return m.onboardTenantFn(ctx, req)
}
