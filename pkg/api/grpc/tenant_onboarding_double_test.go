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

// This double has no build constraint: it is shared by the full-feature
// tenant tests (service_tenant_test.go) and the minimal-tag ones
// (grpc_coverage5_test.go), so its constraint is the union of theirs.

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// fakeTenantOnboarding is a faithful service.TenantOnboardingServicer double:
// it echoes exactly what OnboardTenant produces in production (a tenant and
// its first admin's credential), with no onboarding logic of its own to drift
// from the real bootstrap.ProvisionTenant path these gRPC tests do not drive.
type fakeTenantOnboarding struct {
	result *service.OnboardTenantResult
	err    error
	gotReq *service.OnboardTenantRequest
}

var _ service.TenantOnboardingServicer = (*fakeTenantOnboarding)(nil)

func (f *fakeTenantOnboarding) OnboardTenant(_ context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
	f.gotReq = req
	if f.err != nil {
		return nil, f.err
	}
	if f.result != nil {
		return f.result, nil
	}
	return &service.OnboardTenantResult{
		Tenant: &tenant.TenantInfo{ID: req.ID, Name: req.Name},
		Admin:  service.TenantAdminCredential{Username: req.AdminUsername},
	}, nil
}
