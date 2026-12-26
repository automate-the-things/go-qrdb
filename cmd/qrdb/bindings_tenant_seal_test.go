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

package main

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TenantBarrierSeal satisfies the tenant.TenantServicer interface,
// dispatching to the configurable barrierSealFn when set (see
// tenant_barrier_seal_cmd_test.go), or defaulting to a no-op success.
func (m *mockTenantService) TenantBarrierSeal(ctx context.Context, tenantID string) error {
	if m.barrierSealFn != nil {
		return m.barrierSealFn(ctx, tenantID)
	}
	return nil
}

// TenantBarrierStatus returns a default status to satisfy the
// tenant.TenantServicer interface, or dispatches to the configurable
// barrierStatusFn when set.
func (m *mockTenantService) TenantBarrierStatus(ctx context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
	if m.barrierStatusFn != nil {
		return m.barrierStatusFn(ctx, tenantID)
	}
	return &tenant.TenantBarrierStatus{
		TenantID:    tenantID,
		Sealed:      false,
		Initialized: true,
		Strategy:    "passphrase",
	}, nil
}
