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

package server

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TenantBarrierSeal is a no-op stub satisfying the tenant.TenantServicer
// interface for option-wiring tests in this package.
func (m *mockTenantServicer) TenantBarrierSeal(_ context.Context, _ string) error {
	return nil
}

// TenantBarrierStatus returns a default status for option-wiring tests.
func (m *mockTenantServicer) TenantBarrierStatus(_ context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
	return &tenant.TenantBarrierStatus{
		TenantID:    tenantID,
		Sealed:      false,
		Initialized: true,
		Strategy:    "passphrase",
	}, nil
}
