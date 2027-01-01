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

package lifecycle_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// TestBuildSealServicesOnly_DefaultQuotasAndEntitlements exercises the
// DefaultTenantQuotas and DefaultTenantEntitlements branches of
// buildTenantServiceOpts: both options must be threaded into the TenantService
// without error when supplied via Infra.
func TestBuildSealServicesOnly_DefaultQuotasAndEntitlements(t *testing.T) {
	barrier, registry, credSvc := newTestBarrier(t)

	node, err := lifecycle.BuildSealServicesOnly(context.Background(), lifecycle.Infra{
		DataDir:           t.TempDir(),
		SealBarrier:       barrier,
		BarrierRegistry:   registry,
		CredentialCoreSvc: credSvc,
		Logger:            slog.Default(),
		DefaultTenantQuotas: &quota.Quotas{
			MaxDatabases: new(int64(10)),
			MaxKeys:      new(int64(1000)),
		},
		DefaultTenantEntitlements: &quota.Entitlements{
			AllowedIsolationModes: []string{"barrier", "prefix"},
			AllowDedicatedRaft:    true,
			AllowVolumeStorage:    true,
		},
	})
	if err != nil {
		t.Fatalf("BuildSealServicesOnly: %v", err)
	}
	defer func() { _ = node.Stop(context.Background()) }()

	if node.Tenant == nil {
		t.Error("Tenant is nil; expected TenantService built with default quotas/entitlements")
	}
}
