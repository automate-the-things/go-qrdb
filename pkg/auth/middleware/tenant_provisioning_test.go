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

package middleware

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestTenantStatus_ProvisioningRefusedByAuth: a tenant whose create has
// committed but whose first admin is not bound yet is StatusProvisioning,
// and every principal of it is refused with *TenantNotActiveError naming
// that status (ruling 1876, item 436, Q3 b). The refusal is observed from
// inside the binder, the real commit-to-bind window; once CreateTenant has
// returned, the binder's success has activated the tenant and the same
// credential is admitted.
func TestTenantStatus_ProvisioningRefusedByAuth(t *testing.T) {
	for _, c := range statusCredentials(t) {
		t.Run(c.name, func(t *testing.T) {
			// The credentials name acme; acme is the tenant created here.
			tenants, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.Default())
			if err != nil {
				t.Fatalf("NewKVTenantService: %v", err)
			}
			m := c.m(tenants)
			acmeCtx := c.ctx(t, "acme")

			var inWindow error
			var windowStatus tenant.Status
			binder := tenant.FirstAdminBinderFunc(func(ctx context.Context, info *tenant.TenantInfo) error {
				stored, err := tenants.GetTenant(ctx, info.ID)
				if err != nil {
					return err
				}
				windowStatus = stored.Status
				_, _, inWindow = m.Authenticate(acmeCtx)
				return nil
			})
			info, err := tenants.CreateTenant(context.Background(), "acme", "acme", tenant.IsolationPrefix, tenant.WithFirstAdmin(binder))
			if err != nil {
				t.Fatalf("CreateTenant(acme): %v", err)
			}

			if windowStatus != tenant.StatusProvisioning {
				t.Fatalf("status between commit and bind = %q, want %q", windowStatus, tenant.StatusProvisioning)
			}
			var na *TenantNotActiveError
			if !errors.As(inWindow, &na) || na.TenantID != "acme" || na.Status != string(tenant.StatusProvisioning) {
				t.Fatalf("principal of a provisioning tenant = %T(%v), want *TenantNotActiveError{acme, provisioning}", inWindow, inWindow)
			}
			assertMappedAsDisabledAccount(t, inWindow)

			if info.Status != tenant.StatusActive {
				t.Fatalf("CreateTenant returned status %q, want %q", info.Status, tenant.StatusActive)
			}
			if _, id, err := m.Authenticate(acmeCtx); err != nil || id.TenantID != "acme" {
				t.Fatalf("acme after its create = (%+v, %v), want admitted", id, err)
			}
		})
	}
}
