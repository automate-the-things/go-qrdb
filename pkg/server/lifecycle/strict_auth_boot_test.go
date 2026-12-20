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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// TestRefuseStrictTenantsWithoutAuth_Boot drives the start's check on a real
// tenant service: a persisted strict tenant starts on a node with
// authentication enabled, and the same tenants refuse the start once
// authentication is disabled. The refusal is final, so it comes back at once
// rather than after the start's wait.
func TestRefuseStrictTenantsWithoutAuth_Boot(t *testing.T) {
	ctx := context.Background()
	svc, err := tenant.NewTenantService(seal.NewMemoryBackend(), newHomeRegistry(t), slog.Default())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "plain", "Plain", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(plain): %v", err)
	}
	if err := RefuseStrictTenantsWithoutAuth(ctx, svc); err != nil {
		t.Fatalf("no strict tenant, authentication enabled: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "strictco", "Strict", tenant.IsolationPrefix, tenanttest.FirstAdmin(),
		tenant.WithIsolationPolicy(tenant.TenantIsolationPolicyStrict)); err != nil {
		t.Fatalf("CreateTenant(strict): %v", err)
	}
	if err := RefuseStrictTenantsWithoutAuth(ctx, svc); err != nil {
		t.Fatalf("strict tenant, authentication enabled: %v", err)
	}

	svc.SetAuthenticationDisabled(true)
	start := time.Now()
	err = refuseStrictTenantsWithoutAuth(ctx, svc, floorRetryPolicy{wait: 5 * time.Second, retry: time.Millisecond})
	var refused *tenant.StrictIsolationAuthDisabledError
	if !errors.As(err, &refused) {
		t.Fatalf("strict tenant, authentication disabled: err = %v, want *tenant.StrictIsolationAuthDisabledError", err)
	}
	if refused.TenantID != "strictco" || refused.Op != "boot" {
		t.Fatalf("refusal = %+v, want tenant strictco at boot", refused)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("the refusal took %v; a final refusal is not retried", elapsed)
	}
}

// TestRefuseStrictTenantsWithoutAuth_NoTenantRegistry: a service that keeps
// no tenant registry holds no strict tenant, so the start goes on.
func TestRefuseStrictTenantsWithoutAuth_NoTenantRegistry(t *testing.T) {
	if err := RefuseStrictTenantsWithoutAuth(context.Background(), struct{}{}); err != nil {
		t.Fatalf("RefuseStrictTenantsWithoutAuth(no registry) = %v, want nil", err)
	}
}
