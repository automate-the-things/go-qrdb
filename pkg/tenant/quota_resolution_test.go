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

package tenant

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// wantLimits fails unless svc holds acme to want.
func wantLimits(t *testing.T, svc quota.QuotaProvider, want map[quota.Resource]int64) {
	t.Helper()
	got, err := svc.Quotas(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Quotas: %v", err)
	}
	for r, limit := range want {
		if l, err := got.Limit(r); err != nil || l != limit {
			t.Errorf("limit of %v = %d, %v, want %d", r, l, err, limit)
		}
	}
}

func TestQuotas_ResolvedValueByValue(t *testing.T) {
	ctx := context.Background()
	svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger(),
		WithDefaultQuotas(&quota.Quotas{MaxDatabases: new(int64(7)), MaxKeys: new(int64(100)), MaxUsers: new(int64(0))}))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	own := &quota.Quotas{MaxDatabases: new(int64(0)), MaxRoles: new(int64(-1))}
	if _, err := svc.UpdateQuotas(ctx, "acme", own); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	wantLimits(t, svc, map[quota.Resource]int64{
		quota.ResourceDatabases:     0,       // the tenant's own
		quota.ResourceRoles:         -1,      // the tenant's own
		quota.ResourceKeys:          100,     // the deployment's
		quota.ResourceUsers:         0,       // the deployment's
		quota.ResourceTotalReplicas: 3,       // the registered default
		quota.ResourceStorageBytes:  1 << 30, // the registered default
		quota.ResourceCertificates:  -1,      // the registered default
	})
}

// A node without a seal has no default quotas: a tenant is held to the limits
// of its own record and to no other.
func TestQuotas_WithoutASealOnlyTheTenantsOwn(t *testing.T) {
	ctx := context.Background()
	svc, err := NewKVTenantService(newMemKVStore(), slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxKeys: new(int64(0)), MaxUsers: new(int64(4))}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	provider, ok := svc.(quota.QuotaProvider)
	if !ok {
		t.Fatalf("%T is no quota.QuotaProvider", svc)
	}
	wantLimits(t, provider, map[quota.Resource]int64{
		quota.ResourceKeys:         0,
		quota.ResourceUsers:        4,
		quota.ResourceDatabases:    -1,
		quota.ResourceStorageBytes: -1,
	})
	q, err := provider.Quotas(ctx, "acme")
	if err != nil {
		t.Fatalf("Quotas: %v", err)
	}
	if q.AllowsSystemBarrier() {
		t.Error("the system barrier is available to a tenant nobody gave it to")
	}
}

func TestIncrementQuotaUsage_ZeroLimitRefused(t *testing.T) {
	for name, c := range racedServices(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			if _, err := c.svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxKeys: new(int64(0)), MaxUsers: new(int64(-1))}); err != nil {
				t.Fatalf("UpdateQuotas: %v", err)
			}
			var exceeded *QuotaExceededError
			if _, err := c.svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceKeys, 1); !errors.As(err, &exceeded) {
				t.Fatalf("first key under a limit of 0 = %v, want *QuotaExceededError", err)
			}
			if usage, err := c.svc.GetQuotaUsage(ctx, "acme", quota.ResourceKeys); err != nil || usage != 0 {
				t.Errorf("usage after the refusal = %d, %v, want 0", usage, err)
			}
			if _, err := c.svc.IncrementQuotaUsage(ctx, "acme", quota.ResourceUsers, 1<<40); err != nil {
				t.Errorf("users under a limit of -1: %v", err)
			}
		})
	}
}
